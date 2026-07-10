//! Ice RPC Framework - Unified Client Example
//!
//! This client demonstrates ALL features of the Ice RPC framework:
//! - AMI (Asynchronous Method Invocation)
//! - #[ice_service] macro-generated client proxies
//! - Bidirectional RPC (receiving callbacks from server)
//! - Service discovery and registry
//! - Multiplexed concurrent calls
//! - Timeout handling
//! - Error handling
//!
//! Run with: cargo run --bin ice_client
//!
mod services;

use std::sync::Arc;
use std::time::Duration;

use ice0::prelude::*;
use ice0::callback::CallbackRegistry;
use ice0::mux::Multiplexer;
use tokio::time::timeout;
use tracing::info;
use services::*;
// ============================================================================
// Feature 3: Service Discovery (Optional)
// ============================================================================

async fn demo_service_discovery(comm: &Communicator) {
    info!("\n{}", "=".repeat(60));
    info!("[Demo] Feature: Service Discovery");
    info!("{}", "=".repeat(60));
    
    // Try to discover services (if registry is available)
    info!("Attempting to discover services...");
    
    // This would connect to a registry server
    // For now, just demonstrate the concept
    info!("Service discovery requires a running registry server");
    info!("See ice_registry_server.rs for registry implementation");
}

// ============================================================================
// Feature 4: Basic AMI (Asynchronous Method Invocation)
// ============================================================================

async fn demo_ami_basic(proxy: &ObjectPrx) -> anyhow::Result<()> {
    info!("\n{}", "=".repeat(60));
    info!("[Demo] Feature: Basic AMI (Asynchronous Method Invocation)");
    info!("{}", "=".repeat(60));
    
    // Create #[ice_service] generated client using checked_cast
    let client = GreeterPrx::checked_cast(proxy.clone())?;
    
    // Twoway invocation (waits for response)
    info!("[AMI] Twoway invocation with #[ice_service] client...");
    let mut msg = Msg {
        from: "190000".to_string(),
        to: "100000".to_string(),
        msg: "Hello, Ice RPC!".to_string(),
    };
    match timeout(Duration::from_secs(5), client.greet(msg.clone())).await {
        Ok(Ok(reply)) => {
            info!("[AMI] ✓ Twoway response: {}", reply);
        }
        Ok(Err(e)) => {
            info!("[AMI] ✗ Twoway error: {}", e);
        }
        Err(_) => {
            info!("[AMI] ⏱ Twoway timeout");
        }
    }
    
    // Another twoway call
    info!("[AMI] Another twoway call...");
    
    match client.greet(msg).await {
        Ok(reply) => {
            info!("[AMI] ✓ Response: {}", reply);
        }
        Err(e) => {
            info!("[AMI] ✗ Error: {}", e);
        }
    }
    
    Ok(())
}

// ============================================================================
// Feature 5: Macro-Generated Client Proxy
// ============================================================================

async fn demo_macro_client(proxy: ObjectPrx) {
    info!("\n{}", "=".repeat(60));
    info!("[Demo] Feature: Macro-Generated Client Proxy");
    info!("{}", "=".repeat(60));
    
    // Cast to Calculator proxy using checked_cast
    let calc_client = match CalculatorPrx::checked_cast(proxy.clone()) {
        Ok(client) => client,
        Err(e) => {
            info!("[Calculator] ✗ Failed to cast proxy: {}", e);
            return;
        }
    };
    
    // Call add method
    info!("[Calculator] Calling add(42, 58)...");
    let args = (42i32, 58i32);
    let args_bytes = bincode::serialize(&args).unwrap();
    info!("[Calculator] Serialized args: {:?}", args_bytes);
    match calc_client.add(42, 58).await {
        Ok(result) => info!("[Calculator] ✓ add(42, 58) = {}", result),
        Err(e) => info!("[Calculator] ✗ Error: {}", e),
    }
    
    // Call multiply method
    info!("[Calculator] Calling multiply(12, 12)...");
    match calc_client.multiply(12, 12).await {
        Ok(result) => info!("[Calculator] ✓ multiply(12, 12) = {}", result),
        Err(e) => info!("[Calculator] ✗ Error: {}", e),
    }
    
    // Call fibonacci method
    info!("[Calculator] Calling fibonacci(10)...");
    match calc_client.fibonacci(10).await {
        Ok(result) => info!("[Calculator] ✓ fibonacci(10) = {}", result),
        Err(e) => info!("[Calculator] ✗ Error: {}", e),
    }
    
    // Cast to Greeter proxy
    let greeter_client = match GreeterWithCallbackPrx::checked_cast(proxy) {
        Ok(client) => client,
        Err(e) => {
            info!("[Greeter] ✗ Failed to cast proxy: {}", e);
            return;
        }
    };
    
    // Call greet method
    info!("[Greeter] Calling greet('Alice')...");
    match greeter_client.greet_with_callback("Alice".to_string(), "cc".to_string()).await {
        Ok(response) => info!("[Greeter] ✓ Response: {}", response),
        Err(e) => info!("[Greeter] ✗ Error: {}", e),
    }
}

// ============================================================================
// Feature 6: Concurrent RPC Calls
// ============================================================================

async fn demo_concurrent_calls(proxy: ObjectPrx) {
    info!("\n{}", "=".repeat(60));
    info!("[Demo] Feature: Concurrent RPC Calls");
    info!("{}", "=".repeat(60));
    
    // Cast to Calculator proxy
    let calc_client = match CalculatorPrx::checked_cast(proxy) {
        Ok(client) => client,
        Err(e) => {
            info!("[Concurrent] ✗ Failed to cast proxy: {}", e);
            return;
        }
    };
    
    // Launch multiple concurrent calls
    info!("[Concurrent] Launching 3 concurrent calls...");
    
    let client1 = calc_client.clone();
    let client2 = calc_client.clone();
    let client3 = calc_client.clone();
    
    let handle1 = tokio::spawn(async move {
        client1.add(100, 200).await
    });
    
    let handle2 = tokio::spawn(async move {
        client2.multiply(15, 15).await
    });
    
    let handle3 = tokio::spawn(async move {
        client3.fibonacci(15).await
    });
    
    // Wait for all calls to complete
    match handle1.await {
        Ok(Ok(value)) => info!("[Concurrent] ✓ Call 1 (add) completed: {}", value),
        Ok(Err(e)) => info!("[Concurrent] ✗ Call 1 error: {}", e),
        Err(e) => info!("[Concurrent] ✗ Call 1 task error: {}", e),
    }
    
    match handle2.await {
        Ok(Ok(value)) => info!("[Concurrent] ✓ Call 2 (multiply) completed: {}", value),
        Ok(Err(e)) => info!("[Concurrent] ✗ Call 2 error: {}", e),
        Err(e) => info!("[Concurrent] ✗ Call 2 task error: {}", e),
    }
    
    match handle3.await {
        Ok(Ok(value)) => info!("[Concurrent] ✓ Call 3 (fibonacci) completed: {}", value),
        Ok(Err(e)) => info!("[Concurrent] ✗ Call 3 error: {}", e),
        Err(e) => info!("[Concurrent] ✗ Call 3 task error: {}", e),
    }
}

// ============================================================================
// Feature 7: Bidirectional RPC (Callbacks from Server)
// ============================================================================

async fn demo_bidirectional_rpc(
    comm: &Communicator,
    callback_registry: Arc<CallbackRegistry>,
) -> anyhow::Result<()> {
    info!("\n{}", "=".repeat(60));
    info!("[Demo] Feature: Bidirectional RPC (Callbacks)");
    info!("{}", "=".repeat(60));
    
    // Create proxy to greeter service
    info!("[Bidirectional] Connecting to GreeterWithCallback service...");
    let proxy = comm
        .string_to_proxy("GreeterWithCallback:tcp -h 127.0.0.1 -p 9627")  // Must match server identity
        .await?;
    
    // Get multiplexer for callback handling
    let mux = match proxy.mux() {
        Some(mux) => mux.clone(),
        None => {
            anyhow::bail!("Failed to connect to server");
        }
    };
    
    // Cast to typed proxy using checked_cast
    let greeter_client = match GreeterWithCallbackPrx::checked_cast(proxy) {
        Ok(client) => client,
        Err(e) => {
            anyhow::bail!("Failed to cast proxy: {}", e);
        }
    };
    
    // Start callback listener in background
    info!("[Bidirectional] Starting callback listener...");
    let callback_registry_clone = callback_registry.clone();
    let mux_clone = mux.clone();
    
    let listener_handle = tokio::spawn(async move {
        info!("[Callback] ✓ Listener started");
        
        loop {
            match mux_clone.receive().await {
                Ok(Some(message)) => {
                    if message.header.message_type == ice0::message::MessageType::Request {
                        info!("[Callback] 📞 Received callback request from server");
                        
                        if let Err(e) = callback_registry_clone
                            .handle_request(message, mux_clone.clone())
                            .await
                        {
                            info!("[Callback] ✗ Handling error: {}", e);
                        }
                    }
                }
                Ok(None) => {
                    info!("[Callback] Connection closed");
                    break;
                }
                Err(e) => {
                    info!("[Callback] Error: {}", e);
                    break;
                }
            }
        }
    });
    
    // Give listener time to start
    tokio::time::sleep(Duration::from_millis(100)).await;
    
    // Call greet_with_callback (server will callback to client)
    info!("[Bidirectional] Calling greet_with_callback('Bob', 'EventCallback')...");
    match greeter_client
        .greet_with_callback("Bob".to_string(), "EventCallback".to_string())
        .await
    {
        Ok(response) => info!("[Bidirectional] ✓ Response: {}", response),
        Err(e) => info!("[Bidirectional] ✗ Error: {}", e),
    }
    
    // Stop listener
    listener_handle.abort();
    
    Ok(())
}

// ============================================================================
// Feature 8: Streaming (Multiplexed Streams)
// ============================================================================

async fn demo_streaming(proxy: ObjectPrx) {
    info!("\n{}", "=".repeat(60));
    info!("[Demo] Feature: Multiplexed Streams");
    info!("{}", "=".repeat(60));
    
    // Demonstrate that multiple streams can coexist
    info!("[Streaming] Creating multiple concurrent streams...");
    
    // Cast to Calculator proxy using checked_cast
    let calc_client = match CalculatorPrx::checked_cast(proxy) {
        Ok(client) => client,
        Err(e) => {
            info!("[Streaming] ✗ Failed to cast proxy: {}", e);
            return;
        }
    };
    
    // Create clients with different stream IDs using with_stream_id
    let calc_client1 = calc_client.clone();
    let calc_client2 = calc_client.with_stream_id(1);
    
    // Both streams operate independently
    info!("[Streaming] Stream 0: Computing fibonacci(20)...");
    info!("[Streaming] Stream 1: Computing fibonacci(25)...");
    
    let handle1 = tokio::spawn(async move {
        calc_client1.fibonacci(20).await
    });
    
    let handle2 = tokio::spawn(async move {
        calc_client2.fibonacci(25).await
    });
    
    match handle1.await {
        Ok(Ok(result)) => info!("[Streaming] ✓ Stream 0 result: fibonacci(20) = {}", result),
        Ok(Err(e)) => info!("[Streaming] ✗ Stream 0 error: {}", e),
        Err(e) => info!("[Streaming] ✗ Stream 0 task error: {}", e),
    }
    
    match handle2.await {
        Ok(Ok(result)) => info!("[Streaming] ✓ Stream 1 result: fibonacci(25) = {}", result),
        Ok(Err(e)) => info!("[Streaming] ✗ Stream 1 error: {}", e),
        Err(e) => info!("[Streaming] ✗ Stream 1 task error: {}", e),
    }
    
    info!("[Streaming] Both streams completed independently!");
}

// ============================================================================
// Main Client Setup
// ============================================================================

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    // Initialize tracing
    tracing_subscriber::fmt()
        .with_env_filter("info")
        .init();

    info!("╔══════════════════════════════════════════════════════════╗");
    info!("║          Ice RPC Framework - Unified Client              ║");
    info!("╚══════════════════════════════════════════════════════════╝");
    info!("");

    // Create callback registry (for bidirectional RPC)
    let callback_registry = Arc::new(CallbackRegistry::new());
    
    // Register callback servants
    let event_callback = EventCallbackImpl;
    callback_registry.register(
        Identity::new("EventCallback"),
        Arc::new(EventCallbackServant::new(event_callback)),
    );
    
    info!("[Setup] Registered {} callback servant(s)", callback_registry.servant_count());

    // Create communicator
    let comm = Communicator::default().await?;

    // =========================================================================
    // Demo 1: Basic AMI
    // =========================================================================
    info!("\n[Setup] Connecting to Greeter service...");
    let basic_proxy = comm
        .string_to_proxy("Greeter:tcp -h 127.0.0.1 -p 9627")
        .await?;
    
    demo_ami_basic(&basic_proxy).await?;

    // =========================================================================
    // Demo 2: Macro-Generated Client
    // =========================================================================
    info!("\n[Setup] Connecting to Calculator service...");
    let calc_proxy = comm
        .string_to_proxy("Calculator:tcp -h 127.0.0.1 -p 9627")  // Must match server identity (case-sensitive)
        .await?;
    
    demo_macro_client(calc_proxy.clone()).await;

    // =========================================================================
    // Demo 3: Concurrent Calls
    // =========================================================================
    demo_concurrent_calls(calc_proxy.clone()).await;

    // =========================================================================
    // Demo 4: Streaming/Multiplexing
    // =========================================================================
    demo_streaming(calc_proxy.clone()).await;

    // =========================================================================
    // Demo 5: Bidirectional RPC
    // =========================================================================
    if let Err(e) = demo_bidirectional_rpc(&comm, callback_registry).await {
        info!("[Bidirectional] Demo skipped (server may not support callbacks): {}", e);
    }

    // =========================================================================
    // Demo 6: Service Discovery (optional)
    // =========================================================================
    // demo_service_discovery(&comm).await;

    // Shutdown
    info!("\n{}", "=".repeat(60));
    info!("[Client] All demos completed!");
    info!("{}", "=".repeat(60));
    
    comm.shutdown().await?;
    info!("[Client] Client stopped");

    Ok(())
}
