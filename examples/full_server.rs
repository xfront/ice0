//! Ice RPC Framework - Unified Server Example
//!
//! This server demonstrates ALL features of the Ice RPC framework:
//! - Basic servant dispatch (manual implementation)
//! - #[ice_service] macro-generated services
//! - Bidirectional RPC (callbacks to clients)
//! - Service discovery and registry
//! - Multiplexed connections
//! - Async operations
//!
//! Run with: cargo run --bin ice_server

mod services;

use std::sync::Arc;
use std::time::Duration;

use ice0::prelude::*;
use tracing::info;
use services::{
    Greeter, GreeterImpl, GreeterServant,
    Calculator, CalculatorImpl, CalculatorServant,
    GreeterWithCallback, GreeterWithCallbackImpl, GreeterWithCallbackServant,
    EventCallback, EventCallbackImpl, EventCallbackServant,
};

// ============================================================================
// Feature 1: Manual Servant Implementation (Basic)
// ============================================================================

/// Manual servant implementation - lowest level control
struct BasicGreeterServant;

#[async_trait::async_trait]
impl Servant for BasicGreeterServant {
    async fn dispatch(
        &self,
        identity: &Identity,
        operation: &str,
        request: Vec<u8>,
        context: RequestContext,
    ) -> std::result::Result<Vec<u8>, DispatchError> {
        info!("[Basic] Dispatch: {}.{} ", identity, operation);

        match operation {
            "greet" => {
                let name: String = bincode::deserialize(&request)
                    .map_err(|e| DispatchError::Serialization(e.to_string()))?;
                
                tokio::time::sleep(Duration::from_millis(10)).await;
                
                let response = format!("Hello, {}! (from Basic Servant)", name);
                Ok(bincode::serialize(&response)
                    .map_err(|e| DispatchError::Serialization(e.to_string()))?)
            }
            "ping" => {
                Ok(bincode::serialize(&"pong".to_string())
                    .map_err(|e| DispatchError::Serialization(e.to_string()))?)
            }
            _ => Err(DispatchError::OperationNotFound(operation.to_string())),
        }
    }
}

// ============================================================================
// Main Server Setup
// ============================================================================

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    // Initialize tracing
    tracing_subscriber::fmt()
        .with_env_filter("info")
        .init();

    info!("╔══════════════════════════════════════════════════════════╗");
    info!("║          Ice RPC Framework - Unified Server              ║");
    info!("╚══════════════════════════════════════════════════════════╝");
    info!("");
    info!("Features enabled:");
    info!("  ✓ Basic Servant (manual implementation)");
    info!("  ✓ #[ice_service] Macro-Generated Services");
    info!("  ✓ Bidirectional RPC (callbacks)");
    info!("  ✓ Multiplexed Connections");
    info!("  ✓ Async Operations");
    info!("");

    // Create communicator
    let comm = Communicator::default().await?;

    // Create adapter from Properties configuration
    // Endpoints are passed as a string (Ice-style format)
    let adapter = comm
        .create_object_adapter(
            "UnifiedServerAdapter",
            Some("tcp -h 127.0.0.1 -p 9627 : h2 -h 127.0.0.1 -p 9628".to_string()),
            None,
            None
        )
        .await?;

    // Register Feature 1: Basic Servant
    info!("[Setup] Registering Basic Greeter Servant...");
    adapter.add_servant(
        Identity::new("basic_greeter"),
        Arc::new(BasicGreeterServant),
    ).await;
    
    // Register Greeter service (#[ice_service] generated)
    info!("[Setup] Registering Greeter Service (#[ice_service])...");
    let greeter_servant = GreeterServant::new(GreeterImpl);
    adapter.add_servant(
        Identity::new("Greeter"),  // Must match trait name exactly
        Arc::new(greeter_servant),
    ).await;

    // Register Feature 2: Calculator Service (macro-generated)
    info!("[Setup] Registering Calculator Service...");
    let calculator_servant = CalculatorServant::new(CalculatorImpl);
    adapter.add_servant(
        Identity::new("Calculator"),  // Must match trait name exactly (case-sensitive)
        Arc::new(calculator_servant),
    ).await;

    // Register Feature 3 & 4: Greeter with Callback Support
    info!("[Setup] Registering Greeter Service...");
    let greeter_servant = GreeterWithCallbackServant::new(GreeterWithCallbackImpl);
    adapter.add_servant(
        Identity::new("GreeterWithCallback"),  // Must match trait name exactly (case-sensitive)
        Arc::new(greeter_servant),
    ).await;

    // Register EventCallback service (for receiving callbacks FROM clients)
    info!("[Setup] Registering EventCallback Service...");
    let callback_servant = EventCallbackServant::new(EventCallbackImpl);
    adapter.add_servant(
        Identity::new("EventCallback"),
        Arc::new(callback_servant),
    ).await;

    // Activate adapter
    adapter.activate().await;

    info!("");
    info!("╔══════════════════════════════════════════════════════════╗");
    info!("║  Server ready! Listening on: {}           ║", adapter.endpoints()[0].protocol());
    info!("╚══════════════════════════════════════════════════════════╝");
    info!("");
    info!("Available services:");
    info!("  • basic_greeter   - Basic manual servant (greet, ping)");
    info!("  • calculator      - Macro-generated service (add, multiply, fibonacci)");
    info!("  • greeter         - Service with callback support");
    info!("  • EventCallback   - Callback endpoint for bidirectional RPC");
    info!("");
    info!("Press Ctrl+C to stop");

    // Wait for shutdown signal
    tokio::signal::ctrl_c().await?;
    info!("\nShutting down...");

    comm.shutdown().await?;
    info!("Server stopped");

    Ok(())
}
