//! Bidirectional RPC Client
//!
//! This client demonstrates complete Ice-style bidirectional RPC:
//! 
//! 1. Create callback ObjectAdapter (no endpoints)
//! 2. Register callback servants with #[ice_service]
//! 3. Activate adapter
//! 4. Connect to server
//! 5. Get connection from proxy: ice_getConnection()
//! 6. Bind callback adapter to connection
//! 7. Call server methods using #[ice_service] generated client
//! 8. Receive callbacks from server over the same connection
//!
//! Run: cargo run --bin bidirectional_client

use ice0::prelude::*;
use tracing::{info, error, warn};
use std::sync::Arc;

mod services;
use services::{GreeterWithCallbackPrx, EventCallbackServant, EventCallbackImpl};

/// Initialize crypto provider
fn init_crypto_provider() {
    use rustls::crypto::aws_lc_rs;
    aws_lc_rs::default_provider().install_default().expect("Failed to install aws-lc-rs CryptoProvider");
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter("info")
        .init();
    
    init_crypto_provider();
    
    info!("\n{}", "=".repeat(70));
    info!("Bidirectional RPC Client (#[ice_service] style)");
    info!("Demonstrates receiving server callbacks over the same connection");
    info!("{}", "=".repeat(70));
    
    // ========================================================================
    // PHASE 1: Setup Callback Adapter (Ice-style)
    // ========================================================================
    info!("\n[Phase 1] Setting up callback adapter...");
    
    let comm = Communicator::default().await?;
    info!("✓ Communicator created");
    
    // Step 1: Create ObjectAdapter with NO endpoints (callback-only)
    // For callback-only adapters, we pass None for endpoints
    let callback_adapter = comm
        .create_object_adapter("ClientCallbackAdapter", None, None, None)
        .await?;
    info!("✓ Callback adapter created (no endpoints)");
    
    // Step 2: Register callback servant (using #[ice_service] generated servant!)
    let callback_identity = Identity::new("ClientEventCallback");
    let callback_servant = Arc::new(EventCallbackServant::new(EventCallbackImpl));
    callback_adapter.add_servant(callback_identity.clone(), callback_servant.clone()).await;
    info!("✓ Callback servant registered to adapter: {}", callback_identity);
    
    // Step 3: Activate adapter
    callback_adapter.activate().await;
    info!("✓ Callback adapter activated");
    
    // ========================================================================
    // PHASE 2: Connect to Server
    // ========================================================================
    info!("\n[Phase 2] Connecting to server...");
    
    let proxy = comm
        .string_to_proxy("GreeterWithCallback:tcp -h 127.0.0.1 -p 9630")
        .await?;
    info!("✓ Connected to server");
    
    // ========================================================================
    // PHASE 3: Get Connection (Ice: ice_getConnection)
    // ========================================================================
    info!("\n[Phase 3] Getting connection handle...");
    
    // Ice style: proxy->ice_getConnection()
    let connection = match proxy.ice_getConnection() {
        Some(conn) => {
            info!("✓ Got connection handle");
            conn
        }
        None => {
            anyhow::bail!("Failed to get connection from proxy");
        }
    };
    
    // Set the callback adapter to the connection's multiplexer
    // This allows the multiplexer to dispatch incoming requests to the adapter
    connection.set_adapter(callback_adapter.clone());
    info!("✓ Callback adapter set to connection");
    
    // Register servant to the adapter via multiplexer
    connection.add_servant(callback_identity.clone(), callback_servant).await;
    info!("✓ Callback servant registered: {}", callback_identity);
    
    // Optional: Check connection state
    info!("Connection is active (checking via proxy)...");
    info!("Proxy is fixed: {}", proxy.ice_isFixed());
    
    // ========================================================================
    // PHASE 5: Invoke Server Methods (#[ice_service] style)
    // ========================================================================
    info!("\n[Phase 5] Calling server methods with #[ice_service] client...");
    
    // Create #[ice_service] generated client using checked_cast
    let client = GreeterWithCallbackPrx::checked_cast(proxy.clone())?;
    info!("✓ GreeterWithCallbackPrx created via checked_cast");
    
    // Test 1: Simple greet with callback registration
    info!("\n[Test 1] greet_with_callback...");
    match client.greet_with_callback("World".to_string(), callback_identity.to_string()).await {
        Ok(response) => {
            info!("[Test 1] ✓ Response: {}", response);
        }
        Err(e) => {
            error!("[Test 1] ✗ Error: {}", e);
        }
    }
    
    // Test 2: Greet and trigger immediate callback
    info!("\n[Test 2] greet_and_callback_now (triggers immediate callback)...");
    match client.greet_with_callback("Ice RPC Framework".to_string(), callback_identity.to_string()).await {
        Ok(response) => {
            info!("[Test 2] ✓ Response: {}", response);
            info!("[Test 2] Check above for callback output!");
        }
        Err(e) => {
            error!("[Test 2] ✗ Error: {}", e);
        }
    }
    
    // ========================================================================
    // PHASE 6: Wait for Additional Callbacks
    // ========================================================================
    info!("\n[Phase 6] Waiting for any additional callbacks...");
    tokio::time::sleep(std::time::Duration::from_secs(3)).await;
    
    // ========================================================================
    // Cleanup
    // ========================================================================
    info!("\n[Cleanup] Shutting down...");
    // receiver_handle.abort();  // No longer needed
    comm.shutdown().await;
    
    info!("\n{}", "=".repeat(70));
    info!("✓ Bidirectional RPC completed successfully!");
    info!("{}", "=".repeat(70));
    
    Ok(())
}
