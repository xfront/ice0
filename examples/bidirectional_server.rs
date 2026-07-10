//! Bidirectional RPC Server
//!
//! This server demonstrates how to:
//! 1. Accept client connections
//! 2. Receive callback identity from clients
//! 3. Create fixed proxies bound to the client connection
//! 4. Invoke callbacks to clients over the same connection
//!
//! Run: cargo run --bin bidirectional_server

mod services;

use ice0::prelude::*;
use tracing::{info, error, warn};
use std::sync::Arc;
use std::time::Duration;

/// GreeterWithCallback servant implementation
/// This service can callback the client
pub struct GreeterWithCallbackServerImpl;

#[async_trait::async_trait]
impl ice0::adapter::Servant for GreeterWithCallbackServerImpl {
    async fn dispatch(
        &self,
        identity: &Identity,
        operation: &str,
        request: Vec<u8>,
        context: RequestContext,
    ) -> std::result::Result<Vec<u8>, ice0::adapter::DispatchError> {
        info!("[Server] Received: {}::{}", identity, operation);
        
        match operation {
            "greet_with_callback" => {
                // Parse request: (name, callback_identity)
                let (name, callback_identity_str): (String, String) = bincode::deserialize(&request)
                    .map_err(|e| ice0::adapter::DispatchError::Serialization(e.to_string()))?;
                
                info!("[Server] Greeting: {}, will callback to: {}", name, callback_identity_str);
                
                // Get the connection from context
                // In a real implementation, the connection would be passed via context
                // For now, we'll demonstrate the concept
                
                let response = format!("Hello, {}! Server will send callbacks to {}", name, callback_identity_str);
                
                Ok(bincode::serialize(&response)
                    .map_err(|e| ice0::adapter::DispatchError::Serialization(e.to_string()))?)
            }
            "greet_and_callback_now" => {
                // This method actually performs the callback immediately
                let (name, callback_identity_str): (String, String) = bincode::deserialize(&request)
                    .map_err(|e| ice0::adapter::DispatchError::Serialization(e.to_string()))?;
                
                info!("[Server] Processing greet_and_callback_now for: {}", name);
                
                // Get connection from context
                if let Some(callback_proxy) = context.callback_proxy(Identity::new(&callback_identity_str)) {
                    info!("[Server] Got callback proxy, sending callbacks...");
                    
                    info!("[Server] Created callback proxy for: {}", callback_identity_str);
                    
                    // Send callback to client
                    let event_data = bincode::serialize(&format!("Hello from server! Greeting: {}", name))
                        .map_err(|e| ice0::adapter::DispatchError::Serialization(e.to_string()))?;
                    
                    match callback_proxy.invoke("onEvent", event_data).await {
                        Ok(response) => {
                            let response_str: String = bincode::deserialize(&response)
                                .map_err(|e| ice0::adapter::DispatchError::Serialization(e.to_string()))?;
                            info!("[Server] ✓ Callback succeeded: {}", response_str);
                        }
                        Err(e) => {
                            error!("[Server] ✗ Callback failed: {}", e);
                        }
                    }
                    
                    // Send progress callback
                    let progress_data = bincode::serialize(&100u32)
                        .map_err(|e| ice0::adapter::DispatchError::Serialization(e.to_string()))?;
                    
                    if let Err(e) = callback_proxy.invoke("onProgress", progress_data).await {
                        warn!("[Server] Progress callback failed: {}", e);
                    }
                } else {
                    warn!("[Server] No connection in context, cannot callback");
                }
                
                let response = format!("Hello, {}! Callbacks sent to {}", name, callback_identity_str);
                Ok(bincode::serialize(&response)
                    .map_err(|e| ice0::adapter::DispatchError::Serialization(e.to_string()))?)
            }
            _ => Err(ice0::adapter::DispatchError::OperationNotFound(operation.to_string())),
        }
    }
}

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
    info!("Bidirectional RPC Server");
    info!("Demonstrates server-to-client callbacks over existing connections");
    info!("{}", "=".repeat(70));
    
    // Create communicator
    let comm = Communicator::default().await?;
    info!("✓ Communicator created");
    
    // Create adapter with TCP endpoint
    let adapter = comm
        .create_object_adapter(
            "BidirectionalServer",
            Some("tcp -h 127.0.0.1 -p 9630".to_string()),
            None,
            None
        )
        .await?;
    info!("✓ Adapter created, listening on tcp -h 127.0.0.1 -p 9630");
    
    // Register GreeterWithCallback service
    let greeter_servant = Arc::new(GreeterWithCallbackServerImpl);
    adapter.add_servant(
        Identity::new("GreeterWithCallback"),
        greeter_servant,
    ).await;
    info!("✓ GreeterWithCallback service registered");
    
    // Activate adapter
    adapter.activate().await;
    info!("✓ Adapter activated");
    
    info!("\n{}", "=".repeat(70));
    info!("Server ready!");
    info!("Waiting for client connections...");
    info!("{}", "=".repeat(70));
    info!("\nAvailable methods:");
    info!("  • greet_with_callback(name, callback_identity) - Register for callbacks");
    info!("  • greet_and_callback_now(name, callback_identity) - Immediate callback");
    info!("\nPress Ctrl+C to stop");
    
    // Wait for shutdown
    tokio::signal::ctrl_c().await?;
    info!("\nShutting down...");
    
    comm.shutdown().await?;
    info!("✓ Server stopped");
    
    Ok(())
}
