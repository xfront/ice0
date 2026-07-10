//! ServantLocator Example
//! 
//! Demonstrates how to use ServantLocator for dynamic servant lookup,
//! similar to ZeroC Ice's ServantLocator feature.
//!
//! ServantLocator allows you to:
//! - Dynamically create servants on demand
//! - Implement servant pooling
//! - Load balance across multiple servant instances
//! - Implement lazy initialization patterns

use ice0::prelude::*;
use ice0::adapter::{Servant, ServantLocator, DispatchError, RequestContext};
use async_trait::async_trait;
use std::sync::Arc;
use std::collections::HashMap;
use tokio::sync::RwLock;
use tracing::{info, error};

// Initialize aws-lc-rs CryptoProvider for rustls
fn init_crypto_provider() {
    use rustls::crypto::aws_lc_rs;
    aws_lc_rs::default_provider().install_default().expect("Failed to install aws-lc-rs CryptoProvider");
}

/// Example servant implementation
struct DynamicGreeterServant {
    name: String,
}

#[async_trait]
impl Servant for DynamicGreeterServant {
    async fn dispatch(
        &self,
        identity: &Identity,
        operation: &str,
        request: Vec<u8>,
        _context: RequestContext,
    ) -> std::result::Result<Vec<u8>, DispatchError> {
        info!(
            "DynamicGreeterServant dispatch: identity={}, operation={}",
            identity, operation
        );

        match operation {
            "greet" => {
                let name: String = bincode::deserialize(&request)
                    .map_err(|e| DispatchError::Unknown(format!("Deserialize error: {}", e)))?;
                
                let response = format!("Hello, {}! I'm servant '{}' created on demand.", name, self.name);
                bincode::serialize(&response)
                    .map_err(|e| DispatchError::Unknown(format!("Serialize error: {}", e)))
            }
            _ => Err(DispatchError::Unknown(format!("Unknown operation: {}", operation))),
        }
    }
}

/// Example ServantLocator that creates servants on demand
struct LazyServantLocator {
    // Cache of created servants
    cache: Arc<RwLock<HashMap<String, Arc<dyn Servant>>>>,
    // Counter for generating unique servant names
    counter: Arc<RwLock<u64>>,
}

impl LazyServantLocator {
    fn new() -> Self {
        Self {
            cache: Arc::new(RwLock::new(HashMap::new())),
            counter: Arc::new(RwLock::new(0)),
        }
    }
}

#[async_trait]
impl ServantLocator for LazyServantLocator {
    async fn locate(
        &self,
        identity: &Identity,
        _operation: &str,
        _cookie: &mut Option<String>,
    ) -> std::result::Result<Arc<dyn Servant>, DispatchError> {
        let identity_str = identity.to_string();
        
        // Check cache first
        {
            let cache = self.cache.read().await;
            if let Some(servant) = cache.get(&identity_str) {
                info!("Servant found in cache: {}", identity_str);
                return Ok(servant.clone());
            }
        }
        
        // Create new servant on demand
        let mut counter = self.counter.write().await;
        *counter += 1;
        let servant_name = format!("DynamicGreeter-{}", counter);
        drop(counter);
        
        info!("Creating new servant on demand: {} -> {}", identity_str, servant_name);
        
        let servant = Arc::new(DynamicGreeterServant {
            name: servant_name.clone(),
        });
        
        // Cache it for future use
        let mut cache = self.cache.write().await;
        cache.insert(identity_str, servant.clone());
        
        Ok(servant)
    }

    async fn finished(
        &self,
        identity: &Identity,
        _operation: &str,
        _cookie: Option<String>,
    ) {
        info!("Dispatch finished for identity: {}", identity);
        // Could implement cleanup logic here
    }
}

/// Example ServantLocator that implements simple load balancing
struct LoadBalancedServantLocator {
    servants: Vec<Arc<dyn Servant>>,
    current: Arc<RwLock<usize>>,
}

impl LoadBalancedServantLocator {
    fn new(servants: Vec<Arc<dyn Servant>>) -> Self {
        Self {
            servants,
            current: Arc::new(RwLock::new(0)),
        }
    }
}

#[async_trait]
impl ServantLocator for LoadBalancedServantLocator {
    async fn locate(
        &self,
        identity: &Identity,
        _operation: &str,
        _cookie: &mut Option<String>,
    ) -> std::result::Result<Arc<dyn Servant>, DispatchError> {
        if self.servants.is_empty() {
            return Err(DispatchError::Unknown("No servants available".to_string()));
        }
        
        // Round-robin load balancing
        let mut current = self.current.write().await;
        let idx = *current % self.servants.len();
        let servant = self.servants[idx].clone();
        *current = (*current + 1) % self.servants.len();
        drop(current);
        
        info!(
            "Load balanced dispatch to servant {} for identity: {}",
            idx, identity
        );
        
        Ok(servant)
    }

    async fn finished(
        &self,
        identity: &Identity,
        _operation: &str,
        _cookie: Option<String>,
    ) {
        info!("Load balanced dispatch finished: {}", identity);
    }
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    // Initialize tracing
    tracing_subscriber::fmt()
        .with_env_filter("info")
        .init();

    // Initialize aws-lc-rs CryptoProvider
    init_crypto_provider();

    info!("========================================");
    info!("Ice RPC - ServantLocator Example");
    info!("========================================\n");

    // Create communicator
    let comm = Communicator::default().await?;
    info!("[Setup] Communicator created\n");

    // Create adapter with IPC endpoint
    #[cfg(unix)]
    let ipc_path = "/tmp/ice_locator.sock";
    #[cfg(windows)]
    let ipc_path = "ice_locator_pipe";

    let adapter = comm
        .create_object_adapter(
            "LocatorAdapter",
            Some(format!("ipc -p {}", ipc_path)),
            None, None,
        )
        .await?;

    // =========================================================================
    // Example 1: Lazy Servant Locator
    // =========================================================================
    info!("[Example 1] Setting up Lazy Servant Locator...");
    let lazy_locator = Arc::new(LazyServantLocator::new());
    adapter.add_servant_locator("", lazy_locator).await;
    info!("[Example 1] ✅ Lazy locator registered (empty category = default)\n");

    // =========================================================================
    // Example 2: Load Balanced Servant Locator
    // =========================================================================
    info!("[Example 2] Setting up Load Balanced Servant Locator...");
    
    // Create a pool of servants
    let mut servants = Vec::new();
    for i in 1..=3 {
        servants.push(Arc::new(DynamicGreeterServant {
            name: format!("PooledGreeter-{}", i),
        }) as Arc<dyn Servant>);
    }
    
    let lb_locator = Arc::new(LoadBalancedServantLocator::new(servants));
    adapter.add_servant_locator("lb", lb_locator).await;
    info!("[Example 2] ✅ Load balanced locator registered (category='lb')\n");

    // Activate adapter
    adapter.activate().await;
    info!("[Setup] ✅ Adapter activated\n");

    // =========================================================================
    // Summary
    // =========================================================================
    info!("========================================");
    info!("Server Ready!");
    info!("========================================");
    info!("\nEndpoint: ipc -p {}", ipc_path);
    info!("\nServant Locators:");
    info!("  - Default locator (LazyServantLocator)");
    info!("  - Category 'lb' (LoadBalancedServantLocator with 3 pooled servants)");
    info!("\nTest with client:");
    info!("  cargo run --bin servant_locator_client");
    info!("\nPress Ctrl+C to stop\n");

    // Wait for shutdown signal
    tokio::signal::ctrl_c().await?;
    info!("\nShutting down...");

    comm.shutdown().await?;
    info!("Server stopped");

    Ok(())
}
