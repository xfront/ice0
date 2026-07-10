//! Instance - Core implementation layer
//!
//! This is the internal implementation layer that holds all core state and logic.
//! Communicator delegates all operations to Instance.
//!
//! Inspired by IceInternal::Instance in ZeroC Ice.

use std::sync::Arc;
use std::time::Duration;

use tokio::sync::RwLock;
use tracing::{error, info};

use crate::adapter::{ObjectAdapter, ObjectAdapterFactory};
use crate::endpoint::Endpoint;
use crate::endpoint::EndpointFactoryManager;
#[cfg(feature = "http2")]
use crate::endpoints::Http2EndpointFactory;
#[cfg(feature = "http3")]
use crate::endpoints::Http3EndpointFactory;
#[cfg(feature = "ipc")]
use crate::endpoints::IpcEndpointFactory;
#[cfg(feature = "ssl")]
use crate::endpoints::SslEndpointFactory;
use crate::endpoints::TcpEndpointFactory;
#[cfg(feature = "udp")]
use crate::endpoints::UdpEndpointFactory;
#[cfg(feature = "ws")]
use crate::endpoints::{WsEndpointFactory, WssEndpointFactory};
use crate::identity::Identity;
use crate::reference::{Reference, RoutableReference};
use crate::mux::Multiplexer;
use crate::proxy::ObjectPrx;
use crate::router::RouterPrx;
use crate::tls_config::TlsConfig;
use crate::transport::Transport;
use crate::properties::Properties;

// Local error types
use crate::{Communicator, ReferenceFactory};
pub(crate) use crate::{IceError, IceResult};
use thiserror::Error;

/// Instance configuration (same as CommunicatorConfig for now)
#[derive(Clone)]
pub struct InstanceConfig {
    /// Configuration properties (Ice-style key-value config)
    pub properties: Properties,
    /// Default timeout for requests
    pub default_timeout: Duration,
    /// Maximum concurrent connections
    pub max_connections: usize,
    /// Enable connection keepalive
    pub keepalive_enabled: bool,
    /// Keepalive interval
    pub keepalive_interval: Duration,
    /// Trace level (0=off, 1=errors, 2=warnings, 3=info, 4=debug)
    pub trace_level: u8,
    /// Default router for all proxies
    pub default_router: Option<ObjectPrx>,
}

impl Default for InstanceConfig {
    fn default() -> Self {
        Self {
            properties: Properties::default(),
            default_timeout: Duration::from_secs(30),
            max_connections: 1000,
            keepalive_enabled: true,
            keepalive_interval: Duration::from_secs(60),
            trace_level: 3,
            default_router: None,
        }
    }
}

/// Instance - Core implementation layer
///
/// Holds all core state and implements all operations.
/// Communicator is a thin wrapper that delegates to Instance.
///
/// This follows the Ice pattern where Instance is the real implementation
/// and Communicator is the public API facade.
pub struct Instance {
    /// Configuration
    pub(crate) config: InstanceConfig,
    /// Whether instance is initialized (modified during shutdown)
    initialized: Arc<RwLock<bool>>,
    /// Connection count (runtime dynamic, needs concurrent access)
    connection_count: Arc<RwLock<usize>>,
    /// Endpoint factory manager (set during new, read-only after)
    endpoint_manager: EndpointFactoryManager,
    /// Default router for all proxies (can be changed at runtime)
    default_router: Arc<RwLock<Option<ObjectPrx>>>,
    /// Default locator for all proxies (can be changed at runtime)
    default_locator: Arc<RwLock<Option<ObjectPrx>>>,
    reference_factory: ReferenceFactory,
    /// Object adapter factory (set during initialize, read-only after)
    object_adapter_factory: Option<ObjectAdapterFactory>,
}

impl Instance {
    /// Create a new instance with custom config
    pub async fn new(config: InstanceConfig) -> IceResult<Arc<Self>> {
        info!("Creating Ice Instance");

        // Create endpoint factory manager
        let factory_manager = EndpointFactoryManager::new();

        // Register default factories
        factory_manager
            .register(TcpEndpointFactory::new())
            .await
            .map_err(|e| IceError::Connection(format!("Failed to register TCP factory: {}", e)))?;

        #[cfg(feature = "udp")]
        {
            factory_manager
                .register(UdpEndpointFactory::new())
                .await
                .map_err(|e| {
                    IceError::Connection(format!("Failed to register UDP factory: {}", e))
                })?;
        }

        #[cfg(feature = "ssl")]
        {
            factory_manager
                .register_with_protocol("ssl".into(), SslEndpointFactory::new())
                .await
                .map_err(|e| {
                    IceError::Connection(format!("Failed to register SSL factory: {}", e))
                })?;
        }

        #[cfg(feature = "ipc")]
        {
            factory_manager
                .register(IpcEndpointFactory::new())
                .await
                .map_err(|e| {
                    IceError::Connection(format!("Failed to register IPC factory: {}", e))
                })?;
        }

        #[cfg(feature = "ws")]
        {
            factory_manager
                .register(WsEndpointFactory::new())
                .await
                .map_err(|e| {
                    IceError::Connection(format!("Failed to register WebSocket factory: {}", e))
                })?;

            factory_manager
                .register_with_protocol("wss".into(), WssEndpointFactory::new())
                .await
                .map_err(|e| {
                    IceError::Connection(format!("Failed to register WSS factory: {}", e))
                })?;
        }

        #[cfg(feature = "http2")]
        {
            factory_manager
                .register(Http2EndpointFactory::new(true))
                .await
                .map_err(|e| {
                    IceError::Connection(format!("Failed to register HTTP/2 factory: {}", e))
                })?;
            factory_manager
                .register_with_protocol("h2c".into(), Http2EndpointFactory::new(false))
                .await
                .map_err(|e| {
                    IceError::Connection(format!("Failed to register HTTPS factory: {}", e))
                })?;
        }

        #[cfg(feature = "http3")]
        {
            factory_manager
                .register(Http3EndpointFactory::new())
                .await
                .map_err(|e| {
                    IceError::Connection(format!("Failed to register HTTP/3 factory: {}", e))
                })?;
        }

        info!(
            "Registered endpoint factories: {:?}",
            factory_manager.registered_protocols().await
        );

        let instance = Arc::new(Self {
            config,
            initialized: Arc::new(RwLock::new(false)), // Will be set to true in initialize()
            connection_count: Arc::new(RwLock::new(0)),
            endpoint_manager: factory_manager,
            default_router: Arc::new(RwLock::new(None)),
            default_locator: Arc::new(RwLock::new(None)),
            reference_factory: ReferenceFactory::new(),
            object_adapter_factory: None, // Will be set in initialize()
        });

        info!("Ice Instance created");
        Ok(instance)
    }

    /// Initialize the instance
    pub async fn initialize(self: &Arc<Self>, comm: Arc<Communicator>) -> IceResult<()> {
        // Set initialized flag
        {
            let mut initialized = self.initialized.write().await;
            *initialized = true;
        }

        // Create and set object adapter factory
        // Use unsafe cell to modify during initialization (single-threaded)
        let factory = ObjectAdapterFactory::new(self.clone(), comm.clone());
        unsafe {
            let ptr = Arc::as_ptr(self) as *mut Instance;
            (*ptr).object_adapter_factory = Some(factory);
        }

        info!("Ice Instance initialized");
        Ok(())
    }

    /// Get the object adapter factory
    pub fn object_adapter_factory(&self) -> Option<&ObjectAdapterFactory> {
        self.object_adapter_factory.as_ref()
    }

    /// Get the endpoint factory manager
    pub fn endpoint_manager(&self) -> &EndpointFactoryManager {
        &self.endpoint_manager
    }

    /// Shutdown the instance
    pub async fn shutdown(&self) -> IceResult<()> {
        info!("Shutting down Ice Instance");

        // Deactivate all adapters
        if let Some(ref fac) = self.object_adapter_factory {
            fac.shutdown().await;
        }

        let mut initialized = self.initialized.write().await;
        *initialized = false;

        info!("Ice Instance shutdown complete");
        Ok(())
    }

    /// Check if instance is initialized
    pub async fn is_initialized(&self) -> bool {
        *self.initialized.read().await
    }

    /// Set the default router
    pub async fn set_default_router(&self, router: Option<ObjectPrx>) {
        let mut default_router = self.default_router.write().await;

        if let Some(ref r) = router {
            info!("Default router set: {}", r);
        } else {
            info!("Default router cleared");
        }

        *default_router = router;
    }

    /// Get the default router
    pub async fn get_default_router(&self) -> Option<ObjectPrx> {
        self.default_router.read().await.clone()
    }
    
    /// Set the default locator
    pub async fn set_default_locator(&self, locator: Option<ObjectPrx>) {
        let mut default_locator = self.default_locator.write().await;
        
        if let Some(ref l) = locator {
            info!("Default locator set: {}", l);
        } else {
            info!("Default locator cleared");
        }
        
        *default_locator = locator;
    }
    
    /// Get the default locator
    pub async fn get_default_locator(&self) -> Option<ObjectPrx> {
        self.default_locator.read().await.clone()
    }

    /// Create a proxy from string (stringToProxy)
    pub async fn string_to_proxy(&self, proxy_string: &str) -> IceResult<ObjectPrx> {
        // Parse proxy string format: "Identity:endpoint"
        let parts: Vec<&str> = proxy_string.splitn(2, ':').collect();
        if parts.len() != 2 {
            return Err(IceError::Connection(format!(
                "Invalid proxy string format (expected 'Identity:endpoint'): {}",
                proxy_string
            )));
        }

        let identity = crate::identity::Identity::from_string(parts[0])
            .map_err(|e| IceError::Connection(format!("Invalid identity: {}", e)))?;
        let endpoint = self
            .endpoint_manager
            .create_endpoint(parts[1])
            .await
            .map_err(|e| IceError::Connection(format!("Invalid endpoint: {}", e)))?;

        let reference = Arc::new(RoutableReference::new(identity, vec![endpoint]));

        // Connect to the endpoint
        let mut proxy = self.connect_to_reference(reference).await?;

        // Apply default router if configured
        if let Some(router) = self.get_default_router().await {
            proxy = proxy.ice_router(Some(router));
        }

        Ok(proxy)
    }

    /// Create a proxy with specific endpoints
    pub async fn create_proxy_with_endpoints(
        &self,
        identity: Identity,
        endpoints: Vec<String>,
    ) -> IceResult<ObjectPrx> {
        if endpoints.is_empty() {
            return Err(IceError::Connection("No endpoints provided".to_string()));
        }

        let identity_str = identity.to_string();
        let endpoint_count = endpoints.len();

        // Create endpoints sequentially (async operations)
        let mut endpoint_list = Vec::with_capacity(endpoint_count);
        for e in &endpoints {
            let endpoint = self
                .endpoint_manager
                .create_endpoint(e)
                .await
                .map_err(|e| IceError::Connection(format!("Failed to create endpoint: {}", e)))?;
            endpoint_list.push(endpoint);
        }

        // Create object reference with provided endpoints
        let reference = Arc::new(RoutableReference::new(identity, endpoint_list));

        // Connect to the first endpoint
        let mut proxy = self.connect_to_reference(reference).await?;

        // Apply default router if configured
        if let Some(router) = self.get_default_router().await {
            proxy = proxy.ice_router(Some(router));
        }

        info!(
            "Created proxy for {} with {} endpoints",
            identity_str, endpoint_count
        );

        Ok(proxy)
    }

    /// Create a direct proxy (without connecting)
    pub fn create_direct_proxy(&self, reference: Arc<dyn Reference>) -> ObjectPrx {
        ObjectPrx::new(reference)
    }

    /// Connect to an object reference
    async fn connect_to_reference(&self, reference: Arc<dyn Reference>) -> IceResult<ObjectPrx> {
        let endpoints = reference.endpoints();
        let endpoint = endpoints.first()
            .ok_or_else(|| IceError::Connection("No endpoints in reference".to_string()))?;

        // HTTP/3 requires TLS, use insecure client config for development
        let tls_config = if endpoint.protocol() == "http3" || endpoint.protocol() == "https" {
            Some(crate::tls_config::TlsConfig::insecure_client())
        } else {
            None
        };

        // Use the Endpoint trait's connect method
        let transport = endpoint
            .connect(tls_config.as_ref())
            .await
            .map_err(|e| IceError::Connection(format!("Connection failed: {}", e)))?;

        self.create_proxy_with_transport(reference, transport).await
    }

    /// Helper method to create a proxy with any transport type
    async fn create_proxy_with_transport<T: Transport + 'static>(
        &self,
        reference: Arc<dyn Reference>,
        transport: T,
    ) -> IceResult<ObjectPrx> {
        let mux = Arc::new(Multiplexer::new(transport));

        // Start multiplexer
        let mux_clone = mux.clone();
        tokio::spawn(async move {
            if let Err(e) = mux_clone.run_receive_loop().await {
                error!("Multiplexer error: {}", e);
            }
        });

        // Increment connection count
        {
            let mut count = self.connection_count.write().await;
            *count += 1;
        }

        info!("Connected and created proxy for: {}", reference.identity());

        Ok(ObjectPrx::with_mux(reference, mux))
    }

    /// Get the number of active connections
    pub async fn connection_count(&self) -> usize {
        *self.connection_count.read().await
    }

    /// Get configuration
    pub fn config(&self) -> &InstanceConfig {
        &self.config
    }

    pub fn reference_factory(&self) -> &ReferenceFactory {
        &self.reference_factory
    }
}

/// Drop implementation ensures clean shutdown
impl Drop for Instance {
    fn drop(&mut self) {
        // Note: Can't do async operations in drop
        // Resources will be cleaned up when tokio runtime shuts down
        info!("Instance dropped");
    }
}
