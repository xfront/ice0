//! Communicator - Central entry point for Ice RPC framework
//!
//! Inspired by Ice::Communicator in ZeroC Ice.
//! This is a thin wrapper that delegates all operations to Instance.
//!
//! Architecture:
//!   Communicator (public API) → Instance (implementation)

use std::sync::Arc;
use std::time::Duration;

use crate::adapter::{ObjectAdapter, ObjectAdapterFactory};
use crate::endpoint::EndpointFactoryManager;
use crate::identity::Identity;
use crate::reference::{Reference, RoutableReference};
use crate::instance::{IceError, Instance, InstanceConfig};
use crate::proxy::ObjectPrx;
use crate::router::{RouterPrx, RouterError, RouterResult};
use crate::tls_config::TlsConfig;
use crate::{IceResult, Properties};
use tracing::info;

/// Communicator configuration
/// Re-export from InstanceConfig for backward compatibility
pub type CommunicatorConfig = InstanceConfig;

/// Communicator - central manager for Ice RPC
///
/// This is a thin wrapper around Instance.
/// All operations are delegated to Instance.
///
/// Similar to Ice::Communicator in ZeroC Ice.
/// Provides async API for all operations.
pub struct Communicator {
    /// Core implementation
    instance: Arc<Instance>,
}

impl Communicator {
    pub async fn default() -> IceResult<Arc<Self>> {
        let conf = CommunicatorConfig::default();
        Self::new(conf).await
    }

    /// Create a new communicator with default config
    pub async fn new(conf: CommunicatorConfig) -> IceResult<Arc<Self>> {
        let instance = Instance::new(conf.clone()).await?;
        let obj = Arc::new(Self {
            instance: instance.clone(),
        });

        instance.initialize(obj.clone()).await?;
        Ok(obj)
    }

    /// Shutdown the communicator
    pub async fn shutdown(&self) -> IceResult<()> {
        self.instance.shutdown().await
    }

    /// Check if communicator is initialized
    pub async fn is_initialized(&self) -> bool {
        self.instance.is_initialized().await
    }

    /// Rust style: set default router
    pub async fn set_default_router(&self, router: Option<ObjectPrx>) {
        self.instance.set_default_router(router).await;
    }

    /// Rust style: get default router
    pub async fn get_default_router(&self) -> Option<ObjectPrx> {
        self.instance.get_default_router().await
    }
    
    /// Rust style: set default locator
    pub async fn set_default_locator(&self, locator: Option<ObjectPrx>) {
        self.instance.set_default_locator(locator).await;
    }
    
    /// Rust style: get default locator
    pub async fn get_default_locator(&self) -> Option<ObjectPrx> {
        self.instance.get_default_locator().await
    }

    pub async fn is_shutdown(&self) -> bool {
        !self.is_initialized().await
    }


    /// Get all object adapters
    pub async fn get_adapters(&self) -> Vec<Arc<ObjectAdapter>> {
        if let Some(factory) = self.instance.object_adapter_factory() {
            factory.get_adapters().await
        } else {
            Vec::new()
        }
    }

    /// Create a new object adapter with optional TLS configuration
    pub async fn create_object_adapter(
        &self,
        name: &str,
        endpoints: Option<String>,
        tls_config: Option<TlsConfig>,
        router: Option<Box<dyn RouterPrx>>,
    ) -> IceResult<Arc<ObjectAdapter>> {
        // Parse endpoint strings into endpoint objects
        if let Some(endpoints) = endpoints {
            self.get_properties().set_property(format!("{}.Endpoints", name.to_string()), endpoints).await;
        }
        
        // Forward to ObjectAdapterFactory
        if let Some(factory) = self.instance.object_adapter_factory() {
            factory
                .create_object_adapter(name, tls_config, router)
                .await
        } else {
            Err(IceError::Connection(
                "Object adapter factory not initialized".into(),
            ))
        }
    }


    /// Create a proxy from string (stringToProxy)
    pub async fn string_to_proxy(&self, proxy_string: &str) -> IceResult<ObjectPrx> {
        self.instance.string_to_proxy(proxy_string).await
    }

    /// Create a proxy with specific endpoints
    pub async fn create_proxy_with_endpoints(
        &self,
        identity: Identity,
        endpoints: Vec<String>,
    ) -> IceResult<ObjectPrx> {
        self.instance
            .create_proxy_with_endpoints(identity, endpoints)
            .await
    }

    /// Create a direct proxy (without connecting)
    pub fn create_direct_proxy(&self, reference: Arc<dyn Reference>) -> ObjectPrx {
        self.instance.create_direct_proxy(reference)
    }

    /// Get the number of active connections
    pub async fn connection_count(&self) -> usize {
        self.instance.connection_count().await
    }

    /// Get configuration
    pub fn config(&self) -> &CommunicatorConfig {
        self.instance.config()
    }

    pub fn  get_properties(&self) -> &Properties {
        &self.instance.config.properties
    }
}

/// Drop implementation ensures clean shutdown
impl Drop for Communicator {
    fn drop(&mut self) {
        // Instance will be dropped when Arc count reaches 0
        info!("Communicator dropped");
    }
}

/// Helper function to initialize a communicator and create a server
pub async fn create_server(
    adapter_name: &str,
    endpoints: &str,
) -> IceResult<(Arc<Communicator>, Arc<ObjectAdapter>)> {
    let comm = Communicator::new(CommunicatorConfig::default()).await?;

    let adapter = comm.create_object_adapter(adapter_name, Some(endpoints.to_string()), None, None).await?;
    Ok((comm, adapter))
}

/// Helper function to initialize a communicator and create a client proxy
pub async fn create_proxy(proxy_string: &str) -> IceResult<ObjectPrx> {
    let comm = Communicator::new(CommunicatorConfig::default()).await?;

    let proxy = comm.string_to_proxy(proxy_string).await?;

    Ok(proxy)
}

/// Builder pattern for communicator initialization
pub struct CommunicatorBuilder {
    config: CommunicatorConfig,
}

impl CommunicatorBuilder {
    pub fn new() -> Self {
        Self {
            config: CommunicatorConfig::default(),
        }
    }

    pub fn timeout(mut self, timeout: Duration) -> Self {
        self.config.default_timeout = timeout;
        self
    }

    pub fn max_connections(mut self, max: usize) -> Self {
        self.config.max_connections = max;
        self
    }

    pub fn keepalive(mut self, enabled: bool, interval: Duration) -> Self {
        self.config.keepalive_enabled = enabled;
        self.config.keepalive_interval = interval;
        self
    }

    pub fn trace_level(mut self, level: u8) -> Self {
        self.config.trace_level = level;
        self
    }

    pub async fn build(self) -> IceResult<Arc<Communicator>> {
        let comm = Communicator::new(self.config).await?;
        Ok(comm)
    }
}

impl Default for CommunicatorBuilder {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn test_communicator_creation() {
        let comm = Communicator::new(CommunicatorConfig::default())
            .await
            .unwrap();
        // Instance is already initialized in new()
        assert!(comm.is_initialized().await);

        // initialize() is now a no-op
        assert!(comm.is_initialized().await);

        comm.shutdown().await.unwrap();
        assert!(comm.is_initialized().await == false);
    }

    #[tokio::test]
    async fn test_communicator_builder() {
        let comm = CommunicatorBuilder::new()
            .timeout(Duration::from_secs(60))
            .max_connections(500)
            .keepalive(true, Duration::from_secs(30))
            .trace_level(4)
            .build()
            .await
            .unwrap();

        assert_eq!(comm.config().default_timeout, Duration::from_secs(60));
        assert_eq!(comm.config().max_connections, 500);
    }
}

/// Router proxy implementation
///
/// This is a simple Router implementation that wraps a Proxy.
/// In a real implementation (like Glacier2), this would communicate
/// with a remote router service.
struct RouterProxy {
    /// Router proxy
    proxy: ObjectPrx,
}

impl RouterProxy {
    fn new(proxy: ObjectPrx) -> Self {
        Self { proxy }
    }
}

#[async_trait::async_trait]
impl RouterPrx for RouterProxy {
    async fn get_client_proxy(&self) -> RouterResult<(Option<ObjectPrx>, bool)> {
        // For now, return the proxy itself
        Ok((Some(self.proxy.clone()), true))
    }

    async fn get_server_proxy(&self) -> RouterResult<Option<ObjectPrx>> {
        // Return the same proxy for now (simplified)
        Ok(Some(self.proxy.clone()))
    }

    async fn add_proxies(&self, proxies: Vec<ObjectPrx>) -> RouterResult<Vec<ObjectPrx>> {
        // In a real implementation, this would register proxies with the router
        // For now, just return them as successfully added
        Ok(proxies)
    }
}
