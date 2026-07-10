//! Locator service - object resolution and adapter registration
//!
//! Based on ZeroC Ice Locator service (IceGrid):
//! - Locator: resolves object identities to proxies
//! - LocatorRegistry: registers/unregisters adapters
//! - LocatorFinder: discovers locator via fixed identity
//!
//! The Locator service enables:
//! - Indirect proxy resolution (identity -> adapter endpoints)
//! - Dynamic adapter registration
//! - Load balancing across adapter replicas
//! - Failover and high availability

use std::sync::Arc;

use async_trait::async_trait;
use tokio::sync::RwLock;
use tracing::{info, warn};

use crate::identity::Identity;
use crate::proxy::ObjectPrx;
use crate::reference::Reference;
use crate::IceResult;

/// Locator errors
#[derive(Debug, thiserror::Error)]
pub enum LocatorError {
    #[error("Locator operation failed: {0}")]
    OperationFailed(String),
    
    #[error("Object not found: {0}")]
    ObjectNotFound(String),
    
    #[error("Adapter not found: {0}")]
    AdapterNotFound(String),
    
    #[error("Locator not configured")]
    NotConfigured,
    
    #[error("Registry error: {0}")]
    RegistryError(String),
}

pub type LocatorResult<T> = Result<T, LocatorError>;

// ============================================================================
// Locator Interface
// ============================================================================

/// Ice::Locator interface for object resolution
/// 
/// Based on ZeroC Ice::Locator:
/// - find_object_by_id: resolve identity to proxy
/// - find_adapter_by_id: resolve adapter ID to proxy
/// - get_registry: get LocatorRegistry proxy
#[async_trait]
pub trait Locator: Send + Sync + 'static {
    /// Find object by identity
    /// 
    /// Returns a proxy for the object, or None if not found.
    async fn find_object_by_id(&self, id: Identity) -> LocatorResult<Option<ObjectPrx>>;
    
    /// Find adapter by ID
    /// 
    /// Returns a proxy for the adapter, or None if not found.
    async fn find_adapter_by_id(&self, id: String) -> LocatorResult<Option<ObjectPrx>>;
    
    /// Get LocatorRegistry proxy
    async fn get_registry(&self) -> LocatorResult<Option<ObjectPrx>>;
}

/// Ice::LocatorFinder - discover Locator via fixed identity
/// 
/// Used to bootstrap locator discovery.
#[async_trait]
pub trait LocatorFinder: Send + Sync + 'static {
    /// Get associated Locator proxy
    async fn get_locator(&self) -> LocatorResult<ObjectPrx>;
}

// ============================================================================
// Locator Registry Interface
// ============================================================================

/// Ice::LocatorRegistry - register/unregister adapters
/// 
/// Based on ZeroC Ice::LocatorRegistry:
/// - register_adapter: register adapter with locator
/// - unregister_adapter: remove adapter from locator
/// - update_adapter: update adapter endpoints
#[async_trait]
pub trait LocatorRegistry: Send + Sync + 'static {
    /// Register an adapter with the locator
    /// 
    /// # Arguments
    /// * `adapter_id` - Unique adapter identifier
    /// * `replica_group_id` - Optional replica group for load balancing
    /// * `endpoints` - Published endpoints for this adapter
    async fn register_adapter(
        &self,
        adapter_id: String,
        replica_group_id: Option<String>,
        endpoints: Vec<String>,
    ) -> LocatorResult<()>;
    
    /// Unregister an adapter from the locator
    async fn unregister_adapter(&self, adapter_id: String) -> LocatorResult<()>;
    
    /// Update adapter endpoints
    async fn update_adapter(
        &self,
        adapter_id: String,
        endpoints: Vec<String>,
    ) -> LocatorResult<()>;
}

// ============================================================================
// Locator Manager - manages locator integration
// ============================================================================

/// LocatorManager - manages locator registration and resolution
/// 
/// Handles:
/// - Adapter registration with locator on activate
/// - Indirect proxy resolution through locator
/// - Locator discovery and configuration
pub struct LocatorManager {
    /// The locator instance
    locator: Arc<RwLock<Option<Arc<dyn Locator>>>>,
    
    /// Locator registry for adapter registration
    registry: Arc<RwLock<Option<Arc<dyn LocatorRegistry>>>>,
    
    /// Adapter ID for this manager (optional)
    adapter_id: Arc<RwLock<Option<String>>>,
    
    /// Whether to auto-register with locator
    auto_register: bool,
}

impl LocatorManager {
    /// Create a new LocatorManager
    pub fn new() -> Self {
        Self {
            locator: Arc::new(RwLock::new(None)),
            registry: Arc::new(RwLock::new(None)),
            adapter_id: Arc::new(RwLock::new(None)),
            auto_register: true,
        }
    }
    
    /// Set the locator for this manager
    pub async fn set_locator(&self, locator: Arc<dyn Locator>) {
        let mut loc = self.locator.write().await;
        *loc = Some(locator);
        info!("Locator set for LocatorManager");
    }
    
    /// Get the locator
    pub async fn get_locator(&self) -> Option<Arc<dyn Locator>> {
        self.locator.read().await.clone()
    }
    
    /// Set the locator registry
    pub async fn set_registry(&self, registry: Arc<dyn LocatorRegistry>) {
        let mut reg = self.registry.write().await;
        *reg = Some(registry);
        info!("Locator registry set");
    }
    
    /// Get the locator registry
    pub async fn get_registry(&self) -> Option<Arc<dyn LocatorRegistry>> {
        self.registry.read().await.clone()
    }
    
    /// Set the adapter ID
    pub async fn set_adapter_id(&self, adapter_id: impl Into<String>) {
        let mut id = self.adapter_id.write().await;
        *id = Some(adapter_id.into());
    }
    
    /// Get the adapter ID
    pub async fn get_adapter_id(&self) -> Option<String> {
        self.adapter_id.read().await.clone()
    }
    
    /// Set auto-register flag
    pub fn set_auto_register(&mut self, auto_register: bool) {
        self.auto_register = auto_register;
    }
    
    /// Check if should auto-register
    pub fn should_auto_register(&self) -> bool {
        self.auto_register
    }
    
    /// Register adapter with locator
    /// 
    /// Called when adapter is activated.
    pub async fn register_adapter(
        &self,
        adapter_name: &str,
        endpoints: &[String],
    ) -> LocatorResult<()> {
        let adapter_id = self.get_adapter_id().await;
        let adapter_id = adapter_id.unwrap_or_else(|| adapter_name.to_string());
        
        let registry = self.get_registry().await;
        if let Some(registry) = registry {
            info!(
                "Registering adapter '{}' with locator ({} endpoints)",
                adapter_id,
                endpoints.len()
            );
            registry.register_adapter(adapter_id, None, endpoints.to_vec()).await?;
            Ok(())
        } else {
            warn!("No locator registry configured, skipping adapter registration");
            Ok(())
        }
    }
    
    /// Unregister adapter from locator
    /// 
    /// Called when adapter is deactivated or destroyed.
    pub async fn unregister_adapter(&self, adapter_name: &str) -> LocatorResult<()> {
        let adapter_id = self.get_adapter_id().await;
        let adapter_id = adapter_id.unwrap_or_else(|| adapter_name.to_string());
        
        let registry = self.get_registry().await;
        if let Some(registry) = registry {
            info!("Unregistering adapter '{}' from locator", adapter_id);
            registry.unregister_adapter(adapter_id).await?;
            Ok(())
        } else {
            Ok(())
        }
    }
    
    /// Resolve object identity through locator
    /// 
    /// Returns a proxy for the object, or None if not found.
    pub async fn resolve_object(&self, identity: Identity) -> LocatorResult<Option<ObjectPrx>> {
        let locator = self.get_locator().await;
        if let Some(locator) = locator {
            locator.find_object_by_id(identity).await
        } else {
            warn!("No locator configured, cannot resolve object");
            Ok(None)
        }
    }
    
    /// Resolve adapter through locator
    pub async fn resolve_adapter(&self, adapter_id: String) -> LocatorResult<Option<ObjectPrx>> {
        let locator = self.get_locator().await;
        if let Some(locator) = locator {
            locator.find_adapter_by_id(adapter_id).await
        } else {
            warn!("No locator configured, cannot resolve adapter");
            Ok(None)
        }
    }
    
    /// Check if locator is configured
    pub async fn is_configured(&self) -> bool {
        self.locator.read().await.is_some()
    }
}

// ============================================================================
// Default Locator Implementation (Stub)
// ============================================================================

/// Default locator implementation (returns None for all queries)
/// 
/// This is a stub implementation. Real implementations should use
/// IceGrid or a custom locator service.
pub struct DefaultLocator;

#[async_trait]
impl Locator for DefaultLocator {
    async fn find_object_by_id(&self, _id: Identity) -> LocatorResult<Option<ObjectPrx>> {
        Ok(None)
    }
    
    async fn find_adapter_by_id(&self, _id: String) -> LocatorResult<Option<ObjectPrx>> {
        Ok(None)
    }
    
    async fn get_registry(&self) -> LocatorResult<Option<ObjectPrx>> {
        Ok(None)
    }
}

/// Default locator registry implementation (no-op)
pub struct DefaultLocatorRegistry;

#[async_trait]
impl LocatorRegistry for DefaultLocatorRegistry {
    async fn register_adapter(
        &self,
        adapter_id: String,
        _replica_group_id: Option<String>,
        _endpoints: Vec<String>,
    ) -> LocatorResult<()> {
        info!("DefaultLocatorRegistry: registered adapter '{}'", adapter_id);
        Ok(())
    }
    
    async fn unregister_adapter(&self, adapter_id: String) -> LocatorResult<()> {
        info!("DefaultLocatorRegistry: unregistered adapter '{}'", adapter_id);
        Ok(())
    }
    
    async fn update_adapter(
        &self,
        adapter_id: String,
        _endpoints: Vec<String>,
    ) -> LocatorResult<()> {
        info!("DefaultLocatorRegistry: updated adapter '{}'", adapter_id);
        Ok(())
    }
}

/// Default locator finder implementation
pub struct DefaultLocatorFinder;

#[async_trait]
impl LocatorFinder for DefaultLocatorFinder {
    async fn get_locator(&self) -> LocatorResult<ObjectPrx> {
        Err(LocatorError::NotConfigured)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    
    #[tokio::test]
    async fn test_locator_manager_default() {
        let manager = LocatorManager::new();
        
        // Should not be configured by default
        assert!(!manager.is_configured().await);
        
        // Resolution should return None
        let identity = Identity::new("TestService");
        let result = manager.resolve_object(identity).await;
        assert!(result.is_ok());
        assert!(result.unwrap().is_none());
    }
    
    #[tokio::test]
    async fn test_locator_manager_with_default_locator() {
        let manager = LocatorManager::new();
        let locator = Arc::new(DefaultLocator);
        
        manager.set_locator(locator).await;
        assert!(manager.is_configured().await);
        
        // Should still return None (stub implementation)
        let identity = Identity::new("TestService");
        let result = manager.resolve_object(identity).await;
        assert!(result.is_ok());
        assert!(result.unwrap().is_none());
    }
    
    #[tokio::test]
    async fn test_locator_registry_registration() {
        let manager = LocatorManager::new();
        let registry = Arc::new(DefaultLocatorRegistry);
        
        manager.set_registry(registry).await;
        
        // Should succeed with default registry
        let result = manager.register_adapter("TestAdapter", &["tcp -h 127.0.0.1 -p 10000".to_string()]).await;
        assert!(result.is_ok());
        
        let result = manager.unregister_adapter("TestAdapter").await;
        assert!(result.is_ok());
    }
}
