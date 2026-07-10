//! Router interface for Ice routing support
//!
//! This module defines the Ice::Router interface that routers must implement.
//! Routers like Glacier2 and IceBridge use this interface to forward requests
//! between clients and servers.

use std::sync::Arc;

use async_trait::async_trait;

use crate::proxy::ObjectPrx;
use crate::identity::Identity;

/// Result type for router operations
pub type RouterResult<T> = Result<T, RouterError>;

/// Router errors
#[derive(Debug, thiserror::Error)]
pub enum RouterError {
    #[error("Router operation failed: {0}")]
    OperationFailed(String),
    
    #[error("Object not exist: {0}")]
    ObjectNotExist(String),
    
    #[error("Router not configured")]
    NotConfigured,
    
    #[error("Connection error: {0}")]
    ConnectionError(String),
}

/// Ice::Router interface
/// 
/// This trait represents the Ice::Router interface that all router implementations
/// must implement (Glacier2, IceBridge, etc.).
#[async_trait]
pub trait RouterPrx: Send + Sync {
    /// Get the client proxy for this router
    async fn get_client_proxy(&self) -> RouterResult<(Option<ObjectPrx>, bool)>;
    
    /// Get the server proxy for this router
    async fn get_server_proxy(&self) -> RouterResult<Option<ObjectPrx>>;
    
    /// Add proxies to the router's routing table
    async fn add_proxies(&self, proxies: Vec<ObjectPrx>) -> RouterResult<Vec<ObjectPrx>>;
}

/// Router finder interface
#[async_trait]
pub trait RouterFinder: Send + Sync {
    /// Get the router
    async fn get_router(&self) -> RouterResult<Option<Arc<dyn RouterPrx>>>;
}

/// Router information for debugging and monitoring
pub struct RouterInfo {
    /// Router identity
    pub identity: Identity,
    /// Router proxy
    pub proxy: ObjectPrx,
    /// Whether router has routing table
    pub has_routing_table: bool,
}
