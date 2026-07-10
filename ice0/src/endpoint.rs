//! Endpoint Trait - Protocol-agnostic endpoint abstraction
//!
//! Following the ZeroC Ice pattern, Endpoint is a trait that each protocol implements.
//! This allows each protocol to handle its own connect/accept logic.

use std::collections::HashMap;
use std::fmt;
use std::sync::Arc;
use async_trait::async_trait;
use tokio::sync::RwLock;
use tracing::info;
use crate::endpoints::Transport;
use crate::endpoints::{Acceptor, Connector};
use crate::tls_config::TlsConfig;

/// Endpoint trait - unified interface for all protocol endpoints
/// 
/// Each protocol (TCP, SSL, WebSocket, HTTP/3, etc.) implements this trait
/// to provide its own connection and acceptance logic.
#[async_trait]
pub trait Endpoint: Send + Sync + fmt::Debug + fmt::Display {
    
    /// Get the protocol name (e.g., "tcp", "ssl", "ws")
    fn protocol(&self) -> &str;
    
    /// Convert endpoint to string representation (e.g., "tcp -h 127.0.0.1 -p 9529")
    fn to_string(&self) -> String;
    
    /// Client-side: Connect to this endpoint
    /// 
    /// Returns a Transport for the established connection.
    async fn connect(&self, tls_config: Option<&TlsConfig>) 
        -> Result<Box<dyn Transport>, std::io::Error>;
    
    /// Server-side: Create an Acceptor for this endpoint
    /// 
    /// The Acceptor can then accept incoming connections.
    async fn create_acceptor(&self, tls_config: Option<&TlsConfig>) 
        -> Result<Box<dyn Acceptor>, std::io::Error>;
    
    /// Client-side: Create a Connector for this endpoint
    /// 
    /// The Connector can then establish connections.
    async fn create_connector(&self) -> Result<Box<dyn Connector>, std::io::Error>;
    
    /// Clone this endpoint into a boxed trait object
    fn clone_box(&self) -> Box<dyn Endpoint>;
    
    /// Serialize endpoint to bytes (for opaque endpoint transmission)
    fn serialize(&self) -> Result<Vec<u8>, std::io::Error>;
}

impl Clone for Box<dyn Endpoint> {
    fn clone(&self) -> Self {
        self.clone_box()
    }
}

/// Endpoint Factory trait - creates and manages endpoints for a specific protocol
///
/// This follows the ZeroC Ice EndpointFactory pattern. Each protocol (TCP, SSL, WebSocket, etc.)
/// implements this trait to handle its own endpoint creation and lifecycle.
#[async_trait]
pub trait EndpointFactory: Send + Sync {

    /// Get the protocol name (e.g., "tcp", "ssl", "ws", "wss")
    fn protocol(&self) -> &str;

    /// Initialize the factory (called during Communicator/Instance initialization)
    async fn initialize(&mut self) {}

    /// Create an endpoint from parsed arguments
    ///
    /// Args are the parts after the protocol name, e.g., for "tcp -h 127.0.0.1 -p 9529",
    /// args would be ["-h", "127.0.0.1", "-p", "9529"]
    fn create(&self, args: &[String]) -> Result<Box<dyn Endpoint>, String>;

    /// Create an SSL/TLS endpoint (optional, for protocols that support TLS)
    /// Default implementation returns Err("SSL not supported")
    fn create_ssl(&self, _args: &[String]) -> Result<Box<dyn Endpoint>, String> {
        Err("SSL not supported for this protocol".to_string())
    }

    /// Read/deserialize an endpoint from bytes (for opaque endpoints)
    fn read(&self, data: &[u8]) -> Result<Box<dyn Endpoint>, String>;

    /// Clone the factory (for creating per-instance copies)
    fn clone_box(&self) -> Box<dyn EndpointFactory>;
}

/// Endpoint Factory Manager - registers and manages all endpoint factories
///
/// This follows the ZeroC Ice EndpointFactoryManager pattern. It maintains a registry
/// of factories and provides methods to create endpoints by protocol name.
pub struct EndpointFactoryManager {
    /// Registered factories, keyed by protocol name
    factories: Arc<RwLock<HashMap<String, Box<dyn EndpointFactory>>>>,

    /// Default protocol (used when "default" is specified)
    default_protocol: Arc<RwLock<String>>,
}

impl EndpointFactoryManager {
    /// Create a new factory manager
    pub fn new() -> Self {
        Self {
            factories: Arc::new(RwLock::new(HashMap::new())),
            default_protocol: Arc::new(RwLock::new("tcp".to_string())),
        }
    }

    /// Create a new factory manager with default protocol
    pub fn with_default_protocol(default_protocol: &str) -> Self {
        Self {
            factories: Arc::new(RwLock::new(HashMap::new())),
            default_protocol: Arc::new(RwLock::new(default_protocol.to_string())),
        }
    }

    /// Register an endpoint factory
    pub async fn register(&self, factory: Box<dyn EndpointFactory>) -> Result<(), String> {
        let protocol = factory.protocol().to_string();
        self.register_with_protocol(protocol, factory).await
    }

    /// Register an endpoint factory
    pub async fn register_with_protocol(&self, protocol: String, factory: Box<dyn EndpointFactory>) -> Result<(), String> {
        let mut factories = self.factories.write().await;

        if factories.contains_key(&protocol) {
            return Err(format!("Factory for protocol '{}' already registered", protocol));
        }

        info!("Registered endpoint factory for protocol: {}", protocol);

        factories.insert(protocol.clone(), factory.clone_box());

        Ok(())
    }

    /// Get a factory by protocol name
    pub async fn get_by_protocol(&self, protocol: &str) -> Option<Box<dyn EndpointFactory>> {
        let factories = self.factories.read().await;
        factories.get(protocol).map(|f| f.clone_box())
    }


    /// Create an endpoint from a string (e.g., "tcp -h 127.0.0.1 -p 9529")
    pub async fn create_endpoint(&self, endpoint_str: &str) -> Result<Box<dyn Endpoint>, String> {
        let parts: Vec<&str> = endpoint_str.split_whitespace().collect();
        if parts.is_empty() {
            return Err("Empty endpoint string".to_string());
        }

        let mut protocol = parts[0].to_string();

        // Handle "default" protocol
        if protocol == "default" {
            let default = self.default_protocol.read().await;
            protocol = default.clone();
        }

        // Find the factory
        let factory = self.get_by_protocol(&protocol).await
            .ok_or_else(|| format!("No factory registered for protocol: {}", protocol))?;

        // Parse arguments (everything after the protocol name)
        let args: Vec<String> = parts[1..].iter().map(|s| s.to_string()).collect();

        // Create the endpoint
        factory.create(&args)
    }

    /// Initialize all registered factories
    pub async fn initialize_all(&self) {
        let factories = self.factories.read().await;
        for (protocol, _factory) in factories.iter() {
            info!("Initializing endpoint factory for: {}", protocol);
            // Note: We can't call async initialize here because we have immutable refs
            // Factories should be initialized before being registered, or we need interior mutability
        }
    }

    /// Get all registered protocol names
    pub async fn registered_protocols(&self) -> Vec<String> {
        let factories = self.factories.read().await;
        factories.keys().cloned().collect()
    }

    /// Check if a protocol is registered
    pub async fn is_registered(&self, protocol: &str) -> bool {
        let factories = self.factories.read().await;
        factories.contains_key(protocol)
    }
}

impl Clone for EndpointFactoryManager {
    fn clone(&self) -> Self {
        // Note: This creates a new manager with cloned factories
        // In practice, you'd want to use Arc for sharing
        Self {
            factories: self.factories.clone(),
            default_protocol: self.default_protocol.clone(),
        }
    }
}
