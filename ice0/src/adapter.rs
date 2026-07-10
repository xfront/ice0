//! Object Adapter - Manages servants and endpoints
//!
//! Inspired by ZeroC Ice's ObjectAdapter, which manages:
//! - Servant activation and deactivation
//! - Connection endpoints
//! - Request dispatch to servants

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;

use crate::endpoint::Endpoint;
use crate::endpoints::{create_endpoint_listener, EndpointListener, TcpTransport, Transport};
use crate::identity::Identity;
use crate::instance::{IceError, Instance};
use crate::mux::Multiplexer;
use crate::properties::ObjectAdapterConfig;
use crate::proxy::{BidirectionalCallbackProxy, ObjectPrx};
use crate::reference::RoutableReference;
use crate::router::RouterPrx;
use crate::tls_config::TlsConfig;
use crate::{Communicator, IceResult};
use async_trait::async_trait;
use dashmap::DashMap;
use tokio::net::TcpListener;
#[cfg(unix)]
use tokio::net::UnixListener;
use tokio::sync::RwLock;
use tokio_rustls::TlsAcceptor;
use tracing::{error, info, warn};

pub use crate::locator::LocatorManager;
pub use crate::servant_manager::ServantManager;

/// ObjectAdapter state machine constants
/// Based on ZeroC Ice ObjectAdapter states
const STATE_UNINITIALIZED: u8 = 0; // Just constructed
const STATE_HELD: u8 = 1; // Holding (not accepting new connections)
const STATE_ACTIVATING: u8 = 2; // In process of activation
const STATE_ACTIVE: u8 = 3; // Active and accepting connections
const STATE_DEACTIVATING: u8 = 4; // In process of deactivation
const STATE_DEACTIVATED: u8 = 5; // Deactivated
const STATE_DESTROYING: u8 = 6; // In process of destruction
const STATE_DESTROYED: u8 = 7; // Fully destroyed

/// Helper function to convert state to string
fn state_to_str(state: u8) -> &'static str {
    match state {
        STATE_UNINITIALIZED => "Uninitialized",
        STATE_HELD => "Held",
        STATE_ACTIVATING => "Activating",
        STATE_ACTIVE => "Active",
        STATE_DEACTIVATING => "Deactivating",
        STATE_DEACTIVATED => "Deactivated",
        STATE_DESTROYING => "Destroying",
        STATE_DESTROYED => "Destroyed",
        _ => "Unknown",
    }
}

/// Servant trait - implements the business logic for objects
///
/// Similar to Ice::Servant in ZeroC Ice
#[async_trait]
pub trait Servant: Send + Sync + 'static {
    /// Handle an incoming request
    async fn dispatch(
        &self,
        identity: &Identity,
        operation: &str,
        request: Vec<u8>,
        context: RequestContext,
    ) -> Result<Vec<u8>, DispatchError>;
}

/// Request context - carries metadata about the request
#[derive(Clone)]
pub struct RequestContext {
    /// Request ID
    pub request_id: u64,
    /// Operation timeout
    pub timeout_ms: Option<u64>,
    /// Custom context map (for propagating metadata)
    pub context: HashMap<String, String>,
    /// Client's multiplexer for bidirectional callbacks
    pub client_mux: Option<Arc<dyn crate::proxy::MultiplexerTrait>>,
}

impl RequestContext {
    pub fn new() -> Self {
        Self {
            request_id: 0,
            timeout_ms: None,
            context: HashMap::new(),
            client_mux: None,
        }
    }

    pub fn with_request_id(mut self, request_id: u64) -> Self {
        self.request_id = request_id;
        self
    }

    pub fn with_timeout(mut self, timeout_ms: u64) -> Self {
        self.timeout_ms = Some(timeout_ms);
        self
    }

    pub fn with_context(mut self, key: String, value: String) -> Self {
        self.context.insert(key, value);
        self
    }

    pub fn with_client_mux(mut self, mux: Arc<dyn crate::proxy::MultiplexerTrait>) -> Self {
        self.client_mux = Some(mux);
        self
    }

    pub fn get_context(&self, key: &str) -> Option<&String> {
        self.context.get(key)
    }

    /// Check if callback to client is available
    pub fn can_callback(&self) -> bool {
        self.client_mux.is_some()
    }

    /// Create a callback proxy for the client
    ///
    /// Returns None if client_mux is not available.
    pub fn callback_proxy(&self, identity: Identity) -> Option<BidirectionalCallbackProxy> {
        self.client_mux.as_ref().map(|mux| {
            // Need to downcast to concrete type for BidirectionalCallbackProxy
            // For now, we'll use the trait object directly
            BidirectionalCallbackProxy::new_from_trait(mux.clone(), identity)
        })
    }

    /// Get the connection for this request
    ///
    /// Returns the multiplexer as a connection handle, or None if not available.
    /// This is used for bidirectional RPC - the server can create fixed proxies
    /// bound to the client's connection.
    pub fn get_connection(&self) -> Option<Arc<dyn crate::proxy::MultiplexerTrait>> {
        self.client_mux.clone()
    }
}

impl Default for RequestContext {
    fn default() -> Self {
        Self::new()
    }
}

/// Dispatch error
#[derive(Debug, thiserror::Error, Clone)]
pub enum DispatchError {
    #[error("Object not found: {0}")]
    ObjectNotFound(String),

    #[error("Operation not found: {0}")]
    OperationNotFound(String),

    #[error("Serialization error: {0}")]
    Serialization(String),

    #[error("Application error: {0}")]
    Application(String),

    #[error("Timeout")]
    Timeout,

    #[error("Unknown error: {0}")]
    Unknown(String),
}

/// Object Adapter - manages servants and endpoints
///
/// Similar to Ice::ObjectAdapter in ZeroC Ice
pub struct ObjectAdapter {
    /// Adapter name
    name: String,

    /// Servant manager - manages ASM, default servants, and locators
    servant_manager: Arc<ServantManager>,

    /// Instance reference
    instance: Arc<Instance>,

    /// Endpoints this adapter listens on
    endpoints: Vec<Box<dyn Endpoint>>,

    /// Active transports (accepted connections)
    transports: Arc<DashMap<String, Arc<Multiplexer<TcpTransport>>>>,

    /// Adapter state (state machine)
    state: Arc<RwLock<u8>>,

    /// TLS configuration for SSL acceptor/connector
    tls_config: Option<TlsConfig>,

    /// Unified endpoint listeners (new architecture)
    endpoint_listeners: Arc<RwLock<Vec<Arc<dyn EndpointListener>>>>,

    /// Servant locators for dynamic servant lookup
    servant_locators: Arc<RwLock<Vec<(String, Arc<dyn ServantLocator>)>>>,

    /// Default servant locator (used when no category-specific locator matches)
    default_servant_locator: Arc<RwLock<Option<Arc<dyn ServantLocator>>>>,

    /// Router for this adapter (optional, for routed adapters)
    router: Arc<RwLock<Option<Arc<dyn RouterPrx>>>>,

    /// Locator manager for adapter registration and object resolution
    locator_manager: Arc<LocatorManager>,
}

impl ObjectAdapter {
    /// Create a new object adapter with router
    pub async fn new(
        instance: Arc<Instance>,
        name: impl Into<String>,
        tls_config: Option<TlsConfig>,
        router: Option<Box<dyn RouterPrx>>,
    ) -> IceResult<Self> {
        let name = name.into();
        // Parse configuration from properties
        let config = ObjectAdapterConfig::from_properties(&instance.config.properties, &name).await;

        // Allow empty endpoints for callback-only adapters (bidirectional RPC)
        // These adapters don't listen, they only dispatch callbacks over existing connections
        if !config.is_valid() {
            info!("Adapter '{}' has no endpoints (callback-only adapter)", name);
        }

        // Parse endpoints
        let mut endpoints = Vec::new();
        for endpoint_str in &config.endpoints {
            info!("Parsing endpoint string: {}", endpoint_str);
            let endpoint = instance
                .endpoint_manager()
                .create_endpoint(endpoint_str.as_str())
                .await
                .map_err(|e| crate::error::Error::Serialization(e.to_string()))?;
            endpoints.push(endpoint);
        }

        // Configure router if specified
        let router_proxy = if let Some(router_str) = &config.router {
            info!("Configuring router from properties: {}", router_str);
            // Parse router proxy string
            match instance.string_to_proxy(router_str).await {
                Ok(proxy) => Some(proxy),
                Err(e) => {
                    warn!("Failed to parse router proxy string '{}': {}", router_str, e);
                    None
                }
            }
        } else {
            None
        };

        // Configure locator if specified
        let locator_proxy = if let Some(locator_str) = &config.locator {
            info!("Configuring locator from properties: {}", locator_str);
            // Parse locator proxy string
            match instance.string_to_proxy(locator_str).await {
                Ok(proxy) => Some(proxy),
                Err(e) => {
                    warn!("Failed to parse locator proxy string '{}': {}", locator_str, e);
                    None
                }
            }
        } else {
            None
        };

        let adapter = Self {
            name: name.clone(),
            servant_manager: Arc::new(ServantManager::new(name)),
            instance,
            endpoints,
            transports: Arc::new(DashMap::new()),
            state: Arc::new(RwLock::new(STATE_UNINITIALIZED)),
            tls_config,
            endpoint_listeners: Arc::new(RwLock::new(Vec::new())),
            servant_locators: Arc::new(RwLock::new(Vec::new())),
            default_servant_locator: Arc::new(RwLock::new(None)),
            router: Arc::new(RwLock::new(None)),
            locator_manager: Arc::new(LocatorManager::new()),
        };
        
        // Set adapter ID if specified
        if let Some(adapter_id) = &config.adapter_id {
            adapter.set_adapter_id(adapter_id).await;
        }
        
        // Set router if parsed successfully
        // Note: Full RouterPrx implementation from ObjectPrx requires additional proxy wrapping
        // For now, we log that the router was configured
        if let Some(_router_proxy) = router_proxy {
            info!("Router proxy parsed for adapter '{}', full RouterPrx wrapping TODO", adapter.name);
            // TODO: Create RouterPrx wrapper from ObjectPrx and call adapter.set_router()
        }
        
        // Set locator if parsed successfully
        if let Some(_locator_proxy) = locator_proxy {
            info!("Locator proxy parsed for adapter '{}', full Locator wrapping TODO", adapter.name);
            // TODO: Create Locator implementation from ObjectPrx and call adapter.set_locator()
        }

        Ok(adapter)
    }

    /// Get adapter name
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Get endpoints
    pub fn endpoints(&self) -> &[Box<dyn Endpoint>] {
        &self.endpoints
    }


    /// Activate the adapter (start accepting requests)
    /// Activate the object adapter
    ///
    /// Starts accepting incoming connections and dispatching requests.
    /// Based on ZeroC Ice ObjectAdapter::activate()
    pub async fn activate(self: &Arc<Self>) -> IceResult<()> {
        let mut state = self.state.write().await;

        match *state {
            STATE_ACTIVE => {
                // Already active, nothing to do
                info!("Object adapter '{}' is already active", self.name);
                return Ok(());
            }
            STATE_DEACTIVATED | STATE_DESTROYING | STATE_DESTROYED => {
                return Err(IceError::Connection(format!(
                    "Cannot activate adapter '{}' in state {}",
                    self.name,
                    state_to_str(*state)
                )));
            }
            _ => {}
        }

        // Set state to ACTIVATING to prevent concurrent activation
        *state = STATE_ACTIVATING;
        drop(state);

        info!(
            "Activating object adapter '{}' with {} endpoints",
            self.name,
            self.endpoints.len()
        );

        // Create endpoint listeners for all endpoints
        let tls_config_ref = self.tls_config.clone();
        for (i, endpoint) in self.endpoints.iter().enumerate() {
            info!(
                "Creating listener for endpoint {}: {:?}",
                i,
                endpoint.protocol()
            );
            match create_endpoint_listener(&**endpoint, tls_config_ref.as_ref()).await {
                Ok(listener) => {
                    info!("Created endpoint listener for: {:?}", listener.endpoint());
                    self.endpoint_listeners.write().await.push(listener);
                }
                Err(e) => {
                    error!(
                        "Failed to create endpoint listener for {:?}: {}",
                        endpoint, e
                    );
                    // Rollback state on error
                    let mut state = self.state.write().await;
                    *state = STATE_UNINITIALIZED;
                    return Err(IceError::Connection(format!(
                        "Failed to create endpoint listener: {}",
                        e
                    )));
                }
            }
        }

        // Start accept loops for all endpoint listeners
        let adapter = Arc::clone(&self);
        let endpoint_listeners = self.endpoint_listeners.read().await.clone();

        for listener in endpoint_listeners {
            let adapter_clone = Arc::clone(&adapter);
            let listener_clone = listener.clone();

            tokio::spawn(async move {
                let error = listener_clone.run_accept_loop(adapter_clone).await;
                error!("Endpoint listener exited with error: {}", error);
            });

            info!("Started accept loop for: {:?}", listener.endpoint());
        }

        // Register with locator if auto-register is enabled
        if self.locator_manager.should_auto_register() {
            let endpoints: Vec<String> = self.endpoints.iter().map(|e| e.to_string()).collect();

            if let Err(e) = self
                .locator_manager
                .register_adapter(&self.name, &endpoints)
                .await
            {
                warn!("Failed to register adapter with locator: {}", e);
                // Non-fatal, continue activation
            }
        }

        // Set state to ACTIVE
        let mut state = self.state.write().await;
        *state = STATE_ACTIVE;

        info!("Object adapter '{}' is now active", self.name);
        Ok(())
    }

    /// Deactivate the object adapter
    ///
    /// Stops accepting new connections. Outstanding dispatches are not affected.
    /// Based on ZeroC Ice ObjectAdapter::deactivate()
    pub async fn deactivate(&self) -> IceResult<()> {
        let mut state = self.state.write().await;

        match *state {
            STATE_DEACTIVATED | STATE_DESTROYING | STATE_DESTROYED => {
                // Already deactivated or being destroyed
                return Ok(());
            }
            STATE_UNINITIALIZED => {
                return Err(IceError::Connection(format!(
                    "Cannot deactivate uninitialized adapter '{}'",
                    self.name
                )));
            }
            _ => {}
        }

        *state = STATE_DEACTIVATING;
        drop(state);

        info!("Deactivating object adapter '{}'", self.name);

        // Gracefully close all endpoint listeners
        let listeners = self.endpoint_listeners.read().await;
        for listener in listeners.iter() {
            if let Err(e) = listener.close().await {
                warn!(
                    "Failed to close endpoint listener for {:?}: {}",
                    listener.endpoint(),
                    e
                );
            } else {
                info!("Closed endpoint listener for {:?}", listener.endpoint());
            }
        }
        drop(listeners);

        let mut state = self.state.write().await;
        *state = STATE_DEACTIVATED;

        // Unregister from locator
        if let Err(e) = self.locator_manager.unregister_adapter(&self.name).await {
            warn!("Failed to unregister adapter from locator: {}", e);
        }

        info!("Object adapter '{}' deactivated", self.name);
        Ok(())
    }

    /// Wait until the adapter is deactivated
    ///
    /// Based on ZeroC Ice ObjectAdapter::waitForDeactivate()
    pub async fn wait_for_deactivate(&self) {
        loop {
            let state = self.state.read().await;
            if *state >= STATE_DEACTIVATED {
                return;
            }
            drop(state);

            // Wait a bit before checking again
            tokio::time::sleep(tokio::time::Duration::from_millis(10)).await;
        }
    }

    /// Check if adapter is deactivated
    pub async fn is_deactivated(&self) -> bool {
        let state = self.state.read().await;
        *state >= STATE_DEACTIVATED
    }

    /// Get current state
    pub async fn get_state(&self) -> u8 {
        *self.state.read().await
    }

    /// Check if adapter is being destroyed or destroyed
    fn check_for_destruction(&self) -> IceResult<()> {
        // This is a synchronous check - in a full implementation,
        // we would need to check the state asynchronously
        // For now, we assume it's safe if we can access self
        Ok(())
    }

    /// Validate identity
    fn check_identity(&self, identity: &Identity) -> IceResult<()> {
        if identity.name.is_empty() {
            return Err(IceError::Connection("Identity name cannot be empty".into()));
        }
        Ok(())
    }

    /// Ice API alias: `adapter->hold()`
    ///
    /// Stop accepting new connections but keep existing ones.
    /// Provided for backward compatibility - don't use in new applications.
    pub async fn hold(&self) -> IceResult<()> {
        let mut state = self.state.write().await;

        match *state {
            STATE_DEACTIVATED | STATE_DESTROYING | STATE_DESTROYED => {
                return Err(IceError::Connection(format!(
                    "Cannot hold adapter '{}' in state {}",
                    self.name,
                    state_to_str(*state)
                )));
            }
            _ => {}
        }

        *state = STATE_HELD;
        info!("Object adapter '{}' held", self.name);
        Ok(())
    }

    /// Ice API alias: `adapter->getName()`
    pub fn get_name(&self) -> &str {
        &self.name
    }

    /// Set the router for this adapter
    ///
    /// This associates a router with the object adapter. When a router is configured,
    /// the adapter will use it to forward requests and receive callbacks through
    /// the router's bidirectional connection.
    ///
    /// # Ice Equivalent
    /// ```rust
    /// // Ice: adapter->setRouter(router)
    /// adapter.set_router(router).await;
    /// ```
    pub async fn set_router(&self, router: Arc<dyn RouterPrx>) {
        let mut router_lock = self.router.write().await;
        *router_lock = Some(router);
        info!("Router set for adapter '{}'", self.name);
    }

    /// Get the router for this adapter
    ///
    /// # Ice Equivalent
    /// ```rust
    /// // Ice: adapter->getRouter()
    /// let router = adapter.get_router().await;
    /// ```
    pub async fn get_router(&self) -> Option<Arc<dyn RouterPrx>> {
        self.router.read().await.clone()
    }

    /// Check if this adapter has a router configured
    pub async fn has_router(&self) -> bool {
        self.router.read().await.is_some()
    }

    // === Locator Integration ===

    /// Set the locator for this adapter
    ///
    /// Based on ZeroC Ice: adapter->setLocator(locator)
    ///
    /// # Arguments
    /// * `locator` - The locator instance for object resolution
    pub async fn set_locator(&self, locator: Arc<dyn crate::locator::Locator>) {
        self.locator_manager.set_locator(locator).await;
        info!("Locator set for adapter '{}'", self.name);
    }

    /// Get the locator for this adapter
    ///
    /// Based on ZeroC Ice: adapter->getLocator()
    pub async fn get_locator(&self) -> Option<Arc<dyn crate::locator::Locator>> {
        self.locator_manager.get_locator().await
    }

    /// Set the locator registry for this adapter
    ///
    /// Based on ZeroC Ice: adapter->setLocatorRegistry(registry)
    pub async fn set_locator_registry(&self, registry: Arc<dyn crate::locator::LocatorRegistry>) {
        self.locator_manager.set_registry(registry).await;
        info!("Locator registry set for adapter '{}'", self.name);
    }

    /// Get the locator registry
    pub async fn get_locator_registry(&self) -> Option<Arc<dyn crate::locator::LocatorRegistry>> {
        self.locator_manager.get_registry().await
    }

    /// Set the adapter ID for locator registration
    ///
    /// Based on ZeroC Ice: adapter->setAdapterId(id)
    pub async fn set_adapter_id(&self, adapter_id: impl Into<String>) {
        self.locator_manager.set_adapter_id(adapter_id).await;
        info!("Adapter ID set for '{}'", self.name);
    }

    /// Get the adapter ID
    pub async fn get_adapter_id(&self) -> Option<String> {
        self.locator_manager.get_adapter_id().await
    }

    /// Enable or disable auto-registration with locator
    ///
    /// Based on ZeroC Ice behavior (default: enabled)
    pub fn set_locator_auto_register(&self, auto_register: bool) {
        // Need to get mutable access, but LocatorManager is behind Arc
        // For now, we'll log a warning
        info!(
            "Auto-register setting change requested (not yet implemented): {}",
            auto_register
        );
    }

    /// Check if adapter is registered with locator
    pub async fn is_registered_with_locator(&self) -> bool {
        self.locator_manager.is_configured().await
    }

    /// Resolve an object identity through the locator
    ///
    /// Based on ZeroC Ice indirect proxy resolution
    pub async fn resolve_object(&self, identity: Identity) -> crate::IceResult<Option<ObjectPrx>> {
        match self.locator_manager.resolve_object(identity).await {
            Ok(proxy) => Ok(proxy),
            Err(e) => {
                warn!("Failed to resolve object through locator: {}", e);
                Ok(None)
            }
        }
    }

    /// Add a servant for a specific identity
    ///
    /// Based on ZeroC Ice: adapter->add(servant, identity)
    pub async fn add_servant(&self, identity: Identity, servant: Arc<dyn Servant>) {
        // Use ServantManager for proper ASM management
        if let Err(e) = self
            .servant_manager
            .add_servant_with_default_facet(servant.clone(), identity.clone())
            .await
        {
            warn!(
                "Failed to add servant via ServantManager: {}, falling back to legacy",
                e
            );
        }
        info!("Added servant for identity: {}", identity);
    }

    /// Ice API alias: `adapter->add(servant, identity)`
    /// Note: Ice uses (servant, identity) order, we use (identity, servant)
    pub async fn add(&self, identity: Identity, servant: Arc<dyn Servant>) {
        self.add_servant(identity, servant).await
    }

    /// Add a servant with a specific facet
    ///
    /// Based on ZeroC Ice: adapter->addFacet(servant, identity, facet)
    pub async fn add_facet(
        &self,
        identity: Identity,
        facet: impl Into<String>,
        servant: Arc<dyn Servant>,
    ) {
        let facet = facet.into();
        if let Err(e) = self
            .servant_manager
            .add_servant(servant.clone(), identity.clone(), &facet)
            .await
        {
            warn!("Failed to add facet via ServantManager: {}", e);
        }
        info!(
            "Added servant for identity '{}' with facet '{}'",
            identity, facet
        );
    }

    /// Ice API alias: `adapter->addDefaultServant(servant, category)`
    pub async fn add_default_servant(&self, servant: Arc<dyn Servant>, category: Option<&str>) {
        let cat = category.unwrap_or("");
        if let Err(e) = self
            .servant_manager
            .add_default_servant(servant.clone(), cat)
            .await
        {
            warn!("Failed to add default servant via ServantManager: {}", e);
        }
        info!("Added default servant for category: {}", cat);
    }

    /// Remove a servant
    pub async fn remove_servant(&self, identity: &Identity) -> Option<Arc<dyn Servant>> {
        // Try ServantManager first
        match self
            .servant_manager
            .remove_servant_with_default_facet(identity)
            .await
        {
            Ok(servant) => {
                info!("Removed servant for identity: {}", identity);
                Some(servant)
            }
            Err(_) => {
                info!("Remove servant Error for identity: {}", identity);
                None
            }
        }
    }
    
    /// Check if a servant exists
    pub fn has_servant(&self, identity: &Identity) -> bool {
        self.servant_manager.has_servant(identity, "")
    }

    /// Add a servant locator for a specific category
    ///
    /// Servant locators are used to dynamically locate servants on demand,
    /// similar to Ice::ServantLocator in ZeroC Ice.
    ///
    /// # Arguments
    /// * `category` - The category to match (empty string for default locator)
    /// * `locator` - The servant locator implementation
    pub async fn add_servant_locator(
        &self,
        category: impl Into<String>,
        locator: Arc<dyn ServantLocator>,
    ) {
        let cat = category.into();
        // Use ServantManager
        if let Err(e) = self
            .servant_manager
            .add_servant_locator(locator.clone(), &cat)
            .await
        {
            warn!(
                "Failed to add locator via ServantManager: {}, falling back to legacy",
                e
            );
            // Fallback to legacy
            if cat.is_empty() {
                let mut default_loc = self.default_servant_locator.write().await;
                *default_loc = Some(locator);
            } else {
                let mut locators = self.servant_locators.write().await;
                locators.push((cat.clone(), locator));
            }
        }
        info!(
            "Added servant locator for category '{}' on adapter '{}'",
            cat, self.name
        );
    }

    /// Remove a servant locator by category
    pub async fn remove_servant_locator(&self, category: &str) -> Option<Arc<dyn ServantLocator>> {
        if category.is_empty() {
            let mut default_loc = self.default_servant_locator.write().await;
            default_loc.take()
        } else {
            let mut locators = self.servant_locators.write().await;
            locators
                .iter()
                .position(|(cat, _)| cat == category)
                .map(|idx| locators.remove(idx).1)
        }
    }

    /// Get the number of registered servant locators
    pub async fn locator_count(&self) -> usize {
        let locators = self.servant_locators.read().await;
        let default = self.default_servant_locator.read().await;
        locators.len() + if default.is_some() { 1 } else { 0 }
    }

    /// Find servant for identity
    pub fn find_servant(&self, identity: &Identity) -> Option<Arc<dyn Servant>> {
        // Try ServantManager first (follows ZeroC Ice lookup order)
        self.servant_manager
            .find_servant_with_default_facet(identity)
    }

    /// Create a proxy for an object
    ///
    /// Creates a direct proxy with the adapter's published endpoints.
    /// Based on ZeroC Ice ObjectAdapter::createProxy()
    pub fn create_proxy(
        &self,
        identity: Identity,
    ) -> IceResult<Arc<dyn crate::reference::Reference>> {
        self.check_for_destruction()?;
        self.check_identity(&identity)?;

        Ok(Arc::new(RoutableReference::new(
            identity,
            self.endpoints.clone(),
        )))
    }

    /// Create a direct proxy
    ///
    /// Creates a proxy with the adapter's published endpoints.
    /// Based on ZeroC Ice ObjectAdapter::createDirectProxy()
    pub fn create_direct_proxy(
        &self,
        identity: Identity,
    ) -> IceResult<Arc<dyn crate::reference::Reference>> {
        self.check_for_destruction()?;
        self.check_identity(&identity)?;

        Ok(Arc::new(RoutableReference::new(
            identity,
            self.endpoints.clone(),
        )))
    }

    /// Create an indirect proxy
    ///
    /// Creates a proxy that refers to this adapter by name or ID.
    /// Based on ZeroC Ice ObjectAdapter::createIndirectProxy()
    pub fn create_indirect_proxy(
        &self,
        identity: Identity,
    ) -> IceResult<Arc<dyn crate::reference::Reference>> {
        self.check_for_destruction()?;
        self.check_identity(&identity)?;

        // For now, create a reference with empty endpoints
        // In a full implementation, this would use adapter ID
        Ok(Arc::new(RoutableReference::new(identity, vec![])))
    }

    /// Add a transport (accepted connection)
    pub async fn add_transport(&self, key: String, transport: Arc<Multiplexer<TcpTransport>>) {
        self.transports.insert(key, transport);
    }

    /// Remove a transport
    pub async fn remove_transport(&self, key: &str) -> Option<Arc<Multiplexer<TcpTransport>>> {
        self.transports.remove(key).map(|(_, transport)| transport)
    }

    /// Get transport count
    pub fn transport_count(&self) -> usize {
        self.transports.len()
    }

    /// Dispatch a request to the appropriate servant
    pub async fn dispatch(
        &self,
        identity: Identity,
        operation: String,
        request: Vec<u8>,
        context: RequestContext,
    ) -> Result<Vec<u8>, DispatchError> {
        // Check if adapter is active
        let state = self.state.read().await;
        if *state != STATE_ACTIVE {
            return Err(DispatchError::Unknown(format!(
                "Adapter is not active (state: {})",
                state_to_str(*state)
            )));
        }
        drop(state);

        // Try to find servant using ServantManager (follows ZeroC Ice lookup order)
        let servant = match self
            .servant_manager
            .locate_servant(&identity, "", &operation)
            .await
        {
            Ok(s) => s,
            Err(_) => {
                // Fallback to legacy locate_servant
                self.locate_servant(&identity, &operation).await?
            }
        };

        // Dispatch to servant
        servant
            .dispatch(&identity, &operation, request, context)
            .await
    }

    /// Locate a servant using registered servants and servant locators
    ///
    /// This follows the Ice servant lookup strategy:
    /// 1. Check registered servants (exact match)
    /// 2. Try servant locators by category
    /// 3. Try default servant locator
    /// 4. Fall back to default servant
    async fn locate_servant(
        &self,
        identity: &Identity,
        operation: &str,
    ) -> Result<Arc<dyn Servant>, DispatchError> {
        // Step 2: Try servant locators by category
        let locators = self.servant_locators.read().await;
        for (category, locator) in locators.iter() {
            // Check if identity's category matches
            if identity.category == *category {
                let mut cookie: Option<String> = None;
                match locator.locate(identity, operation, &mut cookie).await {
                    Ok(servant) => {
                        info!("Servant located via category '{}': {}", category, identity);
                        return Ok(servant);
                    }
                    Err(e) => {
                        warn!("Servant locator for category '{}' failed: {}", category, e);
                        // Continue to next locator
                    }
                }
            }
        }
        drop(locators);

        // Step 3: Try default servant locator
        if let Some(locator) = self.default_servant_locator.read().await.clone() {
            let mut cookie: Option<String> = None;
            match locator.locate(identity, operation, &mut cookie).await {
                Ok(servant) => {
                    info!("Servant located via default locator: {}", identity);
                    return Ok(servant);
                }
                Err(e) => {
                    warn!("Default servant locator failed: {}", e);
                }
            }
        }

        // All strategies failed
        Err(DispatchError::ObjectNotFound(identity.to_string()))
    }

    /// Start listening on all endpoints
    #[deprecated(since = "0.2.0", note = "Use activate() instead")]
    pub async fn listen(&self) -> Result<(), std::io::Error> {
        info!(
            "ObjectAdapter '{}' configured with {} endpoints",
            self.name,
            self.endpoints.len()
        );
        info!("Note: listen() is deprecated, use activate() instead");
        Ok(())
    }

    pub(crate) async fn handle_transport<T: crate::endpoints::Transport + 'static>(
        self: &Arc<Self>,
        transport: T,
    ) {
        // Box the transport for multiplexer
        let boxed_transport: Box<dyn Transport> = Box::new(transport);

        // Create multiplexer for this transport
        let mut mux = Multiplexer::from_boxed(boxed_transport);
        
        // Set the adapter reference in the multiplexer
        mux.set_adapter(Arc::clone(self)).await;
        
        let mux = Arc::new(mux);
        info!("Starting multiplexer for transport");

        // Start multiplexer run loop
        let mux_clone = mux.clone();
        tokio::spawn(async move {
            if let Err(e) = mux_clone.run_receive_loop().await {
                error!("Multiplexer error: {}", e);
            }
        });

        info!("Transport connection started, multiplexer running");
    }
}

/// Servant locator - dynamically locates servants on demand
///
/// Similar to Ice::ServantLocator in ZeroC Ice
#[async_trait]
pub trait ServantLocator: Send + Sync + 'static {
    /// Called before dispatch to locate servant
    async fn locate(
        &self,
        identity: &Identity,
        operation: &str,
        cookie: &mut Option<String>,
    ) -> Result<Arc<dyn Servant>, DispatchError>;

    /// Called after dispatch completes
    async fn finished(&self, identity: &Identity, operation: &str, cookie: Option<String>);
}

/// Object adapter with servant locator support
/// Object adapter factory - creates object adapters
///
/// Based on ZeroC Ice ObjectAdapterFactory:
/// - Manages object adapter lifecycle
/// - Tracks adapter names to prevent duplicates
/// - Coordinates shutdown and destruction
pub struct ObjectAdapterFactory {
    instance: Arc<Instance>,
    communicator: Arc<Communicator>,
    /// Object adapters (runtime dynamic, needs concurrent access)
    adapters: Arc<RwLock<Vec<Arc<ObjectAdapter>>>>,
    /// Track adapter names to prevent duplicates
    adapter_names: Arc<RwLock<std::collections::HashSet<String>>>,
    /// Whether the factory has been shut down
    shutdown: Arc<RwLock<bool>>,
}

impl ObjectAdapterFactory {
    pub fn new(instance: Arc<Instance>, communicator: Arc<Communicator>) -> Self {
        Self {
            instance,
            communicator,
            adapters: Arc::new(RwLock::new(vec![])),
            adapter_names: Arc::new(RwLock::new(std::collections::HashSet::new())),
            shutdown: Arc::new(RwLock::new(false)),
        }
    }

    /// Create an object adapter with TLS
    pub async fn create_object_adapter(
        &self,
        name: impl Into<String>,
        tls_config: Option<TlsConfig>,
        router: Option<Box<dyn RouterPrx>>,
    ) -> IceResult<Arc<ObjectAdapter>> {
        let name = name.into();

        // Check if factory is shut down
        {
            let is_shutdown = self.shutdown.read().await;
            if *is_shutdown {
                return Err(IceError::Connection(
                    "ObjectAdapterFactory is shut down".into(),
                ));
            }
        }

        // Check for duplicate adapter names (empty names are allowed - will use UUID)
        if !name.is_empty() {
            let mut names = self.adapter_names.write().await;
            if names.contains(&name) {
                return Err(IceError::Connection(format!(
                    "Object adapter '{}' is already registered",
                    name
                )));
            }
            names.insert(name.clone());
        }

        // Create adapter with TLS
        let adapter = Arc::new(ObjectAdapter::new(
            Arc::clone(&self.instance),
            &name,
            tls_config,
            router,
        ).await?);

        // Store adapter in instance
        {
            let mut adapters = self.adapters.write().await;
            adapters.push(adapter.clone());
        }

        info!(
            "Created object adapter '{}' with TLS and {} endpoints",
            name,
            adapter.endpoints().len()
        );
        Ok(adapter)
    }

    /// Get all adapters
    pub async fn get_adapters(&self) -> Vec<Arc<ObjectAdapter>> {
        self.adapters.read().await.to_vec()
    }


    pub async fn shutdown(&self) -> IceResult<()> {
        info!("Shutting down ObjectAdapterFactory");
        
        // Set shutdown flag
        {
            let mut is_shutdown = self.shutdown.write().await;
            *is_shutdown = true;
        }
        
        // Deactivate all adapters
        let adapters = self.adapters.read().await;
        for adapter in adapters.iter() {
            info!("Deactivating adapter '{}' during factory shutdown", adapter.name());
            if let Err(e) = adapter.deactivate().await {
                warn!("Failed to deactivate adapter '{}': {}", adapter.name(), e);
            }
        }
        drop(adapters);
        
        info!("ObjectAdapterFactory shutdown complete");
        Ok(())
    }
}
