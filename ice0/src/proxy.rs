//!  Proxy API - AMI (hronous Method Invocation)
//!
//! Inspired by ZeroC Ice's async proxy API.
//! All operations are fully asynchronous with future-based API.

use std::sync::Arc;
use std::time::Duration;

use futures::Future;
use tokio::sync::oneshot;
use tracing::{debug, info};

use crate::identity::Identity;
use crate::endpoint::Endpoint;
use crate::message::{Message, StreamId};
use crate::mux::Multiplexer;
use crate::endpoints::{TcpTransport, Transport};
use crate::reference::{Reference, ReferenceFactory, RoutableReference, FixedReference};

// Error types - define locally for core crate
use thiserror::Error;

#[derive(Error, Debug)]
pub enum ProxyError {
    #[error("Connection error: {0}")]
    Connection(String),
    
    #[error("Serialization error: {0}")]
    Serialization(#[from] bincode::Error),
    
    #[error("Remote error: {0}")]
    Remote(String),
    
    #[error("Timeout")]
    Timeout,
    
    #[error("IO error: {0}")]
    Io(#[from] std::io::Error),
}

pub type ProxyResult<T> = std::result::Result<T, ProxyError>;

/// Invocation mode - similar to Ice's oneway/twoway
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InvocationMode {
    /// One-way invocation (fire-and-forget, no response expected)
    Oneway,
    /// Two-way invocation (request-response)
    Twoway,
    /// Datagram (UDP, best-effort delivery)
    Datagram,
}

/// Type-erased multiplexer trait for supporting different transport types
#[async_trait::async_trait]
pub trait MultiplexerTrait: Send + Sync {
    /// Allocate a new message ID
    fn allocate_message_id(&self) -> u64;
    
    /// Send a message
    async fn send_message(&self, message: Message) -> Result<(), std::io::Error>;
    
    /// Receive a message
    async fn receive(&self) -> Result<Option<Message>, std::io::Error>;
    
    /// Register a response handler
    fn register_response_handler(&self, message_id: u64, tx: oneshot::Sender<Result<Vec<u8>, std::io::Error>>);
    
    /// Send a message and wait for response
    async fn send_request(&self, message: Message, timeout: Duration) -> Result<Vec<u8>, ProxyError>;
    
    /// Send a message without waiting for response  
    async fn send_oneway(&self, message: Message) -> Result<(), ProxyError>;
    
    /// Close the connection
    async fn close(&self) -> Result<(), std::io::Error>;
    
    // === Bidirectional RPC Support ===
    
    /// Set the ObjectAdapter for bidirectional RPC
    /// 
    /// This allows the multiplexer to dispatch incoming requests
    /// to the adapter's servants.
    fn set_adapter(&self, adapter: Arc<crate::adapter::ObjectAdapter>);
    
    /// Register a servant on this connection
    async fn add_servant(&self, identity: crate::identity::Identity, servant: Arc<dyn crate::adapter::Servant>);
    
    /// Remove a servant from this connection
    async fn remove_servant(&self, identity: &crate::identity::Identity);
    
    /// Check if a servant is registered
    async fn has_servant(&self, identity: &crate::identity::Identity) -> bool;
    
    /// Route a received response message to the waiting handler
    fn route_response(&self, message: Message);
}

/// Wrapper for Multiplexer<T> to implement type-erased trait
pub struct MultiplexerWrapper<T: Transport + 'static>(pub Arc<Multiplexer<T>>);

#[async_trait::async_trait]
impl<T: Transport + 'static> MultiplexerTrait for MultiplexerWrapper<T> {
    fn allocate_message_id(&self) -> u64 {
        self.0.next_message_id()
    }
    
    async fn send_message(&self, message: Message) -> Result<(), std::io::Error> {
        self.0.send_message(message).await
    }
    
    async fn receive(&self) -> Result<Option<Message>, std::io::Error> {
        self.0.receive().await
    }
    
    fn register_response_handler(&self, message_id: u64, tx: oneshot::Sender<Result<Vec<u8>, std::io::Error>>) {
        self.0.register_response_handler(message_id, tx);
    }
    
    async fn send_request(&self, message: Message, timeout: Duration) -> Result<Vec<u8>, ProxyError> {
        let mux = &self.0;
        let message_id = mux.next_message_id();
        
        let (tx, rx) = oneshot::channel();
        mux.register_response_handler(message_id, tx);
        
        // Create a new message with the correct message_id
        let request = Message {
            header: crate::message::MessageHeader {
                message_type: message.header.message_type,
                message_id,  // Use the allocated message_id
                stream_id: message.header.stream_id,
                service: message.header.service,
                method: message.header.method,
                deadline: message.header.deadline,
                content_length: message.header.content_length,
            },
            payload: message.payload,
        };
        
        mux.send_message(request).await
            .map_err(|e| ProxyError::Connection(e.to_string()))?;
        
        match tokio::time::timeout(timeout, rx).await {
            Ok(Ok(Ok(payload))) => Ok(payload),
            Ok(Ok(Err(e))) => Err(ProxyError::Remote(e.to_string())),
            Ok(Err(e)) => Err(ProxyError::Connection(format!("Channel error: {}", e))),
            Err(_) => Err(ProxyError::Timeout),
        }
    }
    
    async fn send_oneway(&self, message: Message) -> Result<(), ProxyError> {
        self.0.send_message(message).await
            .map_err(|e| ProxyError::Connection(e.to_string()))
    }
    
    async fn close(&self) -> Result<(), std::io::Error> {
        self.0.close().await
    }

    fn set_adapter(&self, adapter: Arc<crate::adapter::ObjectAdapter>) {
        // block_on since set_adapter is async but this trait method is sync
        let future = self.0.set_adapter(adapter);
        futures::executor::block_on(future);
    }
    
    async fn add_servant(&self, identity: crate::identity::Identity, servant: Arc<dyn crate::adapter::Servant>) {
        self.0.add_servant(identity, servant).await
    }
    
    async fn remove_servant(&self, identity: &crate::identity::Identity) {
        self.0.remove_servant(identity).await
    }
    
    async fn has_servant(&self, identity: &crate::identity::Identity) -> bool {
        self.0.has_servant(identity).await
    }
    
    fn route_response(&self, message: Message) {
        self.0.route_response(message);
    }
}

// Implement MultiplexerTrait directly for Multiplexer<T>
#[async_trait::async_trait]
impl<T: Transport + 'static> MultiplexerTrait for Multiplexer<T> {
    fn allocate_message_id(&self) -> u64 {
        self.next_message_id()
    }
    
    async fn send_message(&self, message: Message) -> Result<(), std::io::Error> {
        Multiplexer::send_message(self, message).await
    }
    
    async fn receive(&self) -> Result<Option<Message>, std::io::Error> {
        Multiplexer::receive(self).await
    }
    
    fn register_response_handler(&self, message_id: u64, tx: oneshot::Sender<Result<Vec<u8>, std::io::Error>>) {
        Multiplexer::register_response_handler(self, message_id, tx);
    }
    
    async fn send_request(&self, message: Message, timeout: Duration) -> Result<Vec<u8>, ProxyError> {
        let message_id = self.next_message_id();
        
        let (tx, rx) = oneshot::channel();
        self.register_response_handler(message_id, tx);
        
        // Create a new message with the correct message_id
        let request = Message {
            header: crate::message::MessageHeader {
                message_type: message.header.message_type,
                message_id,  // Use the allocated message_id
                stream_id: message.header.stream_id,
                service: message.header.service,
                method: message.header.method,
                deadline: message.header.deadline,
                content_length: message.header.content_length,
            },
            payload: message.payload,
        };
        
        self.send_message(request).await
            .map_err(|e| ProxyError::Connection(e.to_string()))?;
        
        match tokio::time::timeout(timeout, rx).await {
            Ok(Ok(Ok(payload))) => Ok(payload),
            Ok(Ok(Err(e))) => Err(ProxyError::Remote(e.to_string())),
            Ok(Err(e)) => Err(ProxyError::Connection(format!("Channel error: {}", e))),
            Err(_) => Err(ProxyError::Timeout),
        }
    }
    
    async fn send_oneway(&self, message: Message) -> Result<(), ProxyError> {
        self.send_message(message).await
            .map_err(|e| ProxyError::Connection(e.to_string()))
    }
    
    async fn close(&self) -> Result<(), std::io::Error> {
        Multiplexer::close(self).await
    }
    
    fn set_adapter(&self, adapter: Arc<crate::adapter::ObjectAdapter>) {
        // block_on since set_adapter is async but this trait method is sync
        let future = self.set_adapter(adapter);
        futures::executor::block_on(future);
    }
    
    async fn add_servant(&self, identity: crate::identity::Identity, servant: Arc<dyn crate::adapter::Servant>) {
        Multiplexer::add_servant(self, identity, servant).await
    }
    
    async fn remove_servant(&self, identity: &crate::identity::Identity) {
        Multiplexer::remove_servant(self, identity).await
    }
    
    async fn has_servant(&self, identity: &crate::identity::Identity) -> bool {
        Multiplexer::has_servant(self, identity).await
    }
    
    fn route_response(&self, message: Message) {
        Multiplexer::route_response(self, message);
    }
}

/// Proxy for remote object invocation
/// 
/// Similar to Ice::ObjectPrx in ZeroC Ice.
/// All IO operations are asynchronous by default.
/// 
/// Uses Reference internally to manage identity, endpoints, mode, and routing.
#[derive(Clone)]
pub struct ObjectPrx {
    /// Internal reference (manages identity, endpoints, mode, router)
    reference: Arc<dyn Reference>,
    /// Type-erased multiplexer for the connection
    mux: Option<Arc<dyn MultiplexerTrait>>,
    /// Request timeout
    timeout: Duration,
    /// Stream ID (if using existing stream)
    stream_id: Option<StreamId>,
}

impl std::fmt::Display for ObjectPrx {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(f, "{}", self.reference.to_string())?;
        if self.mode() == InvocationMode::Oneway {
            write!(f, " (oneway)")?;
        }
        Ok(())
    }
}

// Manual Serialize for ObjectPrx (trait objects can't derive)
impl serde::Serialize for ObjectPrx {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        use serde::ser::SerializeStruct;
        let mut state = serializer.serialize_struct("ObjectPrx", 4)?;
        state.serialize_field("identity", self.reference.identity())?;
        // Serialize endpoints as strings
        let endpoint_strs: Vec<String> = self.reference.endpoints().iter()
            .map(|e| e.to_string())
            .collect();
        state.serialize_field("endpoints", &endpoint_strs)?;
        state.serialize_field("mode", &format!("{:?}", self.reference.mode()))?;
        state.serialize_field("is_fixed", &self.reference.is_fixed())?;
        state.end()
    }
}

impl ObjectPrx {
    /// Create a new proxy from reference
    pub fn new(reference: Arc<dyn Reference>) -> Self {
        Self {
            reference,
            mux: None,
            timeout: Duration::from_secs(30),
            stream_id: None,
        }
    }
    
    /// Create a new proxy directly from identity and endpoints
    pub fn with_endpoints(identity: Identity, endpoints: Vec<Box<dyn Endpoint>>) -> Self {
        let routable_ref = RoutableReference::new(identity, endpoints);
        Self {
            reference: Arc::new(routable_ref),
            mux: None,
            timeout: Duration::from_secs(30),
            stream_id: None,
        }
    }
    
    // === Ice-equivalent proxy creation methods ===
    
    /// ice_getConnection() - Get the connection for this proxy
    /// 
    /// Ice API: `Ice::ConnectionPtr proxy->ice_getConnection()`
    pub fn ice_getConnection(&self) -> Option<Arc<dyn MultiplexerTrait>> {
        self.mux.clone()
    }
    
    /// ice_getCachedConnection() - Get cached connection (same as ice_getConnection for now)
    /// 
    /// Ice API: `Ice::ConnectionPtr proxy->ice_getCachedConnection()`
    pub fn ice_getCachedConnection(&self) -> Option<Arc<dyn MultiplexerTrait>> {
        self.mux.clone()
    }
    
    /// ice_isFixed() - Check if this is a fixed proxy
    /// 
    /// Ice API: `bool proxy->ice_isFixed()`
    pub fn ice_isFixed(&self) -> bool {
        self.reference.is_fixed()
    }
    
    /// ice_oneway() - Set oneway invocation mode
    /// 
    /// Ice API: `Ice::ObjectPrx proxy->ice_oneway()`
    pub fn ice_oneway(self) -> Self {
        let new_ref = self.reference.change_mode(InvocationMode::Oneway);
        Self {
            reference: new_ref,
            mux: self.mux,
            timeout: self.timeout,
            stream_id: self.stream_id,
        }
    }
    
    /// ice_twoway() - Set twoway invocation mode
    /// 
    /// Ice API: `Ice::ObjectPrx proxy->ice_twoway()`
    pub fn ice_twoway(self) -> Self {
        let new_ref = self.reference.change_mode(InvocationMode::Twoway);
        Self {
            reference: new_ref,
            mux: self.mux,
            timeout: self.timeout,
            stream_id: self.stream_id,
        }
    }
    
    /// ice_timeout() - Set request timeout
    /// 
    /// Ice API: `Ice::ObjectPrx proxy->ice_timeout(long timeout)`
    pub fn ice_timeout(mut self, timeout_ms: i64) -> Self {
        self.timeout = if timeout_ms > 0 {
            Duration::from_millis(timeout_ms as u64)
        } else {
            Duration::from_secs(60) // Default 60s
        };
        self
    }
    
    /// ice_secure() - Set secure mode (for future SSL/TLS support)
    /// 
    /// Ice API: `Ice::ObjectPrx proxy->ice_secure(bool secure)`
    pub fn ice_secure(mut self, _secure: bool) -> Self {
        // TODO: Implement secure mode
        self
    }

    /// Create a fixed proxy bound to a specific connection
    /// 
    /// Fixed proxies cannot create new connections and always use
    /// the provided multiplexer. This is used for bidirectional RPC callbacks.
    /// 
    /// # Ice Equivalent
    /// ```ice
    /// Ice::ObjectPrx proxy = connection->createProxy(identity);
    /// ```
    pub fn new_fixed(identity: Identity, mux: Arc<dyn MultiplexerTrait>) -> Self {
        let fixed_ref = FixedReference::new(identity, mux.clone());
        Self {
            reference: Arc::new(fixed_ref),
            mux: Some(mux),
            timeout: Duration::from_secs(30),
            stream_id: None,
        }
    }

    /// Create proxy with multiplexer (generic over transport type)
    pub fn with_mux<T: Transport + 'static>(reference: Arc<dyn Reference>, mux: Arc<Multiplexer<T>>) -> Self {
        Self {
            reference,
            mux: Some(Arc::new(MultiplexerWrapper(mux))),
            timeout: Duration::from_secs(30),
            stream_id: None,
        }
    }

    /// Create proxy with type-erased multiplexer
    pub fn with_mux_trait(reference: Arc<dyn Reference>, mux: Arc<dyn MultiplexerTrait>) -> Self {
        Self {
            reference,
            mux: Some(mux),
            timeout: Duration::from_secs(30),
            stream_id: None,
        }
    }

    /// Set invocation mode to oneway
    pub fn oneway(self) -> Self {
        let new_ref = self.reference.change_mode(InvocationMode::Oneway);
        Self {
            reference: new_ref,
            mux: self.mux,
            timeout: self.timeout,
            stream_id: self.stream_id,
        }
    }

    /// Set invocation mode to twoway
    pub fn twoway(self) -> Self {
        let new_ref = self.reference.change_mode(InvocationMode::Twoway);
        Self {
            reference: new_ref,
            mux: self.mux,
            timeout: self.timeout,
            stream_id: self.stream_id,
        }
    }

    /// Set invocation mode to datagram
    pub fn datagram(self) -> Self {
        let new_ref = self.reference.change_mode(InvocationMode::Datagram);
        Self {
            reference: new_ref,
            mux: self.mux,
            timeout: self.timeout,
            stream_id: self.stream_id,
        }
    }

    /// Set request timeout
    pub fn timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }

    /// Set stream ID for multiplexed calls
    pub fn stream_id(mut self, stream_id: StreamId) -> Self {
        self.stream_id = Some(stream_id);
        self
    }

    /// Get stream ID (if set)
    pub fn get_stream_id(&self) -> Option<StreamId> {
        self.stream_id
    }

    /// Get object identity
    pub fn identity(&self) -> &Identity {
        self.reference.identity()
    }
    
    /// Get endpoints
    pub fn endpoints(&self) -> &[Box<dyn Endpoint>] {
        self.reference.endpoints()
    }
    
    /// Get invocation mode
    pub fn mode(&self) -> InvocationMode {
        self.reference.mode()
    }
    
    /// Get timeout
    pub fn get_timeout(&self) -> Duration {
        self.timeout
    }
    
    /// Check if oneway
    pub fn is_oneway(&self) -> bool {
        self.reference.mode() == InvocationMode::Oneway
    }
    
    /// Check if fixed
    pub fn is_fixed(&self) -> bool {
        self.reference.is_fixed()
    }
    
    /// Get router (if any)
    pub fn router(&self) -> Option<ObjectPrx> {
        self.reference.router()
    }

    /// Get multiplexer (if connected)
    pub fn mux(&self) -> Option<&Arc<dyn MultiplexerTrait>> {
        self.mux.as_ref()
    }
    
    /// Get the connection for this proxy
    /// 
    /// This is the Ice-style method to access the underlying connection.
    /// Used for setting up bidirectional RPC callbacks.
    /// 
    /// # Ice Equivalent
    /// ```ice
    /// Ice::ConnectionPtr conn = proxy->ice_getConnection();
    /// conn->setAdapter(callbackAdapter);
    /// ```
    /// 
    /// # Returns
    /// Returns the multiplexer as a connection handle, or None if not connected.
    pub fn ice_get_connection(&self) -> Option<Arc<dyn MultiplexerTrait>> {
        self.mux.clone()
    }
    
    /// Ice API: `proxy->ice_router(router)`
    /// 
    /// Create a new proxy that routes requests through the specified router.
    /// 
    /// # Ice Equivalent
    /// ```rust
    /// let routed_proxy = proxy.ice_router(router_proxy);
    /// ```
    pub fn ice_router(&self, router: Option<ObjectPrx>) -> ObjectPrx {
        let new_ref = self.reference.change_router(router.clone());
        if let Some(ref r) = router {
            info!("Proxy configured with router: {}", r);
        }
        Self {
            reference: new_ref,
            mux: self.mux.clone(),
            timeout: self.timeout,
            stream_id: self.stream_id,
        }
    }
    
    /// Ice API: `proxy->ice_getRouter()`
    pub fn ice_getRouter(&self) -> Option<ObjectPrx> {
        // TODO: Return configured router
        None
    }

    /// Cast to specific interface (type-safe downcast)
    pub fn checked_cast<T: ProxyTrait>(self) -> ProxyResult<T> {
        T::from_proxy(self)
    }

    /// Invoke operation asynchronously (AMI)
    /// 
    /// This is the core async invocation method.
    /// Returns a future that resolves to the response.
    pub async fn invoke(
        &self,
        operation: &str,
        request: Vec<u8>,
    ) -> ProxyResult<Vec<u8>> {
        match self.reference.mode() {
            InvocationMode::Oneway => {
                self.invoke_oneway(operation, request).await
            }
            InvocationMode::Twoway => {
                self.invoke_twoway(operation, request).await
            }
            InvocationMode::Datagram => {
                self.invoke_datagram(operation, request).await
            }
        }
    }

    /// One-way async invocation (no response)
    async fn invoke_oneway(&self, operation: &str, request: Vec<u8>) -> ProxyResult<Vec<u8>> {
        debug!("Oneway invocation: {}.{}", self.reference.identity(), operation);

        let mux = self.mux.as_ref()
            .ok_or_else(|| ProxyError::Connection("No connection established".to_string()))?;

        let stream_id = self.stream_id.unwrap_or(0);
        let message_id = mux.allocate_message_id();

        let message = Message::request(
            message_id,
            stream_id,
            self.reference.identity().name.clone(),
            operation.to_string(),
            request,
        );

        // Send and forget - via trait
        mux.send_oneway(message).await?;

        // Return empty response for oneway
        Ok(Vec::new())
    }

    /// Two-way async invocation (request-response)
    async fn invoke_twoway(&self, operation: &str, request: Vec<u8>) -> ProxyResult<Vec<u8>> {
        info!("Twoway invocation: {}.{}", self.reference.identity(), operation);
    
        let mux = self.mux.as_ref()
            .ok_or_else(|| ProxyError::Connection("No connection established".to_string()))?;
            
        let stream_id = self.stream_id.unwrap_or(0);
            
        // Create message (message_id will be assigned by send_request)
        let message = Message::request(
            0,  // Temporary message_id, will be replaced by send_request
            stream_id,
            self.reference.identity().name.clone(),
            operation.to_string(),
            request.clone(),
        );
    
        // Send request and wait for response via trait
        let payload = mux.send_request(message, self.timeout).await?;
            
        Ok(payload)
    }

    /// Datagram async invocation (best-effort)
    async fn invoke_datagram(&self, operation: &str, request: Vec<u8>) -> ProxyResult<Vec<u8>> {
        debug!("Datagram invocation: {}.{}", self.reference.identity(), operation);

        // Similar to oneway but for UDP
        self.invoke_oneway(operation, request).await
    }

    /// Begin async operation (Ice-style AMI)
    /// 
    /// Returns a future that can be awaited or combined with other futures.
    pub fn begin_invoke(
        &self,
        operation: impl Into<String>,
        request: Vec<u8>,
    ) -> impl Future<Output = ProxyResult<Vec<u8>>> + Send {
        let proxy = self.clone();
        let operation = operation.into();

        async move {
            proxy.invoke(&operation, request).await
        }
    }

    /// Create a proxy for a new stream
    /// Note: This requires access to the underlying transport, which is complex with type erasure
    /// For now, this method is simplified
    pub async fn new_stream(&self) -> ProxyResult<Self> {
        // For type-erased approach, we'll just return a clone with a new stream_id placeholder
        // Real stream creation would need transport-specific handling
        Ok(Self {
            reference: self.reference.clone(),
            mux: self.mux.clone(),
            timeout: self.timeout,
            stream_id: None, // Streams not fully supported with type erasure yet
        })
    }

    /// Close the proxy connection
    pub async fn close(self) -> ProxyResult<()> {
        if let Some(mux) = self.mux {
            mux.close().await?;
        }
        Ok(())
    }
}

/// Proxy trait for type-safe casting
pub trait ProxyTrait: Sized + Clone {
    /// Create proxy from proxy
    fn from_proxy(proxy: ObjectPrx) -> ProxyResult<Self>;

    /// Get proxy
    fn to_proxy(&self) -> &ObjectPrx;
}

/// Fluent builder for invocations
pub struct InvocationBuilder {
    proxy: ObjectPrx,
    operation: String,
    context: Option<std::collections::HashMap<String, String>>,
}

impl InvocationBuilder {
    pub fn new(proxy: ObjectPrx, operation: impl Into<String>) -> Self {
        Self {
            proxy,
            operation: operation.into(),
            context: None,
        }
    }

    /// Add context
    pub fn with_context(mut self, key: impl Into<String>, value: impl Into<String>) -> Self {
        self.context.get_or_insert_with(std::collections::HashMap::new)
            .insert(key.into(), value.into());
        self
    }

    /// Execute the invocation
    pub async fn invoke(self, request: Vec<u8>) -> ProxyResult<Vec<u8>> {
        self.proxy.invoke(&self.operation, request).await
    }

    /// Execute as oneway
    pub async fn oneway(self, request: Vec<u8>) -> ProxyResult<()> {
        let proxy = self.proxy.oneway();
        proxy.invoke(&self.operation, request).await?;
        Ok(())
    }
}

/// Extension trait for proxy
pub trait ProxyExt {
    /// Start building an invocation
    fn call(&self, operation: impl Into<String>) -> InvocationBuilder;
}

impl ProxyExt for ObjectPrx {
    fn call(&self, operation: impl Into<String>) -> InvocationBuilder {
        InvocationBuilder::new(self.clone(), operation)
    }
}

/// Callback-based AMI (alternative to future-based)
/// 
/// Similar to Ice's callback API
pub type AMICallback = Box<dyn FnOnce(ProxyResult<Vec<u8>>) + Send + 'static>;

/// Proxy with callback support (for AMI)
pub struct AMICallbackProxy {
    proxy: ObjectPrx,
}

impl AMICallbackProxy {
    pub fn new(proxy: ObjectPrx) -> Self {
        Self { proxy }
    }

    /// Invoke with callback
    pub async fn invoke_with_callback(
        &self,
        operation: &str,
        request: Vec<u8>,
        callback: AMICallback,
    ) {
        let result = self.proxy.invoke(operation, request).await;
        callback(result);
    }

    /// Get underlying async proxy
    pub fn proxy(&self) -> &ObjectPrx {
        &self.proxy
    }
}

/// Server-to-Client Callback Proxy
/// 
/// Allows server to make RPC calls back to client over the same connection.
/// Used for callbacks, events, progress reporting, and observer patterns.
pub struct BidirectionalCallbackProxy {
    /// Internal reference (manages identity)
    reference: Arc<dyn Reference>,
    /// Client's multiplexer (trait object for protocol agnostic)
    mux: Arc<dyn MultiplexerTrait>,
    /// Request timeout
    timeout: Duration,
    /// Independent message ID counter for callback requests
    /// This avoids conflicts with the main request message IDs
    message_id_counter: std::sync::atomic::AtomicU64,
}

impl BidirectionalCallbackProxy {
    /// Create a new callback proxy from concrete Multiplexer<T>
    pub fn new<T: crate::endpoints::Transport + 'static>(mux: Arc<Multiplexer<T>>, identity: Identity) -> Self {
        // Wrap in MultiplexerWrapper to create trait object
        let wrapper = Arc::new(MultiplexerWrapper(mux));
        let reference = Arc::new(FixedReference::new(identity, wrapper.clone()));
        Self {
            reference,
            mux: wrapper,
            timeout: Duration::from_secs(30),
            message_id_counter: std::sync::atomic::AtomicU64::new(1000), // Start from 1000 to avoid conflicts
        }
    }
    
    /// Create a new callback proxy from trait object
    pub fn new_from_trait(mux: Arc<dyn MultiplexerTrait>, identity: Identity) -> Self {
        let reference = Arc::new(FixedReference::new(identity, mux.clone()));
        Self {
            reference,
            mux,
            timeout: Duration::from_secs(30),
            message_id_counter: std::sync::atomic::AtomicU64::new(1000),
        }
    }

    /// Set timeout for callback invocations
    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }

    /// Invoke operation on client
    /// 
    /// This sends a request to the client and waits for response.
    /// The client must have registered a servant for the given identity.
    pub async fn invoke(&self, operation: &str, request: Vec<u8>) -> ProxyResult<Vec<u8>> {
        use crate::message::{Message, MessageHeader, MessageType};
        use std::sync::atomic::Ordering;
        
        // Allocate message ID from independent counter (not from mux)
        // This avoids conflicts with main request message IDs
        let message_id = self.message_id_counter.fetch_add(1, Ordering::SeqCst);
        
        // Create response channel
        let (tx, rx) = tokio::sync::oneshot::channel();
        self.mux.register_response_handler(message_id, tx);
        
        // Create request message
        let message = Message {
            header: MessageHeader {
                message_type: MessageType::Request,
                message_id,
                stream_id: 0,
                service: self.reference.identity().name.clone(),
                method: operation.to_string(),
                deadline: None,
                content_length: request.len(),
            },
            payload: request,
        };
        
        // Send request
        self.mux.send_message(message).await
            .map_err(|e| ProxyError::Io(e))?;
        
        // Wait for response
        match tokio::time::timeout(self.timeout, rx).await {
            Ok(Ok(Ok(response_bytes))) => {
                Ok(response_bytes)
            }
            Ok(Ok(Err(e))) => {
                Err(ProxyError::Remote(e.to_string()))
            }
            Ok(Err(e)) => {
                Err(ProxyError::Remote(format!("Channel error: {}", e)))
            }
            Err(_) => {
                Err(ProxyError::Timeout)
            }
        }
    }

    /// Get target identity
    pub fn identity(&self) -> &Identity {
        self.reference.identity()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::identity::Identity;
    use crate::reference::RoutableReference;

    #[test]
    fn test_proxy_creation() {
        let identity = Identity::new("TestService");
        let reference = Arc::new(RoutableReference::new(identity, vec![]));
        let proxy = ObjectPrx::new(reference);

        assert_eq!(proxy.identity().name, "TestService");
        assert_eq!(proxy.mode(), InvocationMode::Twoway);
    }

    #[test]
    fn test_proxy_modes() {
        let identity = Identity::new("TestService");
        let reference = Arc::new(RoutableReference::new(identity, vec![]));
        
        let oneway_proxy = ObjectPrx::new(reference.clone()).oneway();
        assert_eq!(oneway_proxy.mode(), InvocationMode::Oneway);

        let twoway_proxy = ObjectPrx::new(reference.clone()).twoway();
        assert_eq!(twoway_proxy.mode(), InvocationMode::Twoway);

        let datagram_proxy = ObjectPrx::new(reference).datagram();
        assert_eq!(datagram_proxy.mode(), InvocationMode::Datagram);
    }
}
