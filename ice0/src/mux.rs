//! Connection multiplexing - allows multiple bidirectional streams over a single connection

use dashmap::DashMap;
use futures::channel::mpsc;
use futures::StreamExt;
use parking_lot::RwLock;
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};
use std::sync::Arc;
use tokio::sync::oneshot;
use tokio::sync::RwLock as TokioRwLock;
use tracing::{debug, error, info, warn};

use crate::adapter::{ObjectAdapter, RequestContext};
use crate::endpoints::Transport;
use crate::identity::Identity;
use crate::message::{Message, MessageType, StreamId, StreamMessage};

/// Maximum number of concurrent streams per connection
const MAX_STREAMS: u32 = 9529;

/// Connection state
struct ConnectionState {
    /// Whether the connection is closed
    closed: bool,
    /// Error (if connection failed)
    error: Option<String>,
}

/// Multiplexer manages multiple streams over a single connection
pub struct Multiplexer<T: Transport = Box<dyn Transport>> {
    /// Next stream ID to allocate
    next_stream_id: AtomicU32,

    /// Next message ID
    next_message_id: AtomicU64,

    /// Active streams
    streams: Arc<DashMap<StreamId, StreamHandle>>,

    /// Transport instance
    transport: Arc<T>,

    /// Connection state
    state: Arc<RwLock<ConnectionState>>,

    /// Response handlers for twoway invocations
    /// Maps message_id -> oneshot sender
    response_handlers: Arc<DashMap<u64, oneshot::Sender<Result<Vec<u8>, std::io::Error>>>>,

    /// ObjectAdapter for dispatching server-side requests
    /// This allows the multiplexer to delegate request handling to the adapter
    adapter: Arc<TokioRwLock<Option<Arc<ObjectAdapter>>>>,
}

impl<T: Transport + 'static> Multiplexer<T> {
    /// Create a new multiplexer
    pub fn new(transport: T) -> Self {
        Self {
            next_stream_id: AtomicU32::new(1),
            next_message_id: AtomicU64::new(1),
            streams: Arc::new(DashMap::new()),
            transport: Arc::new(transport),
            state: Arc::new(RwLock::new(ConnectionState {
                closed: false,
                error: None,
            })),
            response_handlers: Arc::new(DashMap::new()),
            adapter: Arc::new(TokioRwLock::new(None)),
        }
    }
    /// Set the ObjectAdapter for this multiplexer
    ///
    /// This allows the multiplexer to dispatch incoming requests
    /// to the adapter's servants.
    pub async fn set_adapter(&self, adapter: Arc<ObjectAdapter>) {
        let mut guard = self.adapter.write().await;
        *guard = Some(adapter);
        info!("ObjectAdapter set for multiplexer");
    }

    /// Main run loop for the multiplexer
    ///
    /// Receives messages from transport and delegates to handle_message.
    /// All message type handling (Response routing, Request dispatch, Stream management)
    /// is centralized in handle_message.
    pub async fn run_receive_loop(self: Arc<Self>) -> Result<(), std::io::Error> {
        info!("Multiplexer run loop started");

        loop {
            debug!("Multiplexer: calling transport.receive()...");
            match self.transport.receive().await {
                Ok(Some(message)) => {
                    debug!(
                        "Received message: type={:?}, service={}, message_id={}, stream_id={}",
                        message.header.message_type,
                        message.header.service,
                        message.header.message_id,
                        message.header.stream_id,
                    );

                    // Delegate all message handling to handle_message
                    if let Err(e) = self.handle_message(message).await {
                        error!("Error handling message: {}", e);
                    }
                }
                Ok(None) => {
                    info!("Transport closed");
                    break;
                }
                Err(e) => {
                    error!("Transport error: {}", e);
                    break;
                }
            }
        }

        self.close().await
    }

    /// Create a new outbound stream
    pub async fn create_stream(&self) -> Result<StreamHandle, std::io::Error> {
        let stream_id = self.allocate_stream_id()?;

        let (sender, receiver) = mpsc::unbounded();

        let handle = StreamHandle::new(stream_id, sender, receiver);

        self.streams.insert(stream_id, handle.clone());

        // Send stream open notification
        let message_id = self.next_message_id.fetch_add(1, Ordering::SeqCst);
        let open_msg = Message {
            header: crate::message::MessageHeader {
                message_type: MessageType::StreamOpen,
                message_id,
                stream_id,
                service: String::new(),
                method: String::new(),
                deadline: None,
                content_length: 0,
            },
            payload: Vec::new(),
        };

        self.transport.send(open_msg).await?;

        info!(stream_id, "Created new stream");

        Ok(handle)
    }

    /// Allocate a new stream ID
    fn allocate_stream_id(&self) -> Result<StreamId, std::io::Error> {
        let id = self.next_stream_id.fetch_add(1, Ordering::SeqCst);

        if id > MAX_STREAMS {
            return Err(std::io::Error::new(
                std::io::ErrorKind::Unsupported,
                format!("Maximum stream limit ({}) reached", MAX_STREAMS),
            ));
        }

        Ok(id)
    }

    /// Allocate a new message ID
    pub fn allocate_message_id(&self) -> u64 {
        self.next_message_id.fetch_add(1, Ordering::SeqCst)
    }

    /// Get a stream by ID
    pub fn get_stream(&self, stream_id: StreamId) -> Option<StreamHandle> {
        self.streams.get(&stream_id).map(|r| r.value().clone())
    }

    /// Handle an incoming message from the transport
    pub async fn handle_message(self: &Arc<Self>, message: Message) -> Result<(), std::io::Error> {
        match message.header.message_type {
            MessageType::StreamOpen => {
                let stream_id = message.header.stream_id;

                // Create new stream for inbound connection
                if !self.streams.contains_key(&stream_id) {
                    let (sender, receiver) = mpsc::unbounded();
                    let handle = StreamHandle::new(stream_id, sender, receiver);
                    self.streams.insert(stream_id, handle);
                    info!(stream_id, "Accepted new inbound stream");
                }
            }

            MessageType::StreamData => {
                let stream_id = message.header.stream_id;

                if let Some(stream) = self.get_stream(stream_id) {
                    let stream_msg = StreamMessage {
                        stream_id,
                        sequence: message.header.message_id,
                        is_final: false,
                        data: message.payload,
                    };

                    stream.send_data(stream_msg).await?;
                } else {
                    warn!(stream_id, "Received data for unknown stream");
                }
            }

            MessageType::StreamClose => {
                let stream_id = message.header.stream_id;
                self.close_stream(stream_id).await;
            }

            MessageType::Request | MessageType::Response => {
                // Handle RPC messages
                let stream_id = message.header.stream_id;
                let message_id = message.header.message_id;

                info!(
                    "[Mux] Received {} message_id={}",
                    if message.header.message_type == MessageType::Response {
                        "Response"
                    } else {
                        "Request"
                    },
                    message_id
                );

                // Check if this is a response to a twoway invocation
                if message.header.message_type == MessageType::Response {
                    // Check if we have a registered handler
                    if self.response_handlers.contains_key(&message_id) {
                        info!(
                            "[Mux] Routing response message_id={} to handler",
                            message_id
                        );
                        // Send response to handler
                        self.send_response(message_id, Ok(message.payload)).await;
                        return Ok(());
                    } else {
                        warn!(
                            "[Mux] Response message_id={} has no registered handler, ignoring",
                            message_id
                        );
                    }
                }

                // Handle RPC Request (dispatch to adapter if set)
                if message.header.message_type == MessageType::Request {
                    let adapter_guard = self.adapter.read().await;
                    if adapter_guard.is_some() {
                        // Adapter is set, dispatch to it
                        let identity = Identity::new(&message.header.service);
                        let operation = message.header.method.clone();
                        let request = message.payload.clone();
                        let message_id = message.header.message_id;
                        let stream_id = message.header.stream_id;

                        // Create context with this multiplexer for bidirectional RPC
                        let context = RequestContext::new().with_client_mux(self.clone());

                        // Clone for async dispatch
                        let mux_clone = self.clone();
                        let adapter_clone = adapter_guard.clone().unwrap();
                        drop(adapter_guard);

                        // Spawn dispatch task to not block the receive loop
                        tokio::spawn(async move {
                            // Dispatch to adapter
                            match adapter_clone
                                .dispatch(identity, operation, request, context)
                                .await
                            {
                                Ok(response) => {
                                    // Send response via multiplexer
                                    let response_msg =
                                        Message::response(message_id, stream_id, response);
                                    debug!(
                                        "[Server] Sending response: message_id={}, stream_id={}",
                                        message_id, stream_id
                                    );
                                    if let Err(e) = mux_clone.send_message(response_msg).await {
                                        error!("Failed to send response: {}", e);
                                    } else {
                                        debug!("[Server] Sent response for message_id={}, stream_id={}", message_id, stream_id);
                                    }
                                }
                                Err(e) => {
                                    error!("Dispatch error: {}", e);
                                    // Send error response
                                    let error_msg = format!("Error: {}", e);
                                    let response_msg = Message::response(
                                        message_id,
                                        stream_id,
                                        error_msg.into_bytes(),
                                    );
                                    let _ = mux_clone.send_message(response_msg).await;
                                }
                            }
                        });

                        // Request dispatched to adapter, return early
                        return Ok(());
                    }
                    drop(adapter_guard);
                }

                // Otherwise, forward to stream if exists
                if let Some(stream) = self.get_stream(stream_id) {
                    // Convert to stream message
                    let stream_msg = StreamMessage {
                        stream_id,
                        sequence: message.header.message_id,
                        is_final: message.header.message_type == MessageType::Response,
                        data: message.payload,
                    };

                    stream.send_data(stream_msg).await?;
                } else {
                    warn!(
                        "Received RPC message for unknown stream/request: type={:?}, id={}",
                        message.header.message_type, message_id
                    );
                }
            }

            MessageType::Ping => {
                // Respond with pong
                let pong_msg = Message {
                    header: crate::message::MessageHeader {
                        message_type: MessageType::Pong,
                        message_id: message.header.message_id,
                        stream_id: 0,
                        service: String::new(),
                        method: String::new(),
                        deadline: None,
                        content_length: 0,
                    },
                    payload: Vec::new(),
                };

                self.transport.send(pong_msg).await?;
            }

            MessageType::Pong => {
                debug!("Received pong");
            }

            MessageType::Cancel => {
                let stream_id = message.header.stream_id;
                self.close_stream(stream_id).await;
            }

            MessageType::Error => {
                let message_id = message.header.message_id;

                // Check if we have a registered handler
                if self.response_handlers.contains_key(&message_id) {
                    let error_msg = String::from_utf8_lossy(&message.payload).to_string();
                    error!("Received error message for {}: {}", message_id, error_msg);

                    // Send error to handler
                    self.send_response(
                        message_id,
                        Err(std::io::Error::new(std::io::ErrorKind::Other, error_msg)),
                    )
                    .await;
                    return Ok(());
                }

                // Otherwise, log it
                error!("Received error message: {:?}", message.header);
                let mut state = self.state.write();
                state.error = Some(String::from_utf8_lossy(&message.payload).to_string());
            }

            _ => {
                warn!("Unknown message type: {:?}", message.header.message_type);
            }
        }

        Ok(())
    }

    /// Close a stream
    pub async fn close_stream(&self, stream_id: StreamId) {
        if let Some(stream) = self.streams.remove(&stream_id) {
            let (_, stream) = stream;
            stream.close().await;
            info!(stream_id, "Closed stream");
        }
    }

    /// Send data on a stream
    pub async fn send_stream_data(
        &self,
        stream_id: StreamId,
        data: Vec<u8>,
    ) -> Result<(), std::io::Error> {
        let message_id = self.allocate_message_id();

        let message = Message {
            header: crate::message::MessageHeader {
                message_type: MessageType::StreamData,
                message_id,
                stream_id,
                service: String::new(),
                method: String::new(),
                deadline: None,
                content_length: data.len(),
            },
            payload: data,
        };

        self.transport.send(message).await
    }

    /// Close the multiplexer and all streams
    pub async fn close(&self) -> Result<(), std::io::Error> {
        {
            let mut state = self.state.write();
            state.closed = true;
        }

        // Close all streams
        let stream_ids: Vec<StreamId> = self.streams.iter().map(|r| *r.key()).collect();

        for stream_id in stream_ids {
            self.close_stream(stream_id).await;
        }

        // Close transport
        self.transport.close().await?;

        info!("Multiplexer closed");

        Ok(())
    }

    /// Get the number of active streams
    pub fn stream_count(&self) -> usize {
        self.streams.len()
    }

    /// Check if connection is closed
    pub fn is_closed(&self) -> bool {
        self.state.read().closed
    }

    /// Get remote address
    pub fn remote_addr(&self) -> String {
        self.transport
            .remote_addr()
            .unwrap_or_else(|_| "unknown".to_string())
    }

    /// Receive a message from transport
    pub async fn receive(&self) -> Result<Option<Message>, std::io::Error> {
        self.transport.receive().await
    }

    /// Send a message to transport
    pub async fn send_message(&self, message: Message) -> Result<(), std::io::Error> {
        debug!(
            "Sending message: type={:?}, id={}",
            message.header.message_type, message.header.message_id
        );
        self.transport.send(message).await
    }

    /// Check if stream exists
    pub fn has_stream(&self, stream_id: StreamId) -> bool {
        self.streams.contains_key(&stream_id)
    }

    /// Get next message ID (for bidirectional RPC)
    pub fn next_message_id(&self) -> u64 {
        self.next_message_id.fetch_add(1, Ordering::SeqCst)
    }

    /// Add a stream
    pub fn add_stream(&self, stream_id: StreamId, handle: StreamHandle) {
        self.streams.insert(stream_id, handle);
    }

    /// Register a response handler for twoway invocation
    pub fn register_response_handler(
        &self,
        message_id: u64,
        sender: oneshot::Sender<Result<Vec<u8>, std::io::Error>>,
    ) {
        self.response_handlers.insert(message_id, sender);
        info!(
            "[Mux] Registered response handler for message_id={}",
            message_id
        );
    }

    /// Send response to registered handler
    pub async fn send_response(&self, message_id: u64, response: Result<Vec<u8>, std::io::Error>) {
        if let Some((_, sender)) = self.response_handlers.remove(&message_id) {
            if let Err(e) = sender.send(response) {
                warn!(
                    "Failed to send response for message {}: {:?}",
                    message_id, e
                );
            }
        } else {
            warn!("No response handler registered for message {}", message_id);
        }
    }

    /// Route a received response message to the waiting handler
    ///
    /// This is called by the receive loop when a Response message arrives.
    /// It extracts the payload and sends it to the registered oneshot channel.
    pub fn route_response(&self, message: Message) {
        let message_id = message.header.message_id;

        if let Some((_, sender)) = self.response_handlers.remove(&message_id) {
            let response = if message.header.message_type == MessageType::Response {
                Ok(message.payload)
            } else {
                Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    format!("Expected Response, got {:?}", message.header.message_type),
                ))
            };

            if let Err(e) = sender.send(response) {
                warn!(
                    "Failed to route response for message {}: {:?}",
                    message_id, e
                );
            } else {
                debug!("Routed response for message {}", message_id);
            }
        } else {
            warn!(
                "No response handler registered for message {} (callback response)",
                message_id
            );
        }
    }

    // ============================================================================
    // Bidirectional RPC - Servant Support
    // ============================================================================
    /// Register a servant on this connection via the adapter
    ///
    /// This allows the remote peer to make RPC calls to this servant
    /// over the same connection. The servant is registered with the
    /// ObjectAdapter, which handles dispatch.
    ///
    /// # Panics
    /// Panics if no adapter has been set on this multiplexer.
    pub async fn add_servant(&self, identity: Identity, servant: Arc<dyn crate::adapter::Servant>) {
        let adapter_guard = self.adapter.read().await;
        if let Some(ref adapter) = *adapter_guard {
            adapter.add_servant(identity, servant).await;
        } else {
            panic!("Cannot add servant: no ObjectAdapter set on multiplexer");
        }
    }

    /// Remove a servant from this connection
    pub async fn remove_servant(&self, identity: &Identity) {
        let adapter_guard = self.adapter.read().await;
        if let Some(ref adapter) = *adapter_guard {
            adapter.remove_servant(identity).await;
        }
    }

    /// Check if a servant is registered
    pub async fn has_servant(&self, identity: &Identity) -> bool {
        let adapter_guard = self.adapter.read().await;
        if let Some(ref adapter) = *adapter_guard {
            adapter.has_servant(identity)
        } else {
            false
        }
    }
}

/// Specialized implementation for boxed trait objects
impl Multiplexer<Box<dyn Transport>> {
    /// Create a multiplexer from a boxed transport trait object
    pub fn from_boxed(transport: Box<dyn Transport>) -> Self {
        Self {
            next_stream_id: AtomicU32::new(1),
            next_message_id: AtomicU64::new(1),
            streams: Arc::new(DashMap::new()),
            transport: Arc::new(transport),
            state: Arc::new(RwLock::new(ConnectionState {
                closed: false,
                error: None,
            })),
            response_handlers: Arc::new(DashMap::new()),
            adapter: Arc::new(TokioRwLock::new(None)),
        }
    }
}

// ============================================================================
// Handle to a multiplexed stream
// ============================================================================
pub struct StreamHandle {
    /// Stream ID
    pub stream_id: StreamId,

    /// Sender for outgoing messages
    sender: mpsc::UnboundedSender<StreamMessage>,

    /// Receiver for incoming messages
    receiver: Arc<RwLock<mpsc::UnboundedReceiver<StreamMessage>>>,

    /// Whether stream is closed
    closed: Arc<RwLock<bool>>,
}

impl StreamHandle {
    /// Create a new stream handle
    pub fn new(
        stream_id: StreamId,
        sender: mpsc::UnboundedSender<StreamMessage>,
        receiver: mpsc::UnboundedReceiver<StreamMessage>,
    ) -> Self {
        Self {
            stream_id,
            sender,
            receiver: Arc::new(RwLock::new(receiver)),
            closed: Arc::new(RwLock::new(false)),
        }
    }

    /// Send data on this stream
    pub async fn send_data(&self, message: StreamMessage) -> Result<(), std::io::Error> {
        if *self.closed.read() {
            return Err(std::io::Error::new(
                std::io::ErrorKind::BrokenPipe,
                "Stream is closed",
            ));
        }

        self.sender.unbounded_send(message).map_err(|e| {
            std::io::Error::new(std::io::ErrorKind::BrokenPipe, format!("Send error: {}", e))
        })
    }

    /// Receive data from this stream
    pub async fn receive_data(&self) -> Result<Option<StreamMessage>, std::io::Error> {
        let mut receiver = self.receiver.write();
        match receiver.next().await {
            Some(msg) => Ok(Some(msg)),
            None => Ok(None),
        }
    }

    /// Close the stream
    pub async fn close(&self) {
        let mut closed = self.closed.write();
        *closed = true;
    }

    /// Check if stream is closed
    pub fn is_closed(&self) -> bool {
        *self.closed.read()
    }

    /// Get stream ID
    pub fn stream_id(&self) -> StreamId {
        self.stream_id
    }
}

impl Clone for StreamHandle {
    fn clone(&self) -> Self {
        Self {
            stream_id: self.stream_id,
            sender: self.sender.clone(),
            receiver: self.receiver.clone(),
            closed: self.closed.clone(),
        }
    }
}
