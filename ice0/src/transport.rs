//! Transport layer - Core transport abstractions
//!
//! This module defines the core transport traits used throughout the framework:
//! - `Transport`: Bidirectional message passing interface
//! - `Acceptor`: Server-side connection acceptance
//! - `Connector`: Client-side connection initiation
//! - `EndpointListener`: Unified accept loop interface

use async_trait::async_trait;
use std::net::SocketAddr;
use std::sync::Arc;
use tracing::{error, info};

use crate::message::Message;
use crate::endpoint::Endpoint;
use crate::adapter::ObjectAdapter;
use crate::tls_config::TlsConfig;

/// Transport trait for bidirectional message passing
#[async_trait]
pub trait Transport: Send + Sync {
    /// Send a message
    async fn send(&self, message: Message) -> Result<(), std::io::Error>;

    /// Receive a message
    async fn receive(&self) -> Result<Option<Message>, std::io::Error>;

    /// Get local address
    fn local_addr(&self) -> Result<String, std::io::Error>;

    /// Get remote address (if applicable)
    fn remote_addr(&self) -> Result<String, std::io::Error>;

    /// Close the transport
    async fn close(&self) -> Result<(), std::io::Error>;

    /// Connect to a remote address (for connection-oriented transports)
    async fn connect(_addr: SocketAddr) -> Result<Self, std::io::Error>
    where
        Self: Sized,
    {
        Err(std::io::Error::new(
            std::io::ErrorKind::Unsupported,
            "Connect not supported for this transport",
        ))
    }
}

// Blanket impl for Box<dyn Transport>
#[async_trait]
impl Transport for Box<dyn Transport> {
    async fn send(&self, message: Message) -> Result<(), std::io::Error> {
        self.as_ref().send(message).await
    }

    async fn receive(&self) -> Result<Option<Message>, std::io::Error> {
        self.as_ref().receive().await
    }

    fn local_addr(&self) -> Result<String, std::io::Error> {
        self.as_ref().local_addr()
    }

    fn remote_addr(&self) -> Result<String, std::io::Error> {
        self.as_ref().remote_addr()
    }

    async fn close(&self) -> Result<(), std::io::Error> {
        self.as_ref().close().await
    }
}

/// Acceptor trait - Server-side connection acceptance
///
/// Each endpoint type implements this to accept incoming connections.
#[async_trait]
pub trait Acceptor: Send + Sync {
    /// Get the endpoint this acceptor belongs to
    fn endpoint(&self) -> &dyn Endpoint;

    /// Start accepting connections
    async fn start(&self) -> Result<(), std::io::Error>;

    /// Accept a single connection
    ///
    /// Returns the transport for the accepted connection.
    /// This method blocks until a connection is accepted.
    async fn accept(&self) -> Result<Box<dyn Transport>, std::io::Error>;

    /// Get the address this acceptor is listening on
    fn address(&self) -> String;

    /// Cancel acceptance (stop the acceptor)
    async fn cancel(&self) -> Result<(), std::io::Error>;
}

/// Connector trait - Client-side connection initiation
///
/// Each endpoint type implements this to connect to servers.
#[async_trait]
pub trait Connector: Send + Sync {
    /// Get the endpoint this connector belongs to
    fn endpoint(&self) -> &dyn Endpoint;

    /// Connect to the endpoint
    ///
    /// Returns the transport for the established connection.
    async fn connect(&self, tls_config: Option<&TlsConfig>) -> Result<Box<dyn Transport>, std::io::Error>;

    /// Get the target address
    fn target_address(&self) -> String;
}

/// Endpoint Listener trait - unified interface for accepting connections
///
/// Each endpoint type implements this trait to handle its own accept logic.
/// This follows the ICE pattern where Endpoint subclasses handle Accept/Connect.
#[async_trait]
pub trait EndpointListener: Send + Sync {
    /// Get the endpoint description
    fn endpoint(&self) -> &dyn Endpoint;

    /// Run the accept loop for this endpoint
    ///
    /// This method runs forever, accepting connections and processing them.
    /// It receives a reference to the ObjectAdapter to dispatch requests.
    async fn run_accept_loop(
        self: Arc<Self>,
        adapter: Arc<ObjectAdapter>,
    ) -> std::io::Error;
    
    /// Close the listener gracefully
    ///
    /// Stops accepting new connections. This is called during adapter deactivation.
    async fn close(&self) -> Result<(), std::io::Error>;
}

/// Factory function to create an EndpointListener from an Endpoint
pub async fn create_endpoint_listener(
    endpoint: &dyn Endpoint,
    tls_config: Option<&TlsConfig>,
) -> Result<Arc<dyn EndpointListener>, std::io::Error> {
    // Use the Endpoint trait's create_acceptor method
    let acceptor = endpoint.create_acceptor(tls_config).await?;

    // Wrap the acceptor in an EndpointListener
    Ok(Arc::new(AcceptorEndpointListener {
        acceptor,
    }))
}

/// EndpointListener implementation that wraps an Acceptor
struct AcceptorEndpointListener {
    acceptor: Box<dyn Acceptor>,
}

#[async_trait]
impl EndpointListener for AcceptorEndpointListener {
    fn endpoint(&self) -> &dyn Endpoint {
        self.acceptor.endpoint()
    }

    async fn run_accept_loop(
        self: Arc<Self>,
        adapter: Arc<ObjectAdapter>,
    ) -> std::io::Error {
        info!("run_accept_loop: starting for {:?}", self.acceptor.endpoint().protocol());
        // Start the acceptor
        if let Err(e) = self.acceptor.start().await {
            error!("run_accept_loop: failed to start acceptor: {}", e);
            return e;
        }
        info!("run_accept_loop: acceptor started, entering accept loop");

        // Accept loop
        loop {
            info!("run_accept_loop: calling accept()...");
            match self.acceptor.accept().await {
                Ok(transport) => {
                    info!("Accepted connection on {:?}", self.acceptor.endpoint());
                    // Spawn a task to handle this transport
                    let adapter_clone = adapter.clone();
                    tokio::spawn(async move {
                        adapter_clone.handle_transport(transport).await;
                    });
                }
                Err(e) => {
                    error!("Failed to accept connection: {}", e);
                    return e;
                }
            }
        }
    }
    
    async fn close(&self) -> Result<(), std::io::Error> {
        info!("Closing endpoint listener for {:?}", self.acceptor.endpoint());
        // Cancel the acceptor to stop accepting new connections
        self.acceptor.cancel().await
    }
}

/// Helper function to create an Acceptor from an Endpoint
pub async fn create_acceptor(
    endpoint: &dyn Endpoint,
    tls_config: Option<&TlsConfig>,
) -> Result<Box<dyn Acceptor>, std::io::Error> {
    // Delegate to the Endpoint trait's create_acceptor method
    endpoint.create_acceptor(tls_config).await
}

/// Helper function to create a Connector from an Endpoint
pub async fn create_connector(
    endpoint: &dyn Endpoint,
) -> Result<Box<dyn Connector>, std::io::Error> {
    // Delegate to the Endpoint trait's create_connector method
    endpoint.create_connector().await
}

// ============================================================================
// Tarpc-style StreamTransport: Simplified transport using Stream + Sink
// ============================================================================

use futures::{Stream, Sink, StreamExt};
use std::pin::Pin;
use std::task::{Context, Poll};
use tokio::sync::Mutex;

/// A simplified transport wrapper that adapts any Stream<Item = Message> + Sink<Message>
/// to the Transport trait. This follows tarpc's design where the transport is just
/// Stream + Sink, eliminating the need for separate Acceptor/Connector structs.
///
/// # Example
/// ```rust
/// // Any Stream + Sink can be used as a transport
/// let transport = StreamTransport::new(stream, sink, "local", "remote");
/// ```
pub struct StreamTransport<S, Si> {
    /// The stream for receiving messages
    stream: Mutex<S>,
    /// The sink for sending messages
    sink: Mutex<Si>,
    /// Local address string
    local_addr: String,
    /// Remote address string
    remote_addr: String,
}

impl<S, Si> StreamTransport<S, Si>
where
    S: Stream<Item = Result<Message, std::io::Error>> + Send + Sync,
    Si: Sink<Message, Error = std::io::Error> + Send + Sync,
{
    /// Create a new StreamTransport from a Stream and Sink
    pub fn new(
        stream: S,
        sink: Si,
        local_addr: impl Into<String>,
        remote_addr: impl Into<String>,
    ) -> Self {
        Self {
            stream: Mutex::new(stream),
            sink: Mutex::new(sink),
            local_addr: local_addr.into(),
            remote_addr: remote_addr.into(),
        }
    }
    
    /// Create a StreamTransport where Stream and Sink are the same type (e.g., WebSocket)
    /// Note: This requires T to implement Clone
    pub fn from_bidirectional<T>(
        io: T,
        local_addr: impl Into<String>,
        remote_addr: impl Into<String>,
    ) -> StreamTransport<T, T>
    where
        T: Stream<Item = Result<Message, std::io::Error>> 
           + Sink<Message, Error = std::io::Error> 
           + Send 
           + Sync
           + Clone
           + Unpin,
    {
        StreamTransport::new(io.clone(), io, local_addr, remote_addr)
    }
}

#[async_trait]
impl<S, Si> Transport for StreamTransport<S, Si>
where
    S: Stream<Item = Result<Message, std::io::Error>> + Send + Sync + Unpin,
    Si: Sink<Message, Error = std::io::Error> + Send + Sync + Unpin,
{
    async fn send(&self, message: Message) -> Result<(), std::io::Error> {
        let mut sink = self.sink.lock().await;
        use futures::SinkExt;
        sink.send(message).await
    }

    async fn receive(&self) -> Result<Option<Message>, std::io::Error> {
        let mut stream = self.stream.lock().await;
        use futures::StreamExt;
        stream.next().await.transpose()
    }

    fn local_addr(&self) -> Result<String, std::io::Error> {
        Ok(self.local_addr.clone())
    }

    fn remote_addr(&self) -> Result<String, std::io::Error> {
        Ok(self.remote_addr.clone())
    }

    async fn close(&self) -> Result<(), std::io::Error> {
        // Close the sink
        let mut sink = self.sink.lock().await;
        use futures::SinkExt;
        sink.close().await
    }
}

/// Type alias for a boxed StreamTransport (erases the concrete types)
pub type BoxedStreamTransport = Box<dyn Transport>;

/// Helper function to create a transport from async_read + async_write
/// This is useful for TCP, TLS, and other byte-stream transports
///
/// # Example
/// ```rust
/// let (read, write) = tcp_stream.into_split();
/// let transport = from_async_read_write(read, write, "local", "remote");
/// ```
pub fn from_async_read_write<R, W>(
    reader: R,
    writer: W,
    local_addr: impl Into<String>,
    remote_addr: impl Into<String>,
) -> StreamTransport<
    tokio_util::codec::FramedRead<R, crate::codec::MessageCodec>,
    tokio_util::codec::FramedWrite<W, crate::codec::MessageCodec>,
>
where
    R: tokio::io::AsyncRead + Send + Sync + Unpin + 'static,
    W: tokio::io::AsyncWrite + Send + Sync + Unpin + 'static,
{
    use tokio_util::codec::{FramedRead, FramedWrite};
    
    let codec = crate::codec::MessageCodec::default();
    let stream = FramedRead::new(reader, codec.clone());
    let sink = FramedWrite::new(writer, codec);
    
    StreamTransport::new(stream, sink, local_addr, remote_addr)
}
