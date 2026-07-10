//! UDP transport implementation
//!
//! UDP is a connectionless protocol, so the implementation uses a "virtual connection" pattern:
//! - Server binds to a port and receives datagrams from any client
//! - Client sends to a specific server address
//! - Each client-server pair uses a dedicated UdpTransport instance

use async_trait::async_trait;
use std::net::SocketAddr;
use std::sync::Arc;
use tokio::net::UdpSocket;
use tracing::{debug, error, info};

use super::{parse_host_port_args, Acceptor, Connector};
use crate::endpoint::Endpoint;
use crate::message::Message;
use crate::tls_config::TlsConfig;
use crate::{IpcEndpoint, Transport};

/// UDP transport implementation
pub struct UdpTransport {
    socket: Arc<UdpSocket>, // Arc for sharing, no Mutex needed
    peer_addr: Option<SocketAddr>,
    local_addr: SocketAddr,
    pending_message: std::sync::Mutex<Option<Vec<u8>>>,
}

impl UdpTransport {
    pub fn new(socket: UdpSocket, peer_addr: Option<SocketAddr>) -> Result<Self, std::io::Error> {
        let local_addr = socket.local_addr()?;
        Ok(Self {
            socket: Arc::new(socket),
            peer_addr,
            local_addr,
            pending_message: std::sync::Mutex::new(None),
        })
    }

    /// Create transport that shares socket with acceptor
    pub fn from_acceptor(
        socket: Arc<UdpSocket>,
        peer_addr: SocketAddr,
        pending: Vec<u8>,
    ) -> Result<Self, std::io::Error> {
        let local_addr = socket.local_addr()?;
        Ok(Self {
            socket,
            peer_addr: Some(peer_addr),
            local_addr,
            pending_message: std::sync::Mutex::new(Some(pending)),
        })
    }

    pub async fn bind(addr: SocketAddr) -> Result<Self, std::io::Error> {
        let socket = UdpSocket::bind(addr).await?;
        Self::new(socket, None)
    }

    pub async fn connect(peer_addr: SocketAddr) -> Result<Self, std::io::Error> {
        // Bind to any available port
        let socket = UdpSocket::bind("0.0.0.0:0").await?;
        socket.connect(peer_addr).await?;
        Self::new(socket, Some(peer_addr))
    }

    pub async fn send_to(
        &self,
        message: Message,
        target: SocketAddr,
    ) -> Result<(), std::io::Error> {
        let bytes = message.to_bytes().map_err(|e| {
            std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!("Serialization error: {}", e),
            )
        })?;
        let result = self.socket.send_to(&bytes, target).await?;
        debug!("UDP send_to: sent {} bytes", result);
        Ok(())
    }

    pub async fn receive_from(&self) -> Result<(Message, SocketAddr), std::io::Error> {
        let mut buf = vec![0u8; 65536];
        let (len, peer_addr) = self.socket.recv_from(&mut buf).await?;
        debug!(
            "UDP receive_from: received {} bytes from {}",
            len, peer_addr
        );
        let message = Message::from_bytes(&buf[..len]).map_err(|e| {
            std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!("Deserialization error: {}", e),
            )
        })?;
        Ok((message, peer_addr))
    }
}

#[async_trait]
impl Transport for UdpTransport {
    async fn send(&self, message: Message) -> Result<(), std::io::Error> {
        if let Some(peer) = self.peer_addr {
            let result = self.send_to(message, peer).await;
            result
        } else {
            Err(std::io::Error::new(
                std::io::ErrorKind::NotConnected,
                "No peer address set",
            ))
        }
    }

    async fn receive(&self) -> Result<Option<Message>, std::io::Error> {
        // Check if we have a pending message from acceptor
        if let Some(pending_bytes) = self.pending_message.lock().unwrap().take() {
            let message = Message::from_bytes(&pending_bytes).map_err(|e| {
                std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    format!("Deserialization error: {}", e),
                )
            })?;
            return Ok(Some(message));
        }

        // Otherwise, receive from socket
        let (message, _) = self.receive_from().await?;
        debug!("UDP transport: received message from socket");
        Ok(Some(message))
    }

    fn local_addr(&self) -> Result<String, std::io::Error> {
        Ok(format!("udp://{}", self.local_addr))
    }

    fn remote_addr(&self) -> Result<String, std::io::Error> {
        self.peer_addr
            .map(|addr| format!("udp://{}", addr))
            .ok_or_else(|| {
                std::io::Error::new(std::io::ErrorKind::NotConnected, "No remote address")
            })
    }

    async fn close(&self) -> Result<(), std::io::Error> {
        Ok(())
    }
}

// ============================================================================
// UDP Virtual Transport (for server-side)
// ============================================================================

/// A virtual transport for UDP server-side
///
/// UDP is connectionless, so we don't create real per-client transports.
/// Instead, we create a "virtual" transport that:
/// 1. Holds the first received message (as pending)
/// 2. Uses the shared acceptor socket to send responses
/// 3. Does NOT support receiving more messages (server handles all receiving)
pub struct UdpVirtualTransport {
    socket: Arc<UdpSocket>,
    peer_addr: SocketAddr,
    pending_message: std::sync::Mutex<Option<Message>>,
}

impl UdpVirtualTransport {
    pub fn new(
        socket: Arc<UdpSocket>,
        peer_addr: SocketAddr,
        first_message: Message,
    ) -> Result<Self, std::io::Error> {
        Ok(Self {
            socket,
            peer_addr,
            pending_message: std::sync::Mutex::new(Some(first_message)),
        })
    }
}

#[async_trait]
impl Transport for UdpVirtualTransport {
    async fn send(&self, message: Message) -> Result<(), std::io::Error> {
        let bytes = message.to_bytes().map_err(|e| {
            std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!("Serialization error: {}", e),
            )
        })?;
        let _ = self.socket.send_to(&bytes, self.peer_addr).await?;
        Ok(())
    }

    async fn receive(&self) -> Result<Option<Message>, std::io::Error> {
        // Return the pending message (first datagram)
        if let Some(message) = self.pending_message.lock().unwrap().take() {
            return Ok(Some(message));
        }

        Ok(None)
    }

    fn local_addr(&self) -> Result<String, std::io::Error> {
        Ok(format!("udp://{}", self.socket.local_addr()?))
    }

    fn remote_addr(&self) -> Result<String, std::io::Error> {
        Ok(format!("udp://{}", self.peer_addr))
    }

    async fn close(&self) -> Result<(), std::io::Error> {
        Ok(())
    }
}

// ============================================================================
// UDP Endpoint
// ============================================================================

/// UDP endpoint
#[derive(Debug, Clone)]
pub struct UdpEndpoint {
    pub host: String,
    pub port: u16,
}

impl std::fmt::Display for UdpEndpoint {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "udp -h {} -p {}", self.host, self.port)
    }
}

impl UdpEndpoint {
    pub fn new(host: &str, port: u16) -> Self {
        Self {
            host: host.to_string(),
            port,
        }
    }
}

#[async_trait]
impl Endpoint for UdpEndpoint {
    fn protocol(&self) -> &str {
        "udp"
    }

    fn to_string(&self) -> String {
        format!("udp -h {} -p {}", self.host, self.port)
    }

    async fn connect(
        &self,
        _tls_config: Option<&TlsConfig>,
    ) -> Result<Box<dyn Transport>, std::io::Error> {
        let connector = UdpConnector::new(&self.host, self.port);
        connector.connect(None).await
    }

    async fn create_acceptor(
        &self,
        tls_config: Option<&TlsConfig>,
    ) -> Result<Box<dyn Acceptor>, std::io::Error> {
        UdpAcceptor::new(&self.host, self.port, tls_config)
            .await
            .map(|a| Box::new(a) as Box<dyn Acceptor>)
    }

    async fn create_connector(&self) -> Result<Box<dyn Connector>, std::io::Error> {
        Ok(Box::new(UdpConnector::new(&self.host, self.port)))
    }

    fn clone_box(&self) -> Box<dyn Endpoint> {
        Box::new(self.clone())
    }

    fn serialize(&self) -> Result<Vec<u8>, std::io::Error> {
        let mut data = Vec::new();
        data.extend_from_slice(&self.protocol().as_bytes());
        let host_bytes = self.host.as_bytes();
        data.extend_from_slice(&(host_bytes.len() as u16).to_be_bytes());
        data.extend_from_slice(host_bytes);
        data.extend_from_slice(&self.port.to_be_bytes());
        Ok(data)
    }
}

// ============================================================================
// UDP Acceptor
// ============================================================================

/// UDP Acceptor
///
/// For UDP, "accepting" means waiting for the first datagram from a client
/// and creating a transport bound to that client's address.
pub struct UdpAcceptor {
    endpoint: Box<dyn Endpoint>,
    socket: Arc<UdpSocket>, // Arc for sharing with transports
    tls_enabled: bool,
    #[allow(dead_code)]
    tls_config: Option<TlsConfig>,
}

impl UdpAcceptor {
    pub async fn new(
        host: &str,
        port: u16,
        tls_config: Option<&TlsConfig>,
    ) -> Result<Self, std::io::Error> {
        let addr = format!("{}:{}", host, port);
        let socket = UdpSocket::bind(&addr).await?;
        info!(
            "UDP acceptor: bound to {}, local addr={}",
            addr,
            socket.local_addr()?
        );

        let endpoint = Box::new(UdpEndpoint::new(host, port));

        info!("UDP listener bound to {}", addr);

        Ok(Self {
            endpoint,
            socket: Arc::new(socket),
            tls_enabled: false, // UDP doesn't support TLS directly
            tls_config: tls_config.cloned(),
        })
    }
}

#[async_trait]
impl Acceptor for UdpAcceptor {
    fn endpoint(&self) -> &dyn Endpoint {
        self.endpoint.as_ref()
    }

    async fn start(&self) -> Result<(), std::io::Error> {
        Ok(()) // Already started in new()
    }

    async fn accept(&self) -> Result<Box<dyn Transport>, std::io::Error> {
        // UDP is connectionless - we don't create per-client transports
        // Instead, we return a "virtual" transport that represents this client
        // The actual receiving is done by the acceptor loop
        let mut buf = vec![0u8; 65536];
        let (len, client_addr) = self.socket.recv_from(&mut buf).await?;
        debug!(
            "UDP acceptor: received first datagram from {} ({} bytes)",
            client_addr, len
        );

        // Parse the message
        let message = Message::from_bytes(&buf[..len]).map_err(|e| {
            std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!("Deserialization error: {}", e),
            )
        })?;

        // Return a virtual transport that holds the first message
        // The adapter will handle dispatching and sending response back
        let transport = UdpVirtualTransport::new(self.socket.clone(), client_addr, message)?;

        Ok(Box::new(transport))
    }

    fn address(&self) -> String {
        self.endpoint.to_string()
    }

    async fn cancel(&self) -> Result<(), std::io::Error> {
        Ok(()) // Socket will be dropped
    }
}

// ============================================================================
// UDP Connector
// ============================================================================

/// UDP Connector
pub struct UdpConnector {
    endpoint: Box<dyn Endpoint>,
    host: String,
    port: u16,
}

impl UdpConnector {
    pub fn new(host: &str, port: u16) -> Self {
        let endpoint = Box::new(UdpEndpoint::new(host, port));

        Self {
            endpoint,
            host: host.to_string(),
            port,
        }
    }
}

#[async_trait]
impl Connector for UdpConnector {
    fn endpoint(&self) -> &dyn Endpoint {
        self.endpoint.as_ref()
    }

    async fn connect(
        &self,
        _tls_config: Option<&TlsConfig>,
    ) -> Result<Box<dyn Transport>, std::io::Error> {
        let addr = format!("{}:{}", self.host, self.port);
        debug!("UDP connector: connecting to {}", addr);
        let target_addr: SocketAddr = addr
            .parse()
            .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidInput, e))?;

        let transport = UdpTransport::connect(target_addr).await?;
        debug!(
            "UDP connector: connected, local addr={}",
            transport.local_addr
        );
        Ok(Box::new(transport))
    }

    fn target_address(&self) -> String {
        format!("{}:{}", self.host, self.port)
    }
}

// ============================================================================
// UDP Endpoint Factory
// ============================================================================

use crate::endpoint::EndpointFactory;
use crate::ObjectAdapter;

/// UDP Endpoint Factory
pub struct UdpEndpointFactory;

impl UdpEndpointFactory {
    pub fn new() -> Box<Self> {
        Box::new(Self)
    }
}

#[async_trait]
impl EndpointFactory for UdpEndpointFactory {
    fn protocol(&self) -> &str {
        "udp"
    }

    fn create(&self, args: &[String]) -> Result<Box<dyn Endpoint>, String> {
        let args = args.iter().map(|s| s.as_str()).collect::<Vec<_>>();
        if let Ok((host, port, path)) = parse_host_port_args(&args, 80, false, None) {
            Ok(Box::new(UdpEndpoint::new(&host, port)))
        } else {
            Err("Invalid arguments for ipc endpoint".to_string())
        }
    }

    fn read(&self, _data: &[u8]) -> Result<Box<dyn Endpoint>, String> {
        Err("Not implemented".to_string())
    }

    fn clone_box(&self) -> Box<dyn EndpointFactory> {
        Box::new(Self)
    }
}
