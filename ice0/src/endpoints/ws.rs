//! WebSocket transport implementation
//!
//! Simplified: Type alias + helper functions for WebSocket connections

use async_trait::async_trait;
use futures::{SinkExt, StreamExt};
use std::net::SocketAddr;
use std::sync::Arc;
use tokio::net::TcpStream;
use tokio_tungstenite::{tungstenite::Message as WsMessage, MaybeTlsStream, WebSocketStream};
use tracing::{error, info};

use crate::endpoint::Endpoint;
use crate::tls_config::TlsConfig;
use crate::transport::Transport;

use super::{parse_host_port_args, Acceptor, Connector};

type WsStream = WebSocketStream<MaybeTlsStream<TcpStream>>;

/// WebSocket transport - type alias
pub type WSTransport = Box<dyn Transport>;

/// WebSocket transport implementation (internal)
struct WsTransportImpl {
    sender: tokio::sync::Mutex<futures::stream::SplitSink<WsStream, WsMessage>>,
    receiver: tokio::sync::Mutex<futures::stream::SplitStream<WsStream>>,
    local_addr: SocketAddr,
    remote_addr: SocketAddr,
}

#[async_trait]
impl Transport for WsTransportImpl {
    async fn send(&self, message: crate::message::Message) -> Result<(), std::io::Error> {
        let bytes = bincode::serialize(&message)
            .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))?;

        let mut sender = self.sender.lock().await;
        sender
            .send(WsMessage::Binary(bytes))
            .await
            .map_err(|e| std::io::Error::new(std::io::ErrorKind::BrokenPipe, e))?;
        Ok(())
    }

    async fn receive(&self) -> Result<Option<crate::message::Message>, std::io::Error> {
        let mut receiver = self.receiver.lock().await;

        loop {
            match receiver.next().await {
                Some(Ok(WsMessage::Binary(data))) => {
                    let message = bincode::deserialize(&data)
                        .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))?;
                    return Ok(Some(message));
                }
                Some(Ok(WsMessage::Close(_))) => return Ok(None),
                Some(Ok(_)) => continue, // Ignore text/ping/pong
                Some(Err(e)) => {
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::ConnectionAborted,
                        e,
                    ))
                }
                None => return Ok(None),
            }
        }
    }

    fn local_addr(&self) -> Result<String, std::io::Error> {
        Ok(format!("ws://{}", self.local_addr))
    }

    fn remote_addr(&self) -> Result<String, std::io::Error> {
        Ok(format!("ws://{}", self.remote_addr))
    }

    async fn close(&self) -> Result<(), std::io::Error> {
        let mut sender = self.sender.lock().await;
        sender.send(WsMessage::Close(None)).await.ok();
        sender
            .close()
            .await
            .map_err(|e| std::io::Error::new(std::io::ErrorKind::ConnectionAborted, e))
    }
}

/// Create WS transport from WebSocket stream
fn create_ws_transport(
    ws_stream: WsStream,
    local_addr: SocketAddr,
    remote_addr: SocketAddr,
) -> WSTransport {
    let (write, read) = ws_stream.split();
    Box::new(WsTransportImpl {
        sender: tokio::sync::Mutex::new(write),
        receiver: tokio::sync::Mutex::new(read),
        local_addr,
        remote_addr,
    })
}

/// Connect to WebSocket server
pub async fn connect_ws(
    url: &str,
    _tls_config: Option<&TlsConfig>,
) -> Result<WSTransport, std::io::Error> {
    use tokio_tungstenite::{connect_async, tungstenite::client::IntoClientRequest};

    let request = url.into_client_request().map_err(|e| {
        std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            format!("Invalid URL: {}", e),
        )
    })?;

    let (ws_stream, _response) = connect_async(request).await.map_err(|e| {
        std::io::Error::new(
            std::io::ErrorKind::ConnectionRefused,
            format!("WebSocket connection failed: {}", e),
        )
    })?;

    info!("WebSocket connected to {}", url);

    Ok(create_ws_transport(
        ws_stream,
        "0.0.0.0:0".parse().unwrap(),
        "0.0.0.0:0".parse().unwrap(),
    ))
}

/// Accept WebSocket connection (server side)
pub async fn accept_ws(tcp_stream: TcpStream) -> Result<(WSTransport, SocketAddr), std::io::Error> {
    use tokio_tungstenite::accept_async;

    let local_addr = tcp_stream.local_addr()?;
    let remote_addr = tcp_stream.peer_addr()?;

    info!(
        "Upgrading TCP connection to WebSocket: {} -> {}",
        remote_addr, local_addr
    );

    let maybe_tls_stream = MaybeTlsStream::Plain(tcp_stream);
    let ws_stream = accept_async(maybe_tls_stream).await.map_err(|e| {
        error!("WebSocket upgrade failed: {}", e);
        std::io::Error::new(
            std::io::ErrorKind::ConnectionAborted,
            format!("WebSocket upgrade failed: {}", e),
        )
    })?;

    info!("WebSocket connection established");

    let transport = create_ws_transport(ws_stream, local_addr, remote_addr);
    Ok((transport, remote_addr))
}

// ============================================================================
// WebSocket Endpoint
// ============================================================================

use serde::{Deserialize, Serialize};

/// WebSocket Endpoint
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WSEndpoint {
    pub host: String,
    pub port: u16,
    pub path: String,
}

impl std::fmt::Display for WSEndpoint {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "ws -h {} -p {} --path {}",
            self.host, self.port, self.path
        )
    }
}

impl WSEndpoint {
    pub fn new(host: &str, port: u16, path: &str) -> Self {
        Self {
            host: host.to_string(),
            port,
            path: path.to_string(),
        }
    }
}

#[async_trait]
impl Endpoint for WSEndpoint {
    fn protocol(&self) -> &str {
        "ws"
    }

    fn to_string(&self) -> String {
        format!("ws -h {} -p {} --path {}", self.host, self.port, self.path)
    }

    async fn connect(
        &self,
        _tls_config: Option<&TlsConfig>,
    ) -> Result<Box<dyn Transport>, std::io::Error> {
        let url = format!("ws://{}:{}{}", self.host, self.port, self.path);
        connect_ws(&url, None).await
    }

    async fn create_acceptor(
        &self,
        _tls_config: Option<&TlsConfig>,
    ) -> Result<Box<dyn Acceptor>, std::io::Error> {
        WSAcceptor::new(&self.host, self.port, &self.path)
            .await
            .map(|a| Box::new(a) as Box<dyn Acceptor>)
    }

    async fn create_connector(&self) -> Result<Box<dyn Connector>, std::io::Error> {
        Ok(Box::new(WSConnector::new(
            &self.host, self.port, &self.path,
        )))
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
        let path_bytes = self.path.as_bytes();
        data.extend_from_slice(&(path_bytes.len() as u16).to_be_bytes());
        data.extend_from_slice(path_bytes);
        Ok(data)
    }
}

// ============================================================================
// WebSocket Acceptor
// ============================================================================

/// WebSocket Acceptor
pub struct WSAcceptor {
    endpoint: Box<dyn Endpoint>,
    listener: Arc<tokio::sync::RwLock<Option<tokio::net::TcpListener>>>,
    path: String,
}

impl WSAcceptor {
    pub async fn new(host: &str, port: u16, path: &str) -> Result<Self, std::io::Error> {
        let addr = format!("{}:{}", host, port);
        let listener = tokio::net::TcpListener::bind(&addr).await?;

        let endpoint = Box::new(WSEndpoint::new(host, port, path));

        Ok(Self {
            endpoint,
            listener: Arc::new(tokio::sync::RwLock::new(Some(listener))),
            path: path.to_string(),
        })
    }
}

#[async_trait]
impl Acceptor for WSAcceptor {
    fn endpoint(&self) -> &dyn Endpoint {
        self.endpoint.as_ref()
    }

    async fn start(&self) -> Result<(), std::io::Error> {
        Ok(())
    }

    async fn accept(&self) -> Result<Box<dyn Transport>, std::io::Error> {
        let listener_guard = self.listener.read().await;
        let listener = listener_guard.as_ref().ok_or_else(|| {
            std::io::Error::new(std::io::ErrorKind::NotConnected, "Acceptor not started")
        })?;

        let (stream, _) = listener.accept().await?;
        drop(listener_guard);

        let (transport, _) = accept_ws(stream).await?;
        Ok(transport)
    }

    fn address(&self) -> String {
        self.endpoint.to_string()
    }

    async fn cancel(&self) -> Result<(), std::io::Error> {
        info!("Cancelling WS acceptor for {}", self.endpoint);
        let mut listener_guard = self.listener.write().await;
        if let Some(listener) = listener_guard.take() {
            drop(listener);
            info!("WS listener closed");
        }
        Ok(())
    }
}

// ============================================================================
// WebSocket Connector
// ============================================================================

/// WebSocket Connector
pub struct WSConnector {
    endpoint: Box<dyn Endpoint>,
    host: String,
    port: u16,
    path: String,
}

impl WSConnector {
    pub fn new(host: &str, port: u16, path: &str) -> Self {
        let endpoint = Box::new(WSEndpoint::new(host, port, path));

        Self {
            endpoint,
            host: host.to_string(),
            port,
            path: path.to_string(),
        }
    }
}

#[async_trait]
impl Connector for WSConnector {
    fn endpoint(&self) -> &dyn Endpoint {
        self.endpoint.as_ref()
    }

    async fn connect(
        &self,
        _tls_config: Option<&TlsConfig>,
    ) -> Result<Box<dyn Transport>, std::io::Error> {
        let url = format!("ws://{}:{}{}", self.host, self.port, self.path);
        connect_ws(&url, None).await
    }

    fn target_address(&self) -> String {
        format!("{}:{}{}", self.host, self.port, self.path)
    }
}

// ============================================================================
// WebSocket Endpoint Factory
// ============================================================================

use crate::endpoint::EndpointFactory;

/// WebSocket Endpoint Factory
pub struct WSEndpointFactory;

impl WSEndpointFactory {
    pub fn new() -> Box<Self> {
        Box::new(Self)
    }
}

#[async_trait]
impl EndpointFactory for WSEndpointFactory {
    fn protocol(&self) -> &str {
        "ws"
    }

    fn create(&self, args: &[String]) -> Result<Box<dyn Endpoint>, String> {
        let args = args.iter().map(|s| s.as_str()).collect::<Vec<_>>();
        if let Ok((host, port, Some(path))) = parse_host_port_args(&args, 80, true, None) {
            Ok(Box::new(WSEndpoint::new(&host, port, &path)))
        } else {
            Err("Invalid arguments for WebSocket endpoint".to_string())
        }
    }

    fn read(&self, _data: &[u8]) -> Result<Box<dyn Endpoint>, String> {
        Err("WebSocket endpoint deserialization not implemented".to_string())
    }

    fn clone_box(&self) -> Box<dyn EndpointFactory> {
        Box::new(Self)
    }
}
