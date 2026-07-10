//! HTTP/2 transport implementation
//!
//! Simplified: HTTP/2 is essentially TCP with HTTP/2 framing - uses from_async_read_write

use async_trait::async_trait;
use std::net::SocketAddr;
use std::sync::Arc;
use tokio::net::TcpStream;
use tracing::{error, info};

use crate::endpoint::{Endpoint, EndpointFactory};
use crate::endpoints::ws::WSEndpoint;
use crate::tls_config::TlsConfig;
use crate::transport::{from_async_read_write, Transport};

use super::{parse_host_port_args, Acceptor, Connector};

/// HTTP/2 transport - type alias
pub type Http2Transport = Box<dyn Transport>;

/// Create HTTP/2 transport from TCP stream
pub fn create_http2_transport(stream: TcpStream) -> Http2Transport {
    let local_addr = stream
        .local_addr()
        .ok()
        .map_or("unknown".to_string(), |a| a.to_string());
    let remote_addr = stream
        .peer_addr()
        .ok()
        .map_or("unknown".to_string(), |a| a.to_string());
    let (read, write) = stream.into_split();

    Box::new(from_async_read_write(read, write, local_addr, remote_addr))
}

/// Connect to HTTP/2 server
pub async fn connect_http2(addr: SocketAddr) -> Result<Http2Transport, std::io::Error> {
    let stream = TcpStream::connect(addr).await?;
    info!("HTTP/2 connected to {}", addr);
    Ok(create_http2_transport(stream))
}

/// Accept HTTP/2 connection (server side)
pub async fn accept_http2(
    stream: TcpStream,
) -> Result<(Http2Transport, SocketAddr), std::io::Error> {
    let remote_addr = stream.peer_addr()?;
    let transport = create_http2_transport(stream);
    Ok((transport, remote_addr))
}

/// HTTP/2 Acceptor
pub struct Http2Acceptor {
    endpoint: Http2Endpoint,
    listener: Option<tokio::net::TcpListener>,
    local_addr: SocketAddr,
    cancelled: Arc<std::sync::atomic::AtomicBool>,
}

#[async_trait]
impl Acceptor for Http2Acceptor {
    fn endpoint(&self) -> &dyn Endpoint {
        &self.endpoint
    }

    async fn start(&self) -> Result<(), std::io::Error> {
        // Listener is already created in create_acceptor
        Ok(())
    }

    async fn accept(&self) -> Result<Box<dyn Transport>, std::io::Error> {
        if let Some(listener) = &self.listener {
            loop {
                if self.cancelled.load(std::sync::atomic::Ordering::SeqCst) {
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::Other,
                        "Acceptor cancelled",
                    ));
                }

                match listener.accept().await {
                    Ok((stream, remote_addr)) => {
                        info!("HTTP/2 connection accepted from {}", remote_addr);
                        let (transport, _) = accept_http2(stream).await?;
                        return Ok(transport);
                    }
                    Err(e) => {
                        if self.cancelled.load(std::sync::atomic::Ordering::SeqCst) {
                            return Err(e);
                        }
                        // Log and retry
                        error!("HTTP/2 accept error: {}", e);
                        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
                    }
                }
            }
        } else {
            Err(std::io::Error::new(
                std::io::ErrorKind::NotConnected,
                "Listener not started",
            ))
        }
    }

    fn address(&self) -> String {
        format!("http2://{}", self.local_addr)
    }

    async fn cancel(&self) -> Result<(), std::io::Error> {
        self.cancelled
            .store(true, std::sync::atomic::Ordering::SeqCst);
        Ok(())
    }
}

/// HTTP/2 Connector
pub struct Http2Connector {
    endpoint: Http2Endpoint,
}

#[async_trait]
impl Connector for Http2Connector {
    fn endpoint(&self) -> &dyn Endpoint {
        &self.endpoint
    }

    async fn connect(
        &self,
        _tls_config: Option<&TlsConfig>,
    ) -> Result<Box<dyn Transport>, std::io::Error> {
        let addr = format!("{}:{}", self.endpoint.host, self.endpoint.port);
        let socket_addr: SocketAddr = addr.parse().map_err(|e| {
            std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                format!("Invalid address: {}", e),
            )
        })?;

        info!("HTTP/2 connecting to {}", socket_addr);
        connect_http2(socket_addr).await
    }

    fn target_address(&self) -> String {
        format!("{}:{}", self.endpoint.host, self.endpoint.port)
    }
}

/// HTTP/2 Endpoint
#[derive(Debug, Clone)]
pub struct Http2Endpoint {
    pub host: String,
    pub port: u16,
    pub tls: bool, // h2 (true) or h2c (false)
}

impl std::fmt::Display for Http2Endpoint {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let scheme = if self.tls { "http2" } else { "http2c" };
        write!(f, "{} -h {} -p {}", scheme, self.host, self.port)
    }
}

impl Http2Endpoint {
    pub fn new(host: &str, port: u16, tls: bool) -> Self {
        Self {
            host: host.to_string(),
            port,
            tls,
        }
    }
}

#[async_trait]
impl Endpoint for Http2Endpoint {
    fn protocol(&self) -> &str {
        if self.tls {
            "h2"
        } else {
            "h2c"
        }
    }

    fn to_string(&self) -> String {
        if self.tls {
            format!("h2 -h {} -p {}", self.host, self.port)
        } else {
            format!("h2c -h {} -p {}", self.host, self.port)
        }
    }

    async fn connect(
        &self,
        _tls_config: Option<&TlsConfig>,
    ) -> Result<Box<dyn Transport>, std::io::Error> {
        let addr = format!("{}:{}", self.host, self.port);
        let socket_addr: SocketAddr = addr.parse().map_err(|e| {
            std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                format!("Invalid address: {}", e),
            )
        })?;

        info!("HTTP/2 connecting to {}:{}", self.host, self.port);
        connect_http2(socket_addr).await
    }

    async fn create_acceptor(
        &self,
        _tls_config: Option<&TlsConfig>,
    ) -> Result<Box<dyn Acceptor>, std::io::Error> {
        let addr = format!("{}:{}", self.host, self.port);
        let listener = tokio::net::TcpListener::bind(&addr).await?;
        let local_addr = listener.local_addr()?;

        info!("HTTP/2 listening on {}:{}", self.host, self.port);
        Ok(Box::new(Http2Acceptor {
            endpoint: self.clone(),
            listener: Some(listener),
            local_addr,
            cancelled: Arc::new(std::sync::atomic::AtomicBool::new(false)),
        }))
    }

    async fn create_connector(&self) -> Result<Box<dyn Connector>, std::io::Error> {
        Ok(Box::new(Http2Connector {
            endpoint: self.clone(),
        }))
    }

    fn clone_box(&self) -> Box<dyn Endpoint> {
        Box::new(self.clone())
    }

    fn serialize(&self) -> Result<Vec<u8>, std::io::Error> {
        let mut data = Vec::new();
        data.extend_from_slice(&(self.host.len() as u32).to_le_bytes());
        data.extend_from_slice(self.host.as_bytes());
        data.extend_from_slice(&self.port.to_le_bytes());
        data.push(if self.tls { 1 } else { 0 });
        Ok(data)
    }
}

/// HTTP/2 Endpoint Factory
pub struct Http2EndpointFactory {
    ssl: bool,
}

impl Http2EndpointFactory {
    pub fn new(ssl: bool) -> Box<Self> {
        Box::new(Self { ssl })
    }
}

#[async_trait]
impl EndpointFactory for Http2EndpointFactory {
    fn protocol(&self) -> &str {
        "h2"
    }

    fn create(&self, args: &[String]) -> Result<Box<dyn Endpoint>, String> {
        let args = args.iter().map(|s| s.as_str()).collect::<Vec<_>>();
        if let Ok((host, port, path)) = parse_host_port_args(&args, 80, false, None) {
            Ok(Box::new(Http2Endpoint::new(&host, port, self.ssl)))
        } else {
            Err("Invalid arguments for http2 endpoint".to_string())
        }
    }

    fn read(&self, data: &[u8]) -> Result<Box<dyn Endpoint>, String> {
        if data.len() < 7 {
            return Err("Invalid HTTP/2 endpoint data".to_string());
        }

        let host_len = u32::from_le_bytes([data[0], data[1], data[2], data[3]]) as usize;
        if data.len() < 6 + host_len {
            return Err("Invalid HTTP/2 endpoint data".to_string());
        }

        let host = String::from_utf8(data[6..6 + host_len].to_vec())
            .map_err(|e| format!("Invalid host string: {}", e))?;

        let port_offset = 6 + host_len;
        if data.len() < port_offset + 3 {
            return Err("Invalid HTTP/2 endpoint data".to_string());
        }

        let port = u16::from_le_bytes([data[port_offset], data[port_offset + 1]]);
        let tls = data[port_offset + 2] != 0;

        Ok(Box::new(Http2Endpoint::new(&host, port, tls)))
    }

    fn clone_box(&self) -> Box<dyn EndpointFactory> {
        Box::new(Self{  ssl: self.ssl})
    }
}
