//! TCP transport implementation
//!
//! Simplified using StreamTransport - now just a thin wrapper around from_async_read_write

use async_trait::async_trait;
use std::net::SocketAddr;
use std::sync::Arc;
use tokio::net::{TcpListener, TcpStream};
use tracing::{error, info};
use crate::transport::{Transport, from_async_read_write};
use crate::message::Message;
use super::{parse_host_port_args, EndpointListener, SslEndpoint, SslTransport};
use super::{Acceptor, Connector};

/// TCP transport - now just a type alias for Box<dyn Transport>
pub type TcpTransport = Box<dyn Transport>;

/// Create a TcpTransport from a TcpStream
pub fn create_tcp_transport(stream: TcpStream) -> TcpTransport {
    let local_addr = stream.local_addr().ok().map_or("unknown".to_string(), |a| a.to_string());
    let remote_addr = stream.peer_addr().ok().map_or("unknown".to_string(), |a| a.to_string());
    let (read_half, write_half) = stream.into_split();
    
    // Use the new StreamTransport helper - one line!
    Box::new(from_async_read_write(read_half, write_half, local_addr, remote_addr))
}

/// Accept a TCP connection and return a transport
pub async fn accept_tcp_connection(listener: &TcpListener) -> Result<(TcpTransport, SocketAddr), std::io::Error> {
    let (stream, remote_addr) = listener.accept().await?;
    let transport = create_tcp_transport(stream);
    Ok((transport, remote_addr))
}

/// Connect to a TCP address and return a transport
pub async fn connect_tcp(addr: SocketAddr) -> Result<TcpTransport, std::io::Error> {
    let stream = TcpStream::connect(addr).await?;
    Ok(create_tcp_transport(stream))
}

pub async fn create_tcp_listener(addr: SocketAddr) -> Result<TcpListener, std::io::Error> {
    let listener = TcpListener::bind(addr).await?;
    info!("TCP listener bound to {}", addr);
    Ok(listener)
}

// ============================================================================
// TCP Endpoint
// ============================================================================

use crate::endpoint::Endpoint;
use crate::tls_config::TlsConfig;

/// TCP endpoint (supports both plain TCP and TLS/SSL)
#[derive(Debug, Clone)]
pub struct TcpEndpoint {
    pub host: String,
    pub port: u16,
    pub tls: bool,  // true = ssl/tls, false = plain tcp
}

impl std::fmt::Display for TcpEndpoint {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let scheme = if self.tls { "ssl" } else { "tcp" };
        write!(f, "{} -h {} -p {}", scheme, self.host, self.port)
    }
}

impl TcpEndpoint {
    pub fn new(host: &str, port: u16) -> Self {
        Self {
            host: host.to_string(),
            port,
            tls: false,
        }
    }
    
    pub fn with_tls(host: &str, port: u16) -> Self {
        Self {
            host: host.to_string(),
            port,
            tls: true,
        }
    }
}

#[async_trait]
impl Endpoint for TcpEndpoint {
    
    fn protocol(&self) -> &str {
        if self.tls { "ssl" } else { "tcp" }
    }
    
    fn to_string(&self) -> String {
        let scheme = if self.tls { "ssl" } else { "tcp" };
        format!("{} -h {} -p {}", scheme, self.host, self.port)
    }
    
    async fn connect(&self, tls_config: Option<&TlsConfig>) 
        -> Result<Box<dyn Transport>, std::io::Error> 
    {
        if self.tls {
            // Use SSL/TLS connection
            #[cfg(feature = "ssl")]
            {
                let tls_config = tls_config.ok_or_else(|| {
                    std::io::Error::new(std::io::ErrorKind::InvalidInput, "TLS config required for SSL")
                })?;
                
                let addr: SocketAddr = format!("{}:{}", self.host, self.port).parse()
                    .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidInput, e))?;
                
                crate::endpoints::ssl::connect_ssl(addr, tls_config, None).await
            }
            
            #[cfg(not(feature = "ssl"))]
            {
                Err(std::io::Error::new(
                    std::io::ErrorKind::Unsupported,
                    "SSL feature not enabled"
                ))
            }
        } else {
            // Plain TCP connection
            let addr: SocketAddr = format!("{}:{}", self.host, self.port).parse()
                .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidInput, e))?;
            
            connect_tcp(addr).await
        }
    }
    
    async fn create_acceptor(&self, tls_config: Option<&TlsConfig>) 
        -> Result<Box<dyn Acceptor>, std::io::Error> 
    {
        if self.tls {
            // Use SSL acceptor
            #[cfg(feature = "ssl")]
            {
                crate::endpoints::ssl::SslAcceptor::new(&self.host, self.port, tls_config).await
                    .map(|a| Box::new(a) as Box<dyn Acceptor>)
            }
            
            #[cfg(not(feature = "ssl"))]
            {
                Err(std::io::Error::new(
                    std::io::ErrorKind::Unsupported,
                    "SSL feature not enabled"
                ))
            }
        } else {
            // Plain TCP acceptor
            TcpAcceptor::new(&self.host, self.port, false, tls_config).await
                .map(|a| Box::new(a) as Box<dyn Acceptor>)
        }
    }
    
    async fn create_connector(&self) -> Result<Box<dyn Connector>, std::io::Error> {
        Ok(Box::new(TcpConnector::new(&self.host, self.port, self.tls)))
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
// TCP Acceptor
// ============================================================================

/// TCP Acceptor
pub struct TcpAcceptor {
    endpoint: Box<dyn Endpoint>,
    listener: Arc<tokio::sync::RwLock<Option<TcpListener>>>,
    tls_enabled: bool,
    #[allow(dead_code)]
    tls_config: Option<TlsConfig>,
}

impl TcpAcceptor {
    pub async fn new(
        host: &str,
        port: u16,
        tls_enabled: bool,
        tls_config: Option<&TlsConfig>,
    ) -> Result<Self, std::io::Error> {
        let addr = format!("{}:{}", host, port);
        let listener = TcpListener::bind(&addr).await?;
        
        let endpoint = Box::new(TcpEndpoint::new(host, port));
        
        Ok(Self {
            endpoint,
            listener: Arc::new(tokio::sync::RwLock::new(Some(listener))),
            tls_enabled,
            tls_config: tls_config.cloned(),
        })
    }
}

#[async_trait]
impl Acceptor for TcpAcceptor {
    fn endpoint(&self) -> &dyn Endpoint {
        self.endpoint.as_ref()
    }
    
    async fn start(&self) -> Result<(), std::io::Error> {
        Ok(())  // Already started in new()
    }
    
    async fn accept(&self) -> Result<Box<dyn Transport>, std::io::Error> {
        let listener_guard = self.listener.read().await;
        let listener = listener_guard.as_ref()
            .ok_or_else(|| std::io::Error::new(std::io::ErrorKind::NotConnected, "Acceptor not started"))?;
        
        let (stream, _remote_addr) = listener.accept().await?;
        drop(listener_guard);
        
        if self.tls_enabled {
            // Use SSL accept - needs tls_config
            Err(std::io::Error::new(
                std::io::ErrorKind::Unsupported,
                "TLS accept requires SslAcceptor, not TcpAcceptor with tls_enabled"
            ))
        } else {
            // Use simplified function - one line!
            Ok(create_tcp_transport(stream))
        }
    }
    
    fn address(&self) -> String {
        self.endpoint.to_string()
    }
    
    async fn cancel(&self) -> Result<(), std::io::Error> {
        info!("Cancelling TCP acceptor for {}", self.endpoint);
        // Take the listener out, which will close it when dropped
        let mut listener_guard = self.listener.write().await;
        if let Some(listener) = listener_guard.take() {
            // TcpListener will be closed when dropped
            drop(listener);
            info!("TCP listener closed");
        }
        Ok(())
    }
}

// ============================================================================
// TCP Connector
// ============================================================================

/// TCP Connector
pub struct TcpConnector {
    endpoint: Box<dyn Endpoint>,
    host: String,
    port: u16,
    tls_enabled: bool,
}

impl TcpConnector {
    pub fn new(host: &str, port: u16, tls_enabled: bool) -> Self {
        let endpoint = Box::new(TcpEndpoint::new(host, port));
        
        Self {
            endpoint,
            host: host.to_string(),
            port,
            tls_enabled,
        }
    }
}

#[async_trait]
impl Connector for TcpConnector {
    fn endpoint(&self) -> &dyn Endpoint {
        self.endpoint.as_ref()
    }
    
    async fn connect(&self, _tls_config: Option<&TlsConfig>) -> Result<Box<dyn Transport>, std::io::Error> {
        let stream = TcpStream::connect(format!("{}:{}", self.host, self.port)).await?;
        
        if self.tls_enabled {
            Err(std::io::Error::new(
                std::io::ErrorKind::Unsupported,
                "TLS connect not yet implemented"
            ))
        } else {
            // Use simplified function - one line!
            Ok(create_tcp_transport(stream))
        }
    }
    
    fn target_address(&self) -> String {
        format!("{}:{}", self.host, self.port)
    }
}

// ============================================================================
// TCP Endpoint Factory
// ============================================================================

use crate::endpoint::EndpointFactory;
use crate::ObjectAdapter;

/// TCP Endpoint Factory
pub struct TcpEndpointFactory;

impl TcpEndpointFactory {
    pub fn new() -> Box<Self> {
        Box::new(Self)
    }
}

#[async_trait]
impl EndpointFactory for TcpEndpointFactory {    
    fn protocol(&self) -> &str {
        "tcp"
    }
    
    fn create(&self, args: &[String]) -> Result<Box<dyn Endpoint>, String> {
        let args = args.iter().map(|s| s.as_str()).collect::<Vec<_>>();
        let (host, port, path) = parse_host_port_args(&args,  80, true, None)?;
        
        Ok(Box::new(TcpEndpoint::new(&host, port)))
    }
    
    fn read(&self, _data: &[u8]) -> Result<Box<dyn Endpoint>, String> {
        // TODO: Implement deserialization from bytes
        Err("Not implemented".to_string())
    }
    
    fn clone_box(&self) -> Box<dyn EndpointFactory> {
        Box::new(Self)
    }
    
    fn create_ssl(&self, args: &[String]) -> Result<Box<dyn Endpoint>, String> {
        let args = args.iter().map(|s| s.as_str()).collect::<Vec<_>>();
        let (host, port, path) = parse_host_port_args(&args,  80, true, None)?;

        Ok(Box::new(TcpEndpoint::with_tls(&host, port)))
    }
}
