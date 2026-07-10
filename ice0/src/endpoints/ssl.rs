//! SSL/TLS transport implementation
//!
//! Simplified: SSL is just TCP + TLS handshake + StreamTransport

use async_trait::async_trait;
use std::net::SocketAddr;
use std::sync::Arc;
use tokio::net::TcpStream;
use tokio_util::codec::{FramedRead, FramedWrite};
use tracing::info;

use super::{Acceptor, Connector};
use crate::transport::Transport;
use crate::tls_config::TlsConfig;
use crate::codec::MessageCodec;
use crate::endpoint::Endpoint;
use serde::{Serialize, Deserialize};

/// SSL/TLS transport - type alias (same as TCP but with TLS stream)
pub type SslTransport = Box<dyn Transport>;

/// Create SSL transport from TLS stream
pub fn create_ssl_transport(
    tls_stream: tokio_rustls::TlsStream<TcpStream>,
    local_addr: SocketAddr,
    remote_addr: SocketAddr,
) -> SslTransport {
    let (read_half, write_half) = tokio::io::split(tls_stream);
    
    let codec = MessageCodec::default();
    let stream = FramedRead::new(read_half, codec.clone());
    let sink = FramedWrite::new(write_half, codec);
    
    Box::new(crate::transport::StreamTransport::new(
        stream,
        sink,
        format!("ssl://{}", local_addr),
        format!("ssl://{}", remote_addr),
    ))
}

/// Connect to SSL server (client side)
pub async fn connect_ssl(
    addr: SocketAddr,
    tls_config: &TlsConfig,
    server_name: Option<&str>,
) -> Result<SslTransport, std::io::Error> {
    // Connect TCP
    let tcp_stream = TcpStream::connect(addr).await?;
    let local_addr = tcp_stream.local_addr()?;
    let remote_addr = tcp_stream.peer_addr()?;

    // Create TLS connector
    let connector = tls_config.client_connector()?;
    
    // Perform TLS handshake
    let server_name = server_name
        .map(|s| s.to_string())
        .or_else(|| tls_config.server_name.clone())
        .unwrap_or_else(|| "localhost".to_string());
    
    let server_name: rustls::pki_types::ServerName<'static> = 
        server_name.try_into()
            .map_err(|_| std::io::Error::new(std::io::ErrorKind::InvalidInput, "Invalid server name"))?;

    let tls_stream = connector.connect(server_name, tcp_stream).await?;

    Ok(create_ssl_transport(
        tokio_rustls::TlsStream::Client(tls_stream),
        local_addr,
        remote_addr,
    ))
}

/// Accept SSL connection from TCP stream (server side)
pub async fn accept_ssl(
    tcp_stream: TcpStream,
    tls_acceptor: &tokio_rustls::TlsAcceptor,
) -> Result<(SslTransport, SocketAddr), std::io::Error> {
    let local_addr = tcp_stream.local_addr()?;
    let remote_addr = tcp_stream.peer_addr()?;

    // Perform TLS handshake
    let tls_stream = tls_acceptor.accept(tcp_stream).await?;

    let transport = create_ssl_transport(
        tokio_rustls::TlsStream::Server(tls_stream),
        local_addr,
        remote_addr,
    );
    
    Ok((transport, remote_addr))
}

/// SSL Endpoint - now an alias for TcpEndpoint with TLS enabled
/// This maintains backward compatibility while merging SSL into TCP
pub type SslEndpoint = crate::endpoints::tcp::TcpEndpoint;

/// Create an SSL endpoint (backward compatibility)
pub fn create_ssl_endpoint(host: &str, port: u16) -> SslEndpoint {
    crate::endpoints::tcp::TcpEndpoint::with_tls(host, port)
}

// SslEndpoint is now a type alias for TcpEndpoint, no need for separate impl

// ============================================================================
// SSL Acceptor
// ============================================================================

/// SSL Acceptor - handles TLS handshake on TCP connections
pub struct SslAcceptor {
    endpoint: Box<dyn Endpoint>,
    listener: Arc<tokio::sync::RwLock<Option<tokio::net::TcpListener>>>,
    tls_acceptor: Arc<tokio_rustls::TlsAcceptor>,
}

impl SslAcceptor {
    pub async fn new(
        host: &str,
        port: u16,
        tls_config: Option<&TlsConfig>,
    ) -> Result<Self, std::io::Error> {
        let addr = format!("{}:{}", host, port);
        let listener = tokio::net::TcpListener::bind(&addr).await?;
        
        let endpoint = Box::new(create_ssl_endpoint(host, port));
        
        let tls_config = tls_config.ok_or_else(|| {
            std::io::Error::new(std::io::ErrorKind::InvalidInput, "TLS config required for SSL")
        })?;
        
        let tls_acceptor = Arc::new(tls_config.server_acceptor()?);
        
        Ok(Self {
            endpoint,
            listener: Arc::new(tokio::sync::RwLock::new(Some(listener))),
            tls_acceptor,
        })
    }
}

#[async_trait]
impl Acceptor for SslAcceptor {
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
        
        let (stream, _) = listener.accept().await?;
        drop(listener_guard);
        
        // Perform TLS handshake and create transport
        let (transport, _) = accept_ssl(stream, &self.tls_acceptor).await?;
        Ok(transport)
    }
    
    fn address(&self) -> String {
        self.endpoint.to_string()
    }
    
    async fn cancel(&self) -> Result<(), std::io::Error> {
        info!("Cancelling SSL acceptor for {}", self.endpoint);
        let mut listener_guard = self.listener.write().await;
        if let Some(listener) = listener_guard.take() {
            drop(listener);
            info!("SSL listener closed");
        }
        Ok(())
    }
}

// ============================================================================
// SSL Connector
// ============================================================================

/// SSL Connector - performs TLS handshake on TCP connection
pub struct SslConnector {
    endpoint: Box<dyn Endpoint>,
    host: String,
    port: u16,
    tls_config: TlsConfig,
}

impl SslConnector {
    pub fn new(host: &str, port: u16, tls_config: &TlsConfig) -> Self {
        let endpoint = Box::new(create_ssl_endpoint(host, port));
        
        Self {
            endpoint,
            host: host.to_string(),
            port,
            tls_config: tls_config.clone(),
        }
    }
}

#[async_trait]
impl Connector for SslConnector {
    fn endpoint(&self) -> &dyn Endpoint {
        self.endpoint.as_ref()
    }
    
    async fn connect(&self, _tls_config: Option<&TlsConfig>) -> Result<Box<dyn Transport>, std::io::Error> {
        let addr = format!("{}:{}", self.host, self.port);
        let addr: SocketAddr = addr.parse()
            .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidInput, e))?;
        
        // Use simplified connect_ssl function
        connect_ssl(addr, &self.tls_config, None).await
    }
    
    fn target_address(&self) -> String {
        format!("{}:{}", self.host, self.port)
    }
}

// ============================================================================
// SSL Endpoint Factory
// ============================================================================

use crate::endpoint::EndpointFactory;

/// SSL Endpoint Factory
// SSL Endpoint Factory - alias for TcpEndpointFactory
// Users can use TcpEndpointFactory::create_ssl() directly
pub type SslEndpointFactory = crate::endpoints::tcp::TcpEndpointFactory;
