//! HTTP/3 (QUIC) transport implementation
//!
//! Uses QUIC protocol for low-latency, multiplexed connections
//! Note: QUIC requires TLS configuration

use super::{parse_host_port_args, Acceptor, Connector};
use async_trait::async_trait;
use futures::io::{AsyncReadExt, AsyncWriteExt};
use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::pki_types::{CertificateDer, ServerName, UnixTime};
use rustls::DigitallySignedStruct;
use std::net::SocketAddr;
use std::sync::Arc;
use tracing::info;

use crate::message::Message;
use crate::tls_config::TlsConfig;
use crate::transport::Transport;

/// Skip server certificate verification (for testing only!)
#[derive(Debug)]
struct SkipServerVerification;

impl SkipServerVerification {
    fn new() -> Self {
        Self
    }
}

impl ServerCertVerifier for SkipServerVerification {
    fn verify_server_cert(
        &self,
        _end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        _server_name: &ServerName<'_>,
        _ocsp_response: &[u8],
        _now: UnixTime,
    ) -> Result<ServerCertVerified, rustls::Error> {
        // Accept any certificate (for testing only!)
        Ok(ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        _message: &[u8],
        _cert: &CertificateDer<'_>,
        _dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        Ok(HandshakeSignatureValid::assertion())
    }

    fn verify_tls13_signature(
        &self,
        _message: &[u8],
        _cert: &CertificateDer<'_>,
        _dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        Ok(HandshakeSignatureValid::assertion())
    }

    fn supported_verify_schemes(&self) -> Vec<rustls::SignatureScheme> {
        // QUIC requires TLS 1.3 specific signature schemes
        vec![
            rustls::SignatureScheme::RSA_PSS_SHA256,
            rustls::SignatureScheme::RSA_PSS_SHA384,
            rustls::SignatureScheme::RSA_PSS_SHA512,
            rustls::SignatureScheme::ECDSA_NISTP256_SHA256,
            rustls::SignatureScheme::ECDSA_NISTP384_SHA384,
            rustls::SignatureScheme::ECDSA_NISTP521_SHA512,
            rustls::SignatureScheme::ED25519,
            rustls::SignatureScheme::ED448,
        ]
    }
}

/// HTTP/3 (QUIC) transport implementation
pub struct Http3Transport {
    endpoint: Option<Arc<tokio::sync::Mutex<quinn::Endpoint>>>,
    connection: Arc<tokio::sync::Mutex<Option<quinn::Connection>>>,
    local_addr: SocketAddr,
    remote_addr: SocketAddr,
    // For server side: track accepted streams (recv, send)
    current_stream: Arc<tokio::sync::Mutex<Option<(quinn::RecvStream, quinn::SendStream)>>>,
    // For client side: pending response message
    pending_response: Arc<tokio::sync::Mutex<Option<Message>>>,
}

impl Http3Transport {
    /// Connect to QUIC server
    pub async fn connect(
        addr: SocketAddr,
        tls_config: &TlsConfig,
        server_name: Option<&str>,
    ) -> Result<Self, std::io::Error> {
        // Create QUIC client endpoint
        let mut client_endpoint =
            quinn::Endpoint::client("0.0.0.0:0".parse().unwrap()).map_err(|e| {
                std::io::Error::new(
                    std::io::ErrorKind::Other,
                    format!("Failed to create QUIC endpoint: {}", e),
                )
            })?;

        // Build TLS config for QUIC
        let crypto = if tls_config.verify_server {
            // Normal verification with CA certificates
            let mut root_store = rustls::RootCertStore::empty();
            for cert in &tls_config.ca_certificates {
                root_store.add(cert.clone()).map_err(|e| {
                    std::io::Error::new(
                        std::io::ErrorKind::InvalidData,
                        format!("Failed to add CA cert: {}", e),
                    )
                })?;
            }

            // Load system certs if no custom CA certs
            if tls_config.ca_certificates.is_empty() {
                let native_certs = rustls_native_certs::load_native_certs();
                for cert in native_certs.certs {
                    let _ = root_store.add(cert);
                }
            }

            let mut config = rustls::ClientConfig::builder()
                .with_root_certificates(root_store)
                .with_no_client_auth();

            // Set ALPN protocols for HTTP/3
            config.alpn_protocols = vec![b"h3".to_vec()];
            config
        } else {
            // Skip verification (for testing only!)
            let mut config = rustls::ClientConfig::builder()
                .dangerous()
                .with_custom_certificate_verifier(Arc::new(SkipServerVerification::new()))
                .with_no_client_auth();

            // Set ALPN protocols for HTTP/3
            config.alpn_protocols = vec![b"h3".to_vec()];
            config
        };

        let client_config = quinn::ClientConfig::new(Arc::new(
            quinn::crypto::rustls::QuicClientConfig::try_from(crypto).map_err(|e| {
                std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    format!("Failed to create QUIC config: {}", e),
                )
            })?,
        ));

        client_endpoint.set_default_client_config(client_config);

        let server_name = server_name.unwrap_or("localhost").to_string();

        info!("Connecting to QUIC server at {}", addr);

        let connection = client_endpoint
            .connect(addr, &server_name)
            .map_err(|e| {
                std::io::Error::new(
                    std::io::ErrorKind::ConnectionRefused,
                    format!("QUIC connect failed: {}", e),
                )
            })?
            .await
            .map_err(|e| {
                std::io::Error::new(
                    std::io::ErrorKind::ConnectionRefused,
                    format!("QUIC connection failed: {}", e),
                )
            })?;

        let remote_addr = connection.remote_address();
        let local_addr = client_endpoint
            .local_addr()
            .unwrap_or("0.0.0.0:0".parse().unwrap());

        info!("QUIC connected to {}", remote_addr);

        Ok(Self {
            endpoint: Some(Arc::new(tokio::sync::Mutex::new(client_endpoint))),
            connection: Arc::new(tokio::sync::Mutex::new(Some(connection))),
            local_addr,
            remote_addr,
            current_stream: Arc::new(tokio::sync::Mutex::new(None)),
            pending_response: Arc::new(tokio::sync::Mutex::new(None)),
        })
    }

    /// Accept QUIC connection (server side)
    pub async fn accept(endpoint: &quinn::Endpoint) -> Result<(Self, SocketAddr), std::io::Error> {
        info!("Waiting for incoming QUIC connection...");

        let connecting = endpoint.accept().await.ok_or_else(|| {
            std::io::Error::new(
                std::io::ErrorKind::ConnectionAborted,
                "No incoming QUIC connection",
            )
        })?;

        let connection = connecting.await.map_err(|e| {
            std::io::Error::new(
                std::io::ErrorKind::ConnectionRefused,
                format!("QUIC accept failed: {}", e),
            )
        })?;

        let remote_addr = connection.remote_address();
        let local_addr = endpoint
            .local_addr()
            .unwrap_or("0.0.0.0:0".parse().unwrap());

        info!("QUIC accepted connection from {}", remote_addr);

        // For server-side, we need to wait for client to open the first stream
        // The client will initiate the communication
        let transport = Self {
            endpoint: None,
            connection: Arc::new(tokio::sync::Mutex::new(Some(connection))),
            local_addr,
            remote_addr,
            current_stream: Arc::new(tokio::sync::Mutex::new(None)),
            pending_response: Arc::new(tokio::sync::Mutex::new(None)),
        };

        Ok((transport, remote_addr))
    }

    /// Create QUIC server endpoint
    pub fn create_server_endpoint(
        addr: SocketAddr,
        tls_config: &TlsConfig,
    ) -> Result<quinn::Endpoint, std::io::Error> {
        // Build TLS server config for QUIC
        let crypto = rustls::ServerConfig::builder()
            .with_no_client_auth()
            .with_single_cert(
                tls_config.cert_chain.clone(),
                tls_config.private_key.clone_key(),
            )
            .map_err(|e| {
                std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    format!("Failed to build TLS config: {}", e),
                )
            })?;

        let mut server_config = quinn::ServerConfig::with_crypto(Arc::new(
            quinn::crypto::rustls::QuicServerConfig::try_from(crypto).map_err(|e| {
                std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    format!("Failed to create QUIC server config: {}", e),
                )
            })?,
        ));

        // Allow multiple connections
        let mut transport_config = quinn::TransportConfig::default();
        transport_config.max_concurrent_bidi_streams(100u32.into());
        transport_config.max_concurrent_uni_streams(100u32.into());
        server_config.transport_config(Arc::new(transport_config));

        let endpoint = quinn::Endpoint::server(server_config, addr).map_err(|e| {
            std::io::Error::new(
                std::io::ErrorKind::AddrInUse,
                format!("Failed to bind QUIC endpoint: {}", e),
            )
        })?;

        info!("QUIC server listening on {}", addr);

        Ok(endpoint)
    }
}

#[async_trait]
impl Transport for Http3Transport {
    async fn send(&self, message: Message) -> Result<(), std::io::Error> {
        let bytes = message.to_bytes().map_err(|e| {
            std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!("Serialization error: {}", e),
            )
        })?;

        let conn_guard = self.connection.lock().await;
        let connection = conn_guard.as_ref().ok_or_else(|| {
            std::io::Error::new(std::io::ErrorKind::NotConnected, "QUIC connection closed")
        })?;

        // Check if we have a stored stream (server responding on accepted stream)
        let mut stream_guard = self.current_stream.lock().await;
        if let Some((_, mut send)) = stream_guard.take() {
            // Server: use the accepted stream to send response
            // Write length prefix
            let len = bytes.len() as u32;
            send.write_all(&len.to_be_bytes()).await.map_err(|e| {
                std::io::Error::new(
                    std::io::ErrorKind::BrokenPipe,
                    format!("QUIC send error: {}", e),
                )
            })?;

            // Write message payload
            send.write_all(&bytes).await.map_err(|e| {
                std::io::Error::new(
                    std::io::ErrorKind::BrokenPipe,
                    format!("QUIC send error: {}", e),
                )
            })?;

            // Finish sending (close the send side)
            send.finish().map_err(|e| {
                std::io::Error::new(
                    std::io::ErrorKind::BrokenPipe,
                    format!("QUIC finish error: {}", e),
                )
            })?;

            info!("Server sent response on accepted stream");
            return Ok(());
        }
        drop(stream_guard);

        // Client: open a new bidirectional stream and send the request
        // The server will respond on the same stream
        let (mut send, mut recv) = connection.open_bi().await.map_err(|e| {
            std::io::Error::new(
                std::io::ErrorKind::ConnectionAborted,
                format!("Failed to open QUIC stream: {}", e),
            )
        })?;

        // Write length prefix
        let len = bytes.len() as u32;
        send.write_all(&len.to_be_bytes()).await.map_err(|e| {
            std::io::Error::new(
                std::io::ErrorKind::BrokenPipe,
                format!("QUIC send error: {}", e),
            )
        })?;

        // Write message payload
        send.write_all(&bytes).await.map_err(|e| {
            std::io::Error::new(
                std::io::ErrorKind::BrokenPipe,
                format!("QUIC send error: {}", e),
            )
        })?;

        // Finish sending (tell server we're done sending)
        send.finish().map_err(|e| {
            std::io::Error::new(
                std::io::ErrorKind::BrokenPipe,
                format!("QUIC finish error: {}", e),
            )
        })?;

        // Immediately read the response on this stream
        let mut len_buf = [0u8; 4];
        recv.read_exact(&mut len_buf).await.map_err(|e| {
            std::io::Error::new(
                std::io::ErrorKind::ConnectionAborted,
                format!("QUIC read error: {}", e),
            )
        })?;

        let len = u32::from_be_bytes(len_buf) as usize;

        let mut data = vec![0u8; len];
        recv.read_exact(&mut data).await.map_err(|e| {
            std::io::Error::new(
                std::io::ErrorKind::ConnectionAborted,
                format!("QUIC read error: {}", e),
            )
        })?;

        let response = Message::from_bytes(&data).map_err(|e| {
            std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!("Deserialization error: {}", e),
            )
        })?;

        // Store response for receive() to return
        *self.pending_response.lock().await = Some(response);
        info!("Client sent request and received response");

        Ok(())
    }

    async fn receive(&self) -> Result<Option<Message>, std::io::Error> {
        // For client: check if we have a pending response from send()
        let mut pending = self.pending_response.lock().await;
        if let Some(message) = pending.take() {
            return Ok(Some(message));
        }
        drop(pending);

        // For client: no pending response, wait and retry (never return None)
        // This keeps Multiplexer.run() alive until connection actually closes
        if self.endpoint.is_some() {
            loop {
                tokio::time::sleep(tokio::time::Duration::from_millis(100)).await;

                // Check if we have a pending response now
                let mut pending = self.pending_response.lock().await;
                if let Some(message) = pending.take() {
                    return Ok(Some(message));
                }
                drop(pending);

                // Check if connection is still alive
                let conn_guard = self.connection.lock().await;
                if conn_guard.is_none() {
                    return Ok(None); // Connection actually closed
                }
            }
        }

        // For server-side: accept incoming bidirectional stream from client
        let connection = {
            let conn_guard = self.connection.lock().await;
            conn_guard
                .as_ref()
                .ok_or_else(|| {
                    std::io::Error::new(std::io::ErrorKind::NotConnected, "QUIC connection closed")
                })?
                .clone()
        };

        // Accept the stream opened by client
        let (send, mut recv) = connection.accept_bi().await.map_err(|e| {
            std::io::Error::new(
                std::io::ErrorKind::ConnectionAborted,
                format!("Failed to accept QUIC stream: {}", e),
            )
        })?;

        info!("Server accepted new bidirectional stream");

        // Read length prefix
        let mut len_buf = [0u8; 4];
        recv.read_exact(&mut len_buf).await.map_err(|e| {
            std::io::Error::new(
                std::io::ErrorKind::ConnectionAborted,
                format!("QUIC read error: {}", e),
            )
        })?;

        let len = u32::from_be_bytes(len_buf) as usize;

        // Read message payload (this is the request)
        let mut data = vec![0u8; len];
        recv.read_exact(&mut data).await.map_err(|e| {
            std::io::Error::new(
                std::io::ErrorKind::ConnectionAborted,
                format!("QUIC read error: {}", e),
            )
        })?;

        let message = Message::from_bytes(&data).map_err(|e| {
            std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!("Deserialization error: {}", e),
            )
        })?;

        // Store the stream so we can send the response later
        *self.current_stream.lock().await = Some((recv, send));

        Ok(Some(message))
    }

    fn local_addr(&self) -> Result<String, std::io::Error> {
        Ok(format!("http3://{}", self.local_addr))
    }

    fn remote_addr(&self) -> Result<String, std::io::Error> {
        Ok(format!("http3://{}", self.remote_addr))
    }

    async fn close(&self) -> Result<(), std::io::Error> {
        let mut conn_guard = self.connection.lock().await;
        if let Some(conn) = conn_guard.take() {
            info!("Closing QUIC connection to {}", self.remote_addr);
            conn.close(0u32.into(), b"closed");
        }

        // Close endpoint if we have one (client side)
        if let Some(endpoint) = &self.endpoint {
            let ep = endpoint.lock().await;
            ep.close(0u32.into(), b"closed");
        }

        Ok(())
    }
}

// ============================================================================
// HTTP/3 Endpoint
// ============================================================================

use crate::endpoint::Endpoint;
use serde::{Deserialize, Serialize};

/// HTTP/3 Endpoint
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Http3Endpoint {
    pub host: String,
    pub port: u16,
}

impl std::fmt::Display for Http3Endpoint {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "http3 -h {} -p {}", self.host, self.port)
    }
}

impl Http3Endpoint {
    pub fn new(host: &str, port: u16) -> Self {
        Self {
            host: host.to_string(),
            port,
        }
    }
}

#[async_trait]
impl Endpoint for Http3Endpoint {
    fn protocol(&self) -> &str {
        "http3"
    }

    fn to_string(&self) -> String {
        format!("http3 -h {} -p {}", self.host, self.port)
    }

    async fn connect(
        &self,
        tls_config: Option<&TlsConfig>,
    ) -> Result<Box<dyn Transport>, std::io::Error> {
        let connector = Http3Connector::new(&self.host, self.port);
        connector.connect(tls_config).await
    }

    async fn create_acceptor(
        &self,
        tls_config: Option<&TlsConfig>,
    ) -> Result<Box<dyn Acceptor>, std::io::Error> {
        Http3Acceptor::new(&self.host, self.port, tls_config)
            .await
            .map(|a| Box::new(a) as Box<dyn Acceptor>)
    }

    async fn create_connector(&self) -> Result<Box<dyn Connector>, std::io::Error> {
        Ok(Box::new(Http3Connector::new(&self.host, self.port)))
    }

    fn clone_box(&self) -> Box<dyn Endpoint> {
        Box::new(self.clone())
    }

    fn serialize(&self) -> Result<Vec<u8>, std::io::Error> {
        let mut data = Vec::new();
        data.extend_from_slice(&self.protocol().as_bytes());
        data.extend_from_slice(&self.host.as_bytes().len().to_be_bytes());
        data.extend_from_slice(self.host.as_bytes());
        data.extend_from_slice(&self.port.to_be_bytes());
        Ok(data)
    }
}

// ============================================================================
// HTTP/3 Acceptor
// ============================================================================

/// HTTP/3 Acceptor
pub struct Http3Acceptor {
    endpoint: Box<dyn Endpoint>,
    quic_endpoint: Option<quinn::Endpoint>,
    host: String,
    port: u16,
}

impl Http3Acceptor {
    pub async fn new(
        host: &str,
        port: u16,
        tls_config: Option<&TlsConfig>,
    ) -> Result<Self, std::io::Error> {
        let tls_cfg = tls_config.ok_or_else(|| {
            std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "HTTP/3 requires TLS configuration",
            )
        })?;

        // Create QUIC server config with ALPN
        let mut crypto = rustls::ServerConfig::builder()
            .with_no_client_auth()
            .with_single_cert(tls_cfg.cert_chain.clone(), tls_cfg.private_key.clone_key())
            .map_err(|e| {
                std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    format!("Failed to create TLS config: {}", e),
                )
            })?;

        // Configure ALPN for HTTP/3
        crypto.alpn_protocols = vec![b"h3".to_vec()];

        let server_config = quinn::ServerConfig::with_crypto(Arc::new(
            quinn::crypto::rustls::QuicServerConfig::try_from(crypto).map_err(|e| {
                std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    format!("Failed to create QUIC crypto: {}", e),
                )
            })?,
        ));

        let addr = format!("{}:{}", host, port)
            .parse()
            .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidInput, e))?;

        let quic_endpoint = quinn::Endpoint::server(server_config, addr).map_err(|e| {
            std::io::Error::new(
                std::io::ErrorKind::AddrInUse,
                format!("Failed to bind QUIC endpoint: {}", e),
            )
        })?;

        info!("HTTP/3 acceptor listening on {}:{}", host, port);

        Ok(Self {
            endpoint: Box::new(Http3Endpoint::new(host, port)),
            quic_endpoint: Some(quic_endpoint),
            host: host.to_string(),
            port,
        })
    }
}

#[async_trait]
impl Acceptor for Http3Acceptor {
    fn endpoint(&self) -> &dyn Endpoint {
        self.endpoint.as_ref()
    }

    async fn start(&self) -> Result<(), std::io::Error> {
        // Already started in new()
        Ok(())
    }

    async fn accept(&self) -> Result<Box<dyn Transport>, std::io::Error> {
        let quic_ep = self.quic_endpoint.as_ref().ok_or_else(|| {
            std::io::Error::new(
                std::io::ErrorKind::NotConnected,
                "HTTP/3 acceptor not started",
            )
        })?;

        info!("Http3Acceptor: waiting for QUIC connection...");

        let (transport, remote_addr) = Http3Transport::accept(quic_ep).await?;

        info!(
            "Http3Acceptor: accepted QUIC connection from {}",
            remote_addr
        );

        Ok(Box::new(transport))
    }

    fn address(&self) -> String {
        format!("http3://{}:{}", self.host, self.port)
    }

    async fn cancel(&self) -> Result<(), std::io::Error> {
        if let Some(endpoint) = &self.quic_endpoint {
            endpoint.close(0u32.into(), b"closing");
        }
        Ok(())
    }
}

// ============================================================================
// HTTP/3 Connector
// ============================================================================

/// HTTP/3 Connector
pub struct Http3Connector {
    endpoint: Box<dyn Endpoint>,
    host: String,
    port: u16,
}

impl Http3Connector {
    pub fn new(host: &str, port: u16) -> Self {
        Self {
            endpoint: Box::new(Http3Endpoint::new(host, port)),
            host: host.to_string(),
            port,
        }
    }
}

#[async_trait]
impl Connector for Http3Connector {
    fn endpoint(&self) -> &dyn Endpoint {
        self.endpoint.as_ref()
    }

    async fn connect(
        &self,
        tls_config: Option<&TlsConfig>,
    ) -> Result<Box<dyn Transport>, std::io::Error> {
        let addr = format!("{}:{}", self.host, self.port)
            .parse()
            .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidInput, e))?;

        let tls_cfg = tls_config.ok_or_else(|| {
            std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "HTTP/3 requires TLS configuration",
            )
        })?;

        let transport = Http3Transport::connect(addr, tls_cfg, Some(&self.host)).await?;
        Ok(Box::new(transport))
    }

    fn target_address(&self) -> String {
        format!("{}:{}", self.host, self.port)
    }
}

// ============================================================================
// HTTP/3 Endpoint Factory
// ============================================================================

use crate::endpoint::EndpointFactory;
use crate::endpoints::ws::WSEndpoint;

/// HTTP/3 Endpoint Factory
pub struct Http3EndpointFactory;

impl Http3EndpointFactory {
    pub fn new() -> Box<Self> {
        Box::new(Self)
    }
}

#[async_trait]
impl EndpointFactory for Http3EndpointFactory {
    fn protocol(&self) -> &str {
        "h3"
    }

    fn create(&self, args: &[String]) -> Result<Box<dyn Endpoint>, String> {
        let args = args.iter().map(|s| s.as_str()).collect::<Vec<_>>();
        if let Ok((host, port, path)) = parse_host_port_args(&args, 80, true, None) {
            Ok(Box::new(Http3Endpoint::new(&host, port)))
        } else {
            Err("Invalid arguments for http3 endpoint".to_string())
        }
    }

    fn read(&self, _data: &[u8]) -> Result<Box<dyn Endpoint>, String> {
        Err("Not implemented".to_string())
    }

    fn clone_box(&self) -> Box<dyn EndpointFactory> {
        Box::new(Self)
    }
}
