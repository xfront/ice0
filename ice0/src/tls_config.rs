//! TLS configuration utilities for SSL/WebSocket/HTTP2/HTTP3 transports

use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use rustls::ServerConfig;
use std::sync::Arc;
use std::io::Cursor;

/// TLS configuration for server and client
#[derive(Clone)]
pub struct TlsConfig {
    /// Server certificate chain
    pub cert_chain: Vec<CertificateDer<'static>>,
    /// Server private key
    pub private_key: Arc<PrivateKeyDer<'static>>,
    /// CA certificates for client verification
    pub ca_certificates: Vec<CertificateDer<'static>>,
    /// Whether to verify server certificate (client mode)
    pub verify_server: bool,
    /// Server name for SNI (client mode)
    pub server_name: Option<String>,
}

impl TlsConfig {
    /// Create TLS config from PEM file paths
    pub fn from_pem_files(cert_path: &str, key_path: &str) -> Result<Self, std::io::Error> {
        let cert_pem = std::fs::read_to_string(cert_path)
            .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, format!("Failed to read cert file: {}", e)))?;
        let key_pem = std::fs::read_to_string(key_path)
            .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, format!("Failed to read key file: {}", e)))?;
        
        Self::from_pem_strings(&cert_pem, &key_pem)
    }

    /// Create TLS config from PEM strings
    pub fn from_pem_strings(cert_pem: &str, key_pem: &str) -> Result<Self, std::io::Error> {
        // Parse certificates
        let cert_chain = rustls_pemfile::certs(&mut Cursor::new(cert_pem))
            .collect::<Result<Vec<_>, _>>()
            .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, format!("Failed to parse certs: {}", e)))?;

        if cert_chain.is_empty() {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "No certificates found in PEM data",
            ));
        }

        // Parse private key
        let private_key = rustls_pemfile::private_key(&mut Cursor::new(key_pem))
            .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, format!("Failed to parse key: {}", e)))?
            .ok_or_else(|| std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "No private key found in PEM data",
            ))?;

        Ok(Self {
            cert_chain,
            private_key: Arc::new(private_key),
            ca_certificates: Vec::new(),
            verify_server: true,
            server_name: None,
        })
    }

    /// Create client-only TLS config with CA certificates
    pub fn client_only(ca_certs: Vec<&str>) -> Result<Self, std::io::Error> {
        let mut certificates = Vec::new();
        for ca_pem in ca_certs {
            let certs = rustls_pemfile::certs(&mut Cursor::new(ca_pem))
                .collect::<Result<Vec<_>, _>>()
                .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, format!("Failed to parse CA cert: {}", e)))?;
            certificates.extend(certs);
        }

        Ok(Self {
            cert_chain: Vec::new(),
            private_key: Arc::new(PrivateKeyDer::Pkcs8(rustls::pki_types::PrivatePkcs8KeyDer::from(vec![]))),
            ca_certificates: certificates,
            verify_server: true,
            server_name: None,
        })
    }

    /// Create server acceptor
    pub fn server_acceptor(&self) -> Result<tokio_rustls::TlsAcceptor, std::io::Error> {
        let config = ServerConfig::builder()
            .with_no_client_auth()
            .with_single_cert(self.cert_chain.clone(), self.private_key.clone_key())
            .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, format!("Failed to build server config: {}", e)))?;

        Ok(tokio_rustls::TlsAcceptor::from(Arc::new(config)))
    }
    
    /// Create server acceptor (alias for server_acceptor)
    pub fn create_server_acceptor(&self) -> Result<tokio_rustls::TlsAcceptor, std::io::Error> {
        self.server_acceptor()
    }

    /// Create client connector
    pub fn client_connector(&self) -> Result<tokio_rustls::TlsConnector, std::io::Error> {
        let mut root_store = rustls::RootCertStore::empty();
        
        // Add custom CA certificates
        for cert in &self.ca_certificates {
            root_store.add(cert.clone())
                .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, format!("Failed to add CA cert: {}", e)))?;
        }
        
        // If no custom certs, try to load system roots
        if self.ca_certificates.is_empty() {
            // Load from rustls-native-certs
            let native_certs = rustls_native_certs::load_native_certs();
            for cert in native_certs.certs {
                root_store.add(cert)
                    .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, format!("Failed to add native cert: {}", e)))?;
            }
            if let Some(e) = native_certs.errors.into_iter().next() {
                tracing::warn!("Some errors loading native certificates: {}", e);
            }
        }

        let config = rustls::ClientConfig::builder()
            .with_root_certificates(root_store)
            .with_no_client_auth();

        Ok(tokio_rustls::TlsConnector::from(Arc::new(config)))
    }

    /// Set server name for SNI
    pub fn with_server_name(mut self, name: String) -> Self {
        self.server_name = Some(name);
        self
    }

    /// Disable server verification (for testing only!)
    pub fn without_verification(mut self) -> Self {
        self.verify_server = false;
        self
    }
    
    /// Create a development TLS config that doesn't verify certificates
    /// This is useful for testing with self-signed certificates
    pub fn insecure_client() -> Self {
        Self {
            cert_chain: Vec::new(),
            private_key: Arc::new(PrivateKeyDer::Pkcs8(rustls::pki_types::PrivatePkcs8KeyDer::from(vec![]))),
            ca_certificates: Vec::new(),
            verify_server: false,  // Don't verify server certificate
            server_name: None,
        }
    }
}

/// Load certificate from PEM file
pub fn load_cert_from_file(path: &str) -> Result<Vec<CertificateDer>, std::io::Error> {
    let pem = std::fs::read_to_string(path)?;
    let certs = rustls_pemfile::certs(&mut Cursor::new(pem))
        .collect::<Result<Vec<_>, _>>()?;
    Ok(certs)
}

/// Load private key from PEM file
pub fn load_key_from_file(path: &str) -> Result<PrivateKeyDer, std::io::Error> {
    let pem = std::fs::read_to_string(path)?;
    let key = rustls_pemfile::private_key(&mut Cursor::new(pem))?
        .ok_or_else(|| std::io::Error::new(std::io::ErrorKind::InvalidData, "No private key found"))?;
    Ok(key)
}
