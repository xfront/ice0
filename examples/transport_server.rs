//! Multi-Transport Server Example
//!
//! Demonstrates running multiple transport protocols simultaneously:
//! - IPC (Unix domain sockets / Windows named pipes)
//! - TCP (standard TCP transport)
//! - UDP (connectionless UDP transport)
//! - WebSocket (browser-compatible)
//! - HTTP/2 (modern HTTP protocol)
//! - HTTP/3 (QUIC protocol)
//!
//! This server registers the same service on all available transports.

mod services;

use ice0::prelude::*;
use ice0::endpoints::{Http3Transport, WSTransport};
use ice0::tls_config::TlsConfig;
use std::net::SocketAddr;
use std::sync::Arc;
use tracing::{error, info, warn};
use services::{Greeter, GreeterImpl, GreeterServant};

// Initialize aws-lc-rs CryptoProvider for rustls
fn init_crypto_provider() {
    use rustls::crypto::aws_lc_rs;
    aws_lc_rs::default_provider()
        .install_default()
        .expect("Failed to install aws-lc-rs CryptoProvider");
    info!("CryptoProvider: aws-lc-rs initialized");
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    // Initialize tracing first
    tracing_subscriber::fmt().with_env_filter("info").init();

    // Initialize aws-lc-rs CryptoProvider
    init_crypto_provider();

    info!("========================================");
    info!("Ice RPC - Multi-Transport Server");
    info!("========================================\n");

    // Create communicator
    let comm = Communicator::default().await?;
    info!("[Setup] Communicator created\n");

    // Define IPC socket path
    #[cfg(unix)]
    let ipc_socket = "/tmp/ice_multi.sock";
    #[cfg(windows)]
    let ipc_socket = "ice_multi_pipe";

    // =========================================================================
    // Create Shared ObjectAdapter with Multi-Protocol Endpoints
    // =========================================================================
    info!("Creating shared ObjectAdapter with multi-protocol endpoints...");

    // Generate TLS config for encrypted endpoints
    let tls_config = match generate_demo_tls_config() {
        Ok(cfg) => {
            info!("TLS certificate generated");
            Some(cfg)
        }
        Err(e) => {
            warn!("Failed to generate TLS config: {}", e);
            warn!("Encrypted endpoints will be disabled");
            None
        }
    };

    // Define all endpoints as strings
    let mut endpoints: Vec<String> = vec![
        // IPC endpoint
        format!("ipc --path {}", ipc_socket),
        // TCP endpoint (明文)
        "tcp -h 127.0.0.1 -p 9520".to_string(),
        // UDP endpoint (connectionless) - different port from TCP
        "udp -h 127.0.0.1 -p 9521".to_string(),
        // WebSocket endpoint (明文)
        "ws -h 127.0.0.1 -p 9522  --path /rpc".to_string(),
        // HTTP/2 endpoint (cleartext h2c)
        "h2c -h 127.0.0.1 -p 9523".to_string(),
    ];

    // Add encrypted endpoints if TLS is available
    if tls_config.is_some() {
        // SSL/TLS endpoint
        endpoints.push("ssl -h 127.0.0.1 -p 9524".to_string());
        // WSS endpoint
        endpoints.push("wss -h 127.0.0.1 -p 9525  --path /rpc".to_string());
        // HTTP/2 endpoint (with TLS - h2)
        endpoints.push("h2 -h 127.0.0.1 -p 9526".to_string());
        // HTTP/3 endpoint
        endpoints.push("h3 -h 127.0.0.1 -p 9527".to_string());
    }

    info!("Configured {} endpoints", endpoints.len());
    for (i, ep) in endpoints.iter().enumerate() {
        info!("  Endpoint {}: {}", i + 1, ep);
    }

    // Create single adapter with all endpoints
    // Endpoints are joined with ":" separator (Ice-style format)
    let endpoints_str = endpoints.join(":");
    let shared_adapter = comm
        .create_object_adapter("SharedAdapter", Some(endpoints_str), tls_config.clone(), None)
        .await?;

    // Register Greeter servant once
    let greeter_servant = GreeterServant::new(GreeterImpl);
    shared_adapter
        .add_servant(Identity::new("Greeter"), Arc::new(greeter_servant))
        .await;

    shared_adapter.activate().await?;
    info!("✅ Shared adapter activated with Greeter servant\n");

    // =========================================================================
    // Summary
    // =========================================================================
    info!("\n========================================");
    info!("Multi-Protocol Server Ready!");
    info!("========================================");
    info!("\nActive Endpoints:");
    info!("  ✅ IPC:      {}", ipc_socket);
    info!("  ✅ TCP:      127.0.0.1:9520");
    info!("  ✅ UDP:      127.0.0.1:9521");
    info!("  ✅ WebSocket: ws://127.0.0.1:9522/rpc");
    info!("  ✅ HTTP/2:   http://127.0.0.1:9523 (h2c)");
    let tls_available = tls_config.is_some();
    if tls_available {
        info!("  ✅ SSL:      127.0.0.1:9524");
        info!("  ✅ WSS:      wss://127.0.0.1:9525/rpc");
        info!("  ✅ HTTP/2:   https://127.0.0.1:9526 (h2)");
        info!("  ✅ HTTP/3:   https://127.0.0.1:9527 (QUIC)");
    }
    info!("\nServices:");
    info!("  - Greeter::greet(name: String) -> String");
    info!("  - Greeter::add(a: i32, b: i32) -> i32");
    info!("\nClient Examples:");
    info!("  # IPC client:");
    info!("  cargo run --bin transport_client -- ipc");
    info!("\n  # WebSocket client:");
    info!("  cargo run --bin transport_client -- ws");
    info!("\n  # HTTP/2 client:");
    info!("  cargo run --bin transport_client -- http2");
    info!("\n  # HTTP/3 client:");
    info!("  cargo run --bin transport_client -- http3");
    info!("\nPress Ctrl+C to stop\n");

    // Keep server running
    tokio::signal::ctrl_c().await?;
    info!("\nShutting down multi-transport server...");

    Ok(())
}

/// Generate demo TLS configuration for HTTP/3
/// Creates a self-signed certificate using openssl command
fn generate_demo_tls_config() -> anyhow::Result<TlsConfig> {
    let cert_path = "/tmp/ice_h3_cert.pem";
    let key_path = "/tmp/ice_h3_key.pem";

    // Generate self-signed certificate if not exists
    if !std::path::Path::new(cert_path).exists() {
        info!("Generating self-signed TLS certificate...");
        let output = std::process::Command::new("openssl")
            .args(&[
                "req",
                "-x509",
                "-newkey",
                "rsa:2048",
                "-keyout",
                key_path,
                "-out",
                cert_path,
                "-days",
                "365",
                "-nodes",
                "-subj",
                "/CN=localhost",
            ])
            .output()?;

        if !output.status.success() {
            let stderr = String::from_utf8_lossy(&output.stderr);
            anyhow::bail!("openssl failed: {}", stderr);
        }
        info!("TLS certificate generated at {}", cert_path);
    }

    // Load certificate and key
    let cert_pem = std::fs::read_to_string(cert_path)?;
    let key_pem = std::fs::read_to_string(key_path)?;

    // Create TlsConfig for server (needs both cert and key)
    let tls_config = TlsConfig::from_pem_strings(&cert_pem, &key_pem)?;

    Ok(tls_config)
}
