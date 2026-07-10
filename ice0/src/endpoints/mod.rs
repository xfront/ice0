//! Protocol implementations layer
//!
//! Provides concrete transport implementations:
//! - TCP: Standard TCP transport (default)
//! - UDP: Connectionless UDP transport (feature: udp)
//! - SSL/TLS: Encrypted TCP transport (feature: ssl)
//! - WebSocket: Browser-compatible transport (feature: ws)
//! - HTTP/2: Modern HTTP protocol (feature: http2)
//! - HTTP/3: QUIC-based transport (feature: http3)
//! - IPC: Unix domain socket transport (feature: ipc)
//!
//! All implementations use the traits from `crate::transport` module.

use crate::endpoint::Endpoint;
use crate::endpoint::EndpointFactory;

// Submodules - protocol implementations (feature-gated)
pub mod tcp;

#[cfg(feature = "udp")]
pub mod udp;

#[cfg(feature = "ssl")]
pub mod ssl;

#[cfg(feature = "ws")]
pub mod ws;

#[cfg(feature = "http2")]
pub mod http2;

#[cfg(feature = "http3")]
pub mod http3;

#[cfg(feature = "ipc")]
pub mod ipc;

// Re-export transport traits from transport layer
pub use crate::transport::{
    create_acceptor, create_connector, create_endpoint_listener, Acceptor, Connector,
    EndpointListener, Transport,
};

// Re-export transports
pub use tcp::accept_tcp_connection;
pub use tcp::connect_tcp;
pub use tcp::create_tcp_listener;
pub use tcp::create_tcp_transport;
pub use tcp::TcpTransport;

#[cfg(feature = "ssl")]
pub use ssl::accept_ssl;
#[cfg(feature = "ssl")]
pub use ssl::connect_ssl;
#[cfg(feature = "ssl")]
pub use ssl::create_ssl_transport;
#[cfg(feature = "ssl")]
pub use ssl::SslTransport;

#[cfg(feature = "udp")]
pub use udp::UdpTransport;

#[cfg(feature = "ws")]
pub use ws::accept_ws;
#[cfg(feature = "ws")]
pub use ws::connect_ws;
#[cfg(feature = "ws")]
pub use ws::WSEndpointFactory as WssEndpointFactory;
#[cfg(feature = "ws")]
pub use ws::WSTransport;
#[cfg(feature = "ws")]
pub use ws::{
    WSAcceptor as WsAcceptor, WSConnector as WsConnector, WSEndpoint as WsEndpoint,
    WSEndpointFactory as WsEndpointFactory,
};

#[cfg(feature = "http2")]
pub use http2::accept_http2;
#[cfg(feature = "http2")]
pub use http2::connect_http2;
#[cfg(feature = "http2")]
pub use http2::Http2Transport;
#[cfg(feature = "http2")]
pub use http2::{Http2Acceptor, Http2Connector, Http2Endpoint, Http2EndpointFactory};

#[cfg(feature = "http3")]
pub use http3::Http3Transport;

#[cfg(feature = "ipc")]
pub use ipc::IpcTransport;

// Re-export endpoints
pub use tcp::TcpEndpoint;

#[cfg(feature = "udp")]
pub use udp::UdpEndpoint;

#[cfg(feature = "http3")]
pub use http3::Http3Endpoint;

#[cfg(feature = "ipc")]
pub use ipc::IpcEndpoint;

#[cfg(feature = "ssl")]
pub use ssl::SslEndpoint;

// Re-export acceptors
pub use tcp::TcpAcceptor;

#[cfg(feature = "udp")]
pub use udp::UdpAcceptor;

#[cfg(feature = "http3")]
pub use http3::Http3Acceptor;

#[cfg(feature = "ipc")]
pub use ipc::IpcAcceptor;

#[cfg(feature = "ssl")]
pub use ssl::SslAcceptor;

// Re-export connectors
pub use tcp::TcpConnector;

#[cfg(feature = "udp")]
pub use udp::UdpConnector;

#[cfg(feature = "http3")]
pub use http3::Http3Connector;

#[cfg(feature = "ipc")]
pub use ipc::IpcConnector;

#[cfg(feature = "ssl")]
pub use ssl::SslConnector;

// Re-export endpoint factories
pub use tcp::TcpEndpointFactory;

#[cfg(feature = "udp")]
pub use udp::UdpEndpointFactory;

#[cfg(feature = "http3")]
pub use http3::Http3EndpointFactory;

#[cfg(feature = "ipc")]
pub use ipc::IpcEndpointFactory;

#[cfg(feature = "ssl")]
pub use ssl::SslEndpointFactory;

/// Parse endpoint arguments into host, port, and optional path
///
/// Parses common -h/--host, -p/--port, and --path arguments
/// Returns (host, port, path) tuple
pub fn parse_host_port_args(
    args: &[&str],
    default_port: u16,
    require_port: bool,
    default_path: Option<&str>,
) -> Result<(String, u16, Option<String>), String> {
    let mut host = "127.0.0.1".to_string();
    let mut port = default_port;
    let mut path = default_path.map(|s| s.to_string());

    let mut i = 0;
    while i < args.len() {
        match args[i] {
            "-h" | "--host" => {
                if i + 1 < args.len() {
                    host = args[i + 1].to_string();
                    i += 2;
                } else {
                    return Err("Missing host value".to_string());
                }
            }
            "-p" | "--port" => {
                // Try to parse as port number first, if it fails, treat as path
                if i + 1 < args.len() {
                    if let Ok(parsed_port) = args[i + 1].parse::<u16>() {
                        port = parsed_port;
                        i += 2;
                    } else if path.is_some() {
                        // If path is expected, treat this as path value
                        path = Some(args[i + 1].to_string());
                        i += 2;
                    } else {
                        return Err(format!("Invalid port: {}", args[i + 1]));
                    }
                } else {
                    return Err("Missing port value".to_string());
                }
            }
            "--path" => {
                if i + 1 < args.len() {
                    path = Some(args[i + 1].to_string());
                    i += 2;
                } else {
                    return Err("Missing path value".to_string());
                }
            }
            _ => {
                return Err(format!("Unknown argument: {}", args[i]));
            }
        }
    }

    if require_port && port == 0 && path.is_none() {
        return Err("Port or path is required".to_string());
    }

    Ok((host, port, path))
}
