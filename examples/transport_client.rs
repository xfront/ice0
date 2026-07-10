//! Multi-Transport Client Example
//!
//! Demonstrates connecting to servers using different transport protocols:
//! - IPC (Unix domain sockets / Windows named pipes)
//! - TCP (standard TCP transport)
//! - UDP (connectionless UDP transport)
//! - WebSocket (browser-compatible)
//! - HTTP/2 (modern HTTP protocol)
//! - HTTP/3 (QUIC protocol)
//!
//! Usage:
//!   cargo run --bin transport_client -- ipc
//!   cargo run --bin transport_client -- tcp
//!   cargo run --bin transport_client -- udp
//!   cargo run --bin transport_client -- ws
//!   cargo run --bin transport_client -- h2c
//!   cargo run --bin transport_client -- h3

mod services;

use crate::services::Msg;
use ice0::prelude::*;
use services::GreeterPrx;
use tracing::{error, info};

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
    // Initialize tracing
    tracing_subscriber::fmt().with_env_filter("info").init();

    // Initialize aws-lc-rs CryptoProvider
    init_crypto_provider();
    // Get transport type from command line
    let transport_type = std::env::args().nth(1).unwrap_or_else(|| {
        eprintln!("Usage: cargo run --bin transport_client -- <transport>");
        eprintln!();
        eprintln!("Available transports:");
        eprintln!("  ipc      - IPC (Unix domain socket / Windows named pipe)");
        eprintln!("  tcp      - TCP (standard TCP transport)");
        eprintln!("  udp      - UDP (connectionless UDP transport)");
        eprintln!("  ws       - WebSocket (browser-compatible)");
        eprintln!("  wss      - WebSocket (browser-compatible)");
        eprintln!("  h2c      - HTTP/2 (Clear HTTP protocol)");
        eprintln!("  h2       - HTTP/2 ( HTTP protocol)");
        eprintln!("  h3       - HTTP/3 (QUIC protocol)");
        std::process::exit(1);
    });

    info!("========================================");
    info!("Ice RPC - {} Client", transport_type.to_uppercase());
    info!("========================================\n");

    // Create communicator
    let comm = Communicator::default().await?;
    info!("[Setup] Communicator created\n");

    let endpoint: &str = match transport_type.as_str() {
        "ipc" => "ipc --path ice_multi_pipe",
        "tcp" => "tcp -h 127.0.0.1 -p 9520",
        "udp" => "udp -h 127.0.0.1 -p 9521",
        "ws" => "ws -h 127.0.0.1 -p 9522  --path /rpc",
        "h2c" => "h2c -h 127.0.0.1 -p 9523",
        "ssl" => "ssl -h 127.0.0.1 -p 9524",
        "wss" => "wss -h 127.0.0.1 -p 9525  --path /rpc",
        "h2" => "h2 -h 127.0.0.1 -p 9526",
        "http3" => "he -h 127.0.0.1 -p 9527",
        _ => {
            error!("Unknown transport: {}", transport_type);
            std::process::exit(1);
        }
    };

    test_transport(&comm, endpoint, transport_type.as_str()).await?;
    Ok(())
}

/// Test IPC transport
async fn test_transport(comm: &Communicator, endpoint: &str, ttype: &str) -> anyhow::Result<()> {
    info!("========================================");
    info!("Test {} RPC Start", ttype);
    info!("========================================\n");

    let proxy = comm
        .create_proxy_with_endpoints(Identity::new("Greeter"), vec![endpoint.to_string()])
        .await?;
    let greeter = GreeterPrx::checked_cast(proxy)?;

    // Test greet
    let mut msg = Msg {
        from: "190000".to_string(),
        to: "100000".to_string(),
        msg: "Hello, Ice RPC!".to_string(),
    };
    info!("1. Testing greet()...");
    match greeter.greet(msg.clone()).await {
        Ok(response) => info!("   ✅ Response: {}", response),
        Err(e) => error!("   ❌ Error: {}", e),
    }

    // Test add
    info!("\n2. Testing add()...");
    match greeter.add(10, 20).await {
        Ok(response) => info!("   ✅ Response: 10 + 20 = {}", response),
        Err(e) => error!("   ❌ Error: {}", e),
    }

    // Performance test
    info!("\n3. Performance test (100 calls)...");
    let start = std::time::Instant::now();
    let mut success_count = 0;

    for i in 0..100 {
        let mut msg0 = msg.clone();
        msg0.msg = format!("Test {}", i);
        if greeter.greet(msg0).await.is_ok() {
            success_count += 1;
        }
    }

    let elapsed = start.elapsed();
    let avg = elapsed / 100;

    info!("   ✅ {}/100 calls succeeded", success_count);
    info!("   📊 Total time: {:?}", elapsed);
    info!("   📊 Average: {:?} per call", avg);

    info!("========================================");
    info!("Test {} RPC End", ttype);
    info!("========================================\n");

    Ok(())
}
