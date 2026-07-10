//! ServantLocator Client Example
//! 
//! Tests the ServantLocator functionality by making requests
//! to dynamically located servants.

use ice0::prelude::*;
use tracing::{info, error};

// Initialize aws-lc-rs CryptoProvider for rustls
fn init_crypto_provider() {
    use rustls::crypto::aws_lc_rs;
    aws_lc_rs::default_provider().install_default().expect("Failed to install aws-lc-rs CryptoProvider");
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    // Initialize tracing
    tracing_subscriber::fmt()
        .with_env_filter("info")
        .init();

    // Initialize aws-lc-rs CryptoProvider
    init_crypto_provider();

    info!("========================================");
    info!("Ice RPC - ServantLocator Client");
    info!("========================================\n");

    // Create communicator
    let comm = Communicator::default().await?;
    info!("[Setup] Communicator created\n");

    // Create proxy using IPC endpoint
    #[cfg(unix)]
    let proxy_string = format!("DynamicGreeter:ipc -p /tmp/ice_locator.sock");
    #[cfg(windows)]
    let proxy_string = format!("DynamicGreeter:ipc -p ice_locator_pipe");

    info!("[Connect] Creating proxy: {}", proxy_string);
    let proxy = comm.string_to_proxy(&proxy_string).await?;
    info!("[Connect] ✅ Connected to server\n");

    info!("========================================");
    info!("Testing ServantLocator");
    info!("========================================\n");

    // Test 1: Call servant (will be located by default locator)
    info!("1. Testing default servant locator (lazy creation)...");
    let request = bincode::serialize(&"Client 1".to_string())?;
    match proxy.clone().twoway().invoke("greet", request).await {
        Ok(response_bytes) => {
            let response: String = bincode::deserialize(&response_bytes)?;
            info!("   ✅ Response: {}", response);
        }
        Err(e) => error!("   ❌ Error: {}", e),
    }

    // Test 2: Call again (should use cached servant)
    info!("\n2. Testing servant caching...");
    let request = bincode::serialize(&"Client 2".to_string())?;
    match proxy.clone().twoway().invoke("greet", request).await {
        Ok(response_bytes) => {
            let response: String = bincode::deserialize(&response_bytes)?;
            info!("   ✅ Response: {}", response);
        }
        Err(e) => error!("   ❌ Error: {}", e),
    }

    // Test 3: Test load balanced locator
    info!("\n3. Testing load balanced servant locator...");
    
    // Create proxy with category
    #[cfg(unix)]
    let lb_proxy_string = format!("lb.DynamicGreeter:ipc -p /tmp/ice_locator.sock");
    #[cfg(windows)]
    let lb_proxy_string = format!("lb.DynamicGreeter:ipc -p ice_locator_pipe");

    let lb_proxy = comm.string_to_proxy(&lb_proxy_string).await?;
    
    // Make 3 calls to see round-robin
    for i in 1..=3 {
        let request = bincode::serialize(&format!("LB Client {}", i))?;
        match lb_proxy.clone().twoway().invoke("greet", request).await {
            Ok(response_bytes) => {
                let response: String = bincode::deserialize(&response_bytes)?;
                info!("   ✅ Call {}: {}", i, response);
            }
            Err(e) => error!("   ❌ Call {} Error: {}", i, e),
        }
    }

    // Test 4: Performance test
    info!("\n4. Performance test (50 calls via default locator)...");
    let start = std::time::Instant::now();
    let mut success_count = 0;

    for i in 0..50 {
        let request = bincode::serialize(&(format!("Test {}", i),))?;
        if proxy.clone().twoway().invoke("greet", request).await.is_ok() {
            success_count += 1;
        }
    }

    let elapsed = start.elapsed();
    let avg = elapsed / 50;

    info!("   ✅ {}/50 calls succeeded", success_count);
    info!("   📊 Total time: {:?}", elapsed);
    info!("   📊 Average: {:?} per call", avg);

    info!("\n========================================");
    info!("ServantLocator Test Complete!");
    info!("========================================");

    Ok(())
}
