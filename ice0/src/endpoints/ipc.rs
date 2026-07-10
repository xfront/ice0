//! IPC (Inter-Process Communication) transport implementation
//!
//! Simplified using StreamTransport - cross-platform IPC using from_async_read_write

use std::sync::Arc;
use async_trait::async_trait;
use tracing::{error, info};
use crate::transport::{Transport, from_async_read_write};
use crate::message::Message;

// ============================================================================
// Unix Implementation
// ============================================================================

#[cfg(unix)]
mod unix_impl {
    use super::*;
    use tokio::net::{UnixListener, UnixStream};

    /// IPC transport for Unix - type alias
    pub type IpcTransportImpl = Box<dyn Transport>;

    /// Create IPC transport from UnixStream
    pub fn create_ipc_transport(stream: UnixStream, path: String) -> IpcTransportImpl {
        let local_addr = format!("ipc://{}", path);
        let remote_addr = format!("ipc://{}", path);
        let (read_half, write_half) = stream.into_split();
        
        Box::new(from_async_read_write(read_half, write_half, local_addr, remote_addr))
    }
    
    /// Connect to IPC socket
    pub async fn connect_ipc(path: &str) -> Result<IpcTransportImpl, std::io::Error> {
        info!("Connecting to IPC socket: {}", path);
        let stream = UnixStream::connect(path).await?;
        Ok(create_ipc_transport(stream, path.to_string()))
    }

    /// Create IPC listener
    pub fn create_ipc_listener(path: &str) -> Result<UnixListener, std::io::Error> {
        info!("Creating IPC listener at: {}", path);
        
        if std::path::Path::new(path).exists() {
            std::fs::remove_file(path)?;
        }
        
        UnixListener::bind(path)
    }

    pub fn ipc_path(path: &str) -> String {
        path.to_string()
    }
}

// ============================================================================
// Windows Implementation
// ============================================================================

#[cfg(windows)]
mod windows_impl {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::windows::named_pipe::{ServerOptions, ClientOptions, NamedPipeServer, NamedPipeClient};

    /// IPC transport for Windows
    pub struct IpcTransportImpl {
        stream: Arc<tokio::sync::Mutex<NamedPipeClient>>,
        pipe_name: String,
    }

    impl IpcTransportImpl {
        pub fn from_client(client: NamedPipeClient, pipe_name: String) -> Self {
            Self {
                stream: Arc::new(tokio::sync::Mutex::new(client)),
                pipe_name,
            }
        }
        
        pub async fn connect(pipe_name: &str) -> Result<Self, std::io::Error> {
            info!("Connecting to IPC named pipe: {}", pipe_name);
            
            let full_name = if pipe_name.starts_with(r"\\.\pipe\") {
                pipe_name.to_string()
            } else {
                format!(r"\\.\pipe\{}", pipe_name)
            };
            
            let client = ClientOptions::new().open(&full_name)?;
            
            Ok(Self {
                stream: Arc::new(tokio::sync::Mutex::new(client)),
                pipe_name: pipe_name.to_string(),
            })
        }

        pub fn create_listener(pipe_name: &str) -> Result<NamedPipeServer, std::io::Error> {
            info!("Creating IPC named pipe listener: {}", pipe_name);
            
            let full_name = if pipe_name.starts_with(r"\\.\pipe\") {
                pipe_name.to_string()
            } else {
                format!(r"\\.\pipe\{}", pipe_name)
            };
            
            ServerOptions::new().create(&full_name)
        }

        pub fn path(&self) -> &str {
            &self.pipe_name
        }
    }

    #[async_trait]
    impl Transport for IpcTransportImpl {
        async fn send(&self, message: Message) -> Result<(), std::io::Error> {
            let bytes = message.to_bytes()
                .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, format!("Serialization error: {}", e)))?;
            
            let mut stream = self.stream.lock().await;
            let len = bytes.len() as u32;
            stream.write_all(&len.to_be_bytes()).await?;
            stream.write_all(&bytes).await
        }

        async fn receive(&self) -> Result<Option<Message>, std::io::Error> {
            let mut stream = self.stream.lock().await;
            
            // Read length prefix
            let mut len_buf = [0u8; 4];
            match stream.read_exact(&mut len_buf).await {
                Ok(_) => {},
                Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => return Ok(None),
                Err(e) => return Err(e),
            }
            
            let len = u32::from_be_bytes(len_buf) as usize;
            let mut data = vec![0u8; len];
            stream.read_exact(&mut data).await?;
            
            let message = Message::from_bytes(&data)
                .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, format!("Deserialization error: {}", e)))?;
            
            Ok(Some(message))
        }

        async fn close(&self) -> Result<(), std::io::Error> {
            info!("Closing IPC transport: {}", self.pipe_name);
            Ok(())
        }

        fn local_addr(&self) -> Result<String, std::io::Error> {
            Ok(format!("ipc:{}", self.pipe_name))
        }

        fn remote_addr(&self) -> Result<String, std::io::Error> {
            Ok(format!("ipc:{}", self.pipe_name))
        }
    }
}

// ============================================================================
// Platform-independent Interface
// ============================================================================

#[cfg(unix)]
pub use unix_impl::IpcTransportImpl;

#[cfg(windows)]
pub use windows_impl::IpcTransportImpl;

// Type aliases for listener and stream
#[cfg(unix)]
pub type IpcListenerType = tokio::net::UnixListener;

#[cfg(windows)]
pub type IpcListenerType = tokio::net::windows::named_pipe::NamedPipeServer;

// ============================================================================
// IPC Transport Wrapper
// ============================================================================

/// IPC transport implementation - type alias
pub type IpcTransport = Box<dyn crate::transport::Transport>;

/// Create IPC transport from stream (Unix) or client (Windows)
#[cfg(unix)]
pub fn create_ipc_transport_from_stream(stream: tokio::net::UnixStream, path: String) -> IpcTransport {
    unix_impl::create_ipc_transport(stream, path)
}

#[cfg(windows)]
pub fn create_ipc_transport_from_client(client: tokio::net::windows::named_pipe::NamedPipeClient, path: String) -> IpcTransport {
    windows_impl::create_ipc_transport(client, path)
}

/// Connect to IPC server
pub async fn connect_ipc_path(path: &str) -> Result<IpcTransport, std::io::Error> {
    #[cfg(unix)]
    {
        unix_impl::connect_ipc(path).await
    }
    
    #[cfg(windows)]
    {
        windows_impl::connect_ipc(path).await
    }
}

/// Create IPC listener
#[cfg(unix)]
pub fn create_ipc_listener(path: &str) -> Result<tokio::net::UnixListener, std::io::Error> {
    unix_impl::create_ipc_listener(path)
}

#[cfg(windows)]
pub fn create_ipc_listener(path: &str) -> Result<tokio::net::windows::named_pipe::NamedPipeServer, std::io::Error> {
    windows_impl::create_ipc_listener(path)
}

// ============================================================================
// IPC Endpoint
// ============================================================================

use crate::endpoint::Endpoint;
use super::{parse_host_port_args, Acceptor, Connector};
use serde::{Serialize, Deserialize};

/// IPC Endpoint
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IpcEndpoint {
    pub path: String,
}

impl std::fmt::Display for IpcEndpoint {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "ipc -p {}", self.path)
    }
}

impl IpcEndpoint {
    pub fn new(path: &str) -> Self {
        Self {
            path: path.to_string(),
        }
    }
}

#[async_trait]
impl Endpoint for IpcEndpoint {
    fn protocol(&self) -> &str { "ipc" }
    
    fn to_string(&self) -> String {
        format!("ipc -p {}", self.path)
    }
    
    async fn connect(&self, _tls_config: Option<&crate::tls_config::TlsConfig>) 
        -> Result<Box<dyn Transport>, std::io::Error> 
    {
        let connector = IpcConnector::new(&self.path);
        connector.connect(None).await
    }
    
    async fn create_acceptor(&self, _tls_config: Option<&crate::tls_config::TlsConfig>) 
        -> Result<Box<dyn Acceptor>, std::io::Error> 
    {
        IpcAcceptor::new(&self.path).await
            .map(|a| Box::new(a) as Box<dyn Acceptor>)
    }
    
    async fn create_connector(&self) -> Result<Box<dyn Connector>, std::io::Error> {
        Ok(Box::new(IpcConnector::new(&self.path)))
    }
    
    fn clone_box(&self) -> Box<dyn Endpoint> {
        Box::new(self.clone())
    }
    
    fn serialize(&self) -> Result<Vec<u8>, std::io::Error> {
        let mut data = Vec::new();
        data.extend_from_slice(&self.protocol().as_bytes());
        let path_bytes = self.path.as_bytes();
        data.extend_from_slice(&(path_bytes.len() as u16).to_be_bytes());
        data.extend_from_slice(path_bytes);
        Ok(data)
    }
}

// ============================================================================
// IPC Acceptor
// ============================================================================

/// IPC Acceptor
pub struct IpcAcceptor {
    endpoint: Box<dyn Endpoint>,
    listener: IpcListenerType,
    pipe_name: String,
}

impl IpcAcceptor {
    pub async fn new(path: &str) -> Result<Self, std::io::Error> {
        let listener = create_ipc_listener(path)?;
        
        Ok(Self {
            endpoint: Box::new(IpcEndpoint::new(path)),
            listener,
            pipe_name: path.to_string(),
        })
    }
}

#[async_trait]
impl Acceptor for IpcAcceptor {
    fn endpoint(&self) -> &dyn Endpoint {
        self.endpoint.as_ref()
    }
    
    async fn start(&self) -> Result<(), std::io::Error> {
        Ok(())
    }
    
    #[cfg(unix)]
    async fn accept(&self) -> Result<Box<dyn Transport>, std::io::Error> {
        let (stream, _addr) = self.listener.accept().await?;
        let path = self.endpoint.to_string();
        let transport = create_ipc_transport_from_stream(stream, path);
        Ok(transport)
    }
    
    #[cfg(windows)]
    async fn accept(&self) -> Result<Box<dyn Transport>, std::io::Error> {
        use tokio::net::windows::named_pipe::ServerOptions;
        
        info!("IPC: waiting for named pipe client to connect");
        self.listener.connect().await?;
        info!("IPC: named pipe client connected");
        
        let pipe_name = self.pipe_name.clone();
        let path = self.endpoint.to_string();
        
        // Get the connected client by converting the server
        // We need to use a workaround: create a new server and use the current one for transport
        let new_server = ServerOptions::new().create(&pipe_name)?;
        
        // Replace the listener (requires mutable access)
        // This is tricky with &self, so we'll use a different approach
        // For now, return the transport from the connected server
        // Note: This requires unsafe transmute or redesign
        
        // Simple approach: create transport directly
        error!("Windows IPC: named pipe server-to-client conversion needs redesign");
        Err(std::io::Error::new(
            std::io::ErrorKind::Unsupported,
            "Windows IPC accept() needs redesign for proper client handling"
        ))
    }
    
    fn address(&self) -> String {
        self.endpoint.to_string()
    }
    
    async fn cancel(&self) -> Result<(), std::io::Error> {
        Ok(())
    }
}

// ============================================================================
// IPC Connector
// ============================================================================

/// IPC Connector
pub struct IpcConnector {
    endpoint: Box<dyn Endpoint>,
    path: String,
}

impl IpcConnector {
    pub fn new(path: &str) -> Self {
        Self {
            endpoint: Box::new(IpcEndpoint::new(path)),
            path: path.to_string(),
        }
    }
}

#[async_trait]
impl Connector for IpcConnector {
    fn endpoint(&self) -> &dyn Endpoint {
        self.endpoint.as_ref()
    }
    
    async fn connect(&self, _tls_config: Option<&crate::tls_config::TlsConfig>) -> Result<Box<dyn Transport>, std::io::Error> {
        let transport = connect_ipc_path(&self.path).await?;
        Ok(transport)
    }
    
    fn target_address(&self) -> String {
        self.path.clone()
    }
}

// ============================================================================
// IPC Endpoint Factory
// ============================================================================

use crate::endpoint::EndpointFactory;
use crate::{Http3Endpoint, ObjectAdapter};
use super::EndpointListener;

/// IPC Endpoint Factory
pub struct IpcEndpointFactory;

impl IpcEndpointFactory {
    pub fn new() -> Box<Self> {
        Box::new(Self)
    }
}

#[async_trait]
impl EndpointFactory for IpcEndpointFactory {
    fn protocol(&self) -> &str { "ipc" }
    
    fn create(&self, args: &[String]) -> Result<Box<dyn Endpoint>, String> {
        let args = args.iter().map(|s| s.as_str()).collect::<Vec<_>>();
        if let Ok((host, port, Some(path))) = parse_host_port_args(&args, 80, false, None) {
            Ok(Box::new(IpcEndpoint::new(&path)))
        } else {
            Err("Invalid arguments for ipc endpoint".to_string())
        }
    }
    
    fn read(&self, _data: &[u8]) -> Result<Box<dyn Endpoint>, String> {
        Err("Not implemented".to_string())
    }
    
    fn clone_box(&self) -> Box<dyn EndpointFactory> {
        Box::new(Self)
    }
}

// ============================================================================
// IPC Endpoint Listener
// ============================================================================

/// IPC Endpoint Listener
struct IpcEndpointListener {
    endpoint: Box<dyn Endpoint>,
    #[cfg(unix)]
    listener: tokio::net::UnixListener,
    #[cfg(windows)]
    listener: Arc<tokio::sync::Mutex<tokio::net::windows::named_pipe::NamedPipeServer>>,
    pipe_name: String,
}

impl IpcEndpointListener {
    async fn new(path: &str) -> Result<Arc<dyn EndpointListener>, std::io::Error> {
        let endpoint = Box::new(IpcEndpoint::new(path));
        
        #[cfg(unix)]
        {
            let listener = create_ipc_listener(path)?;
            info!("IPC listener bound to {}", path);
            Ok(Arc::new(Self {
                endpoint,
                listener,
                pipe_name: String::new(), // Not used on Unix
            }))
        }
        
        #[cfg(windows)]
        {
            let listener = create_ipc_listener(path)?;
            info!("IPC named pipe listener created: {}", path);
            Ok(Arc::new(Self {
                endpoint,
                listener: Arc::new(tokio::sync::Mutex::new(listener)),
                pipe_name: path.to_string(),
            }))
        }
    }
}

#[async_trait]
impl EndpointListener for IpcEndpointListener {
    fn endpoint(&self) -> &dyn Endpoint {
        self.endpoint.as_ref()
    }

    async fn run_accept_loop(
        self: Arc<Self>,
        adapter: Arc<ObjectAdapter>,
    ) -> std::io::Error {
        #[cfg(unix)]
        {
            loop {
                match self.listener.accept().await {
                    Ok((stream, _addr)) => {
                        let adapter_clone = Arc::clone(&adapter);
                        let path = self.endpoint.to_string();

                        tokio::spawn(async move {
                            let transport = create_ipc_transport_from_stream(stream, path);
                            adapter_clone.handle_transport(transport).await;
                        });
                    }
                    Err(e) => {
                        error!("IPC accept error: {}", e);
                        tokio::time::sleep(std::time::Duration::from_secs(1)).await;
                    }
                }
            }
        }
        
        #[cfg(windows)]
        {
            use tokio::net::windows::named_pipe::ServerOptions;
            
            loop {
                let pipe_name;
                let path;
                
                {
                    pipe_name = self.pipe_name.clone();
                    path = self.endpoint.to_string();
                }
                
                // Wait for client to connect
                info!("IPC: waiting for named pipe client");
                {
                    let mut listener = self.listener.lock().await;
                    if let Err(e) = listener.connect().await {
                        error!("IPC named pipe accept error: {}", e);
                        tokio::time::sleep(std::time::Duration::from_secs(1)).await;
                        continue;
                    }
                }
                
                info!("IPC: client connected to named pipe");
                
                // Create new server for next connection
                let new_server = match ServerOptions::new().create(&pipe_name) {
                    Ok(server) => server,
                    Err(e) => {
                        error!("Failed to create next named pipe server: {}", e);
                        tokio::time::sleep(std::time::Duration::from_secs(1)).await;
                        continue;
                    }
                };
                
                // Replace listener
                {
                    let mut listener = self.listener.lock().await;
                    *listener = new_server;
                }
                
                // Handle connection
                let adapter_clone = Arc::clone(&adapter);
                let pipe_name_clone = pipe_name.clone();
                
                tokio::spawn(async move {
                    info!("Handling IPC connection: {}", pipe_name_clone);
                    // Note: Windows named pipe requires different transport creation
                    // This needs the interprocess crate or a custom implementation
                    error!("Windows IPC transport handling not yet implemented");
                });
            }
        }
    }
    
    async fn close(&self) -> Result<(), std::io::Error> {
        info!("Closing IPC endpoint listener for {}", self.endpoint);
        // UnixListener and NamedPipeServer will be closed when dropped
        // No explicit close needed, just log
        Ok(())
    }
}
