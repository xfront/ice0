//!  Servant Dispatch - AMD (hronous Method Dispatch)
//!
//! Inspired by ZeroC Ice's async dispatch pattern.
//! Servants can process requests asynchronously without blocking threads.

use std::collections::HashMap;
use std::sync::Arc;

use async_trait::async_trait;
use tokio::sync::{oneshot, RwLock};
use tracing::{debug, info};

use crate::adapter::{Servant, RequestContext, DispatchError};
use crate::identity::Identity;
// Note: Error type from ice crate

///  AMD result handler
/// 
/// Similar to Ice AMD callback - allows servants to complete requests asynchronously
pub struct AMDResult {
    tx: Option<oneshot::Sender<std::result::Result<Vec<u8>, DispatchError>>>,
}

impl AMDResult {
    fn new(tx: oneshot::Sender<std::result::Result<Vec<u8>, DispatchError>>) -> Self {
        Self { tx: Some(tx) }
    }

    /// Complete the request with success
    pub async fn ok(self, response: Vec<u8>) {
        if let Some(tx) = self.tx {
            let _ = tx.send(Ok(response));
        }
    }

    /// Complete the request with error
    pub async fn error(self, error: DispatchError) {
        if let Some(tx) = self.tx {
            let _ = tx.send(Err(error));
        }
    }
    
    /// Send result (for internal use)
    pub async fn send_result(self, result: std::result::Result<Vec<u8>, DispatchError>) {
        if let Some(tx) = self.tx {
            let _ = tx.send(result);
        }
    }
}

///  servant trait with AMD support
/// Servant trait for AMD (hronous Method Dispatch)
/// 
/// Similar to Ice's AMD pattern where servants can dispatch asynchronously
#[async_trait]
pub trait AMDServant: Send + Sync + 'static {
    /// Dispatch a request asynchronously (AMD pattern)
    async fn dispatch_amd(
        &self,
        identity: Identity,
        operation: String,
        request: Vec<u8>,
        context: RequestContext,
        amd_result: AMDResult,
    );
}

/// Wrapper to convert Servant to Dispatch trait
pub struct ServantWrapper<S: Servant> {
    servant: Arc<S>,
}

impl<S: Servant> ServantWrapper<S> {
    pub fn new(servant: Arc<S>) -> Arc<Self> {
        Arc::new(Self { servant })
    }
}

#[async_trait]
impl<S: Servant> Servant for ServantWrapper<S> {
    async fn dispatch(
        &self,
        identity: &Identity,
        operation: &str,
        request: Vec<u8>,
        context: RequestContext,
    ) -> std::result::Result<Vec<u8>, DispatchError> {
        // Call dispatch directly
        self.servant
            .dispatch(
                identity,
                operation,
                request,
                context,
            )
            .await
    }
}

/// Operation handler for async dispatch
pub type OperationHandler = Arc<
    dyn Fn(Vec<u8>, RequestContext, AMDResult) -> futures::future::BoxFuture<'static, ()>
        + Send
        + Sync,
>;

/// Registry for async operation handlers
pub struct AMDOperationRegistry {
    handlers: RwLock<HashMap<String, OperationHandler>>,
}

impl AMDOperationRegistry {
    pub fn new() -> Self {
        Self {
            handlers: RwLock::new(HashMap::new()),
        }
    }

    /// Register an async operation handler
    pub async fn register<F, Fut>(&self, operation: impl Into<String>, handler: F)
    where
        F: Fn(Vec<u8>, RequestContext, AMDResult) -> Fut + Send + Sync + 'static,
        Fut: std::future::Future<Output = ()> + Send + 'static,
    {
        let boxed_handler: OperationHandler = Arc::new(move |request, context, amd| {
            Box::pin(handler(request, context, amd))
        });

        self.handlers
            .write()
            .await
            .insert(operation.into(), boxed_handler);

        info!("Registered async operation handler");
    }

    /// Get handler for operation
    pub async fn get_handler(&self, operation: &str) -> Option<OperationHandler> {
        self.handlers.read().await.get(operation).cloned()
    }

    /// Check if operation is registered
    pub async fn has_operation(&self, operation: &str) -> bool {
        self.handlers.read().await.contains_key(operation)
    }

    /// Get all registered operations
    pub async fn operations(&self) -> Vec<String> {
        self.handlers.read().await.keys().cloned().collect()
    }
}

impl Default for AMDOperationRegistry {
    fn default() -> Self {
        Self::new()
    }
}

/// Base async servant with operation registry
pub struct BaseAMDServant {
    identity: Identity,
    registry: Arc<AMDOperationRegistry>,
}

impl BaseAMDServant {
    pub fn new(identity: Identity, registry: Arc<AMDOperationRegistry>) -> Self {
        Self { identity, registry }
    }

    pub fn identity(&self) -> &Identity {
        &self.identity
    }

    pub fn registry(&self) -> &Arc<AMDOperationRegistry> {
        &self.registry
    }
}

#[async_trait]
impl AMDServant for BaseAMDServant {
    async fn dispatch_amd(
        &self,
        identity: Identity,
        operation: String,
        request: Vec<u8>,
        context: RequestContext,
        amd_result: AMDResult,
    ) {
        debug!(
            "AMD dispatch: {}.{}, request size: {}",
            identity,
            operation,
            request.len()
        );

        if let Some(handler) = self.registry.get_handler(&operation).await {
            // Execute handler asynchronously
            handler(request, context, amd_result).await;
        } else {
            amd_result
                .error(DispatchError::OperationNotFound(operation))
                .await;
        }
    }
}

///  servant with automatic serialization/deserialization
pub trait TypedAMDServant: Send + Sync + 'static {
    /// Request type
    type Request: serde::de::DeserializeOwned + Send;
    /// Response type
    type Response: serde::Serialize + Send;

    /// Handle request with typed parameters
    async fn handle(
        &self,
        identity: &Identity,
        operation: &str,
        request: Self::Request,
        context: &RequestContext,
    ) -> std::result::Result<Self::Response, DispatchError>;
}

/// Wrapper for typed async servant
pub struct TypedAMDServantWrapper<T: TypedAMDServant> {
    servant: Arc<T>,
    registry: Arc<AMDOperationRegistry>,
}

impl<T: TypedAMDServant> TypedAMDServantWrapper<T> {
    pub fn new(servant: Arc<T>) -> Arc<Self> {
        let registry = Arc::new(AMDOperationRegistry::new());
        let wrapper = Arc::new(Self {
            servant: servant.clone(),
            registry: registry.clone(),
        });

        wrapper
    }

    pub fn registry(&self) -> &Arc<AMDOperationRegistry> {
        &self.registry
    }
}

/// Macro to register typed operations
#[macro_export]
macro_rules! register_typed_operation {
    ($servant:expr, $operation:expr, $handler:expr) => {
        let servant_ref = $servant.clone();
        $servant
            .registry()
            .register($operation, move |request_bytes, context, amd| {
                let servant = servant_ref.clone();
                async move {
                    // Deserialize request
                    let request: <$handler as TypedHandler>::Request =
                        match bincode::deserialize(&request_bytes) {
                            Ok(req) => req,
                            Err(e) => {
                                amd.error(DispatchError::Serialization(e.to_string()))
                                    .await;
                                return;
                            }
                        };

                    // Create identity
                    let identity = Identity::new("unknown");

                    // Call handler
                    match servant
                        .handle(
                            &identity,
                            $operation,
                            request,
                            &context,
                        )
                        .await
                    {
                        Ok(response) => {
                            // Serialize response
                            match bincode::serialize(&response) {
                                Ok(bytes) => amd.ok(bytes).await,
                                Err(e) => {
                                    amd.error(DispatchError::Serialization(e.to_string()))
                                        .await;
                                }
                            }
                        }
                        Err(e) => {
                            amd.error(e).await;
                        }
                    }
                }
            })
            .await;
    };
}

/// Typed handler trait
pub trait TypedHandler: Send + Sync + 'static {
    type Request: serde::de::DeserializeOwned + Send;
    type Response: serde::Serialize + Send;

    fn handle(
        &self,
        request: Self::Request,
        context: &RequestContext,
    ) -> impl std::future::Future<Output = std::result::Result<Self::Response, DispatchError>>
        + Send;
}

///  servant pool for concurrent request handling
pub struct AMDServantPool {
    servants: RwLock<HashMap<Identity, Arc<dyn AMDServant>>>,
    max_concurrent: usize,
    active_requests: Arc<RwLock<usize>>,
}

impl AMDServantPool {
    pub fn new(max_concurrent: usize) -> Self {
        Self {
            servants: RwLock::new(HashMap::new()),
            max_concurrent,
            active_requests: Arc::new(RwLock::new(0)),
        }
    }

    /// Add servant to pool
    pub async fn add_servant(&self, identity: Identity, servant: Arc<dyn AMDServant>) {
        self.servants.write().await.insert(identity, servant);
    }

    /// Remove servant from pool
    pub async fn remove_servant(&self, identity: &Identity) -> Option<Arc<dyn AMDServant>> {
        self.servants.write().await.remove(identity)
    }

    /// Dispatch request with concurrency control
    pub async fn dispatch(
        &self,
        identity: Identity,
        operation: String,
        request: Vec<u8>,
        context: RequestContext,
        amd_result: AMDResult,
    ) {
        // Check concurrency limit
        {
            let active = self.active_requests.read().await;
            if *active >= self.max_concurrent {
                amd_result
                    .error(DispatchError::Unknown("Too many concurrent requests".to_string()))
                    .await;
                return;
            }
        }

        // Increment active requests
        {
            let mut active = self.active_requests.write().await;
            *active += 1;
        }

        // Find servant
        let servant = {
            let servants = self.servants.read().await;
            servants.get(&identity).cloned()
        };

        match servant {
            Some(s) => {
                // Use AMD dispatch
                let (tx, rx) = oneshot::channel();
                let amd = AMDResult::new(tx);
                
                s.dispatch_amd(identity, operation, request, context, amd)
                    .await;
                
                // Wait for result and send via amd_result
                if let Ok(result) = rx.await {
                    amd_result.send_result(result).await;
                }
            }
            None => {
                amd_result
                    .error(DispatchError::ObjectNotFound(identity.to_string()))
                    .await;
            }
        }

        // Decrement active requests
        {
            let mut active = self.active_requests.write().await;
            *active -= 1;
        }
    }

    /// Get active request count
    pub async fn active_count(&self) -> usize {
        *self.active_requests.read().await
    }

    /// Get servant count
    pub async fn servant_count(&self) -> usize {
        self.servants.read().await.len()
    }
}

///  request processor - processes requests in background tasks
pub struct AMDRequestProcessor {
    pool: Arc<AMDServantPool>,
    task_handles: RwLock<Vec<tokio::task::JoinHandle<()>>>,
}

impl AMDRequestProcessor {
    pub fn new(pool: Arc<AMDServantPool>) -> Self {
        Self {
            pool,
            task_handles: RwLock::new(Vec::new()),
        }
    }

    /// Start processing requests
    pub async fn start(&self, num_workers: usize) {
        let mut handles = Vec::new();

        for i in 0..num_workers {
            let _pool = self.pool.clone();
            let handle = tokio::spawn(async move {
                info!(" worker {} started", i);
                // Worker loop would process from a queue here
                loop {
                    tokio::time::sleep(std::time::Duration::from_secs(1)).await;
                }
            });
            handles.push(handle);
        }

        *self.task_handles.write().await = handles;
        info!("Started {} async workers", num_workers);
    }

    /// Stop processing
    pub async fn stop(&self) {
        let mut handles = self.task_handles.write().await;
        for handle in handles.drain(..) {
            handle.abort();
        }
        info!("Stopped async workers");
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn test_amd_result() {
        let (tx, rx) = oneshot::channel();
        let amd = AMDResult::new(tx);

        amd.ok(vec![1, 2, 3]).await;

        let result = rx.await.unwrap();
        assert!(result.is_ok());
        assert_eq!(result.unwrap(), vec![1, 2, 3]);
    }

    #[tokio::test]
    async fn test_operation_registry() {
        let registry = Arc::new(AMDOperationRegistry::new());

        registry
            .register("test_op", |_request, _context, amd| {
                Box::pin(async move {
                    amd.ok(vec![42]).await;
                })
            })
            .await;

        assert!(registry.has_operation("test_op").await);
        assert_eq!(registry.operations().await.len(), 1);
    }

    #[tokio::test]
    async fn test_servant_pool() {
        let pool = Arc::new(AMDServantPool::new(10));
        assert_eq!(pool.active_count().await, 0);
        assert_eq!(pool.servant_count().await, 0);
    }
}
