//! Client-side callback registry for bidirectional RPC
//!
//! Allows clients to register servants that can be called by the server
//! over the same connection.

use std::sync::Arc;
use dashmap::DashMap;
use tracing::{info, debug, warn, error};

use crate::identity::Identity;
use crate::adapter::{Servant, RequestContext};
use crate::message::Message;
use crate::proxy::MultiplexerTrait;

/// Registry for client-side callback servants
pub struct CallbackRegistry {
    /// Registered callback servants
    servants: Arc<DashMap<Identity, Arc<dyn Servant>>>,
}

impl CallbackRegistry {
    /// Create a new callback registry
    pub fn new() -> Self {
        Self {
            servants: Arc::new(DashMap::new()),
        }
    }

    /// Register a callback servant
    pub fn register(&self, identity: Identity, servant: Arc<dyn Servant>) {
        info!("Registering callback servant: {}", identity);
        self.servants.insert(identity, servant);
    }

    /// Unregister a callback servant
    pub fn unregister(&self, identity: &Identity) {
        info!("Unregistering callback servant: {}", identity);
        self.servants.remove(identity);
    }

    /// Handle incoming request from server
    /// 
    /// This should be called when the client's Multiplexer receives a Request message.
    pub async fn handle_request(
        &self,
        message: Message,
        mux: Arc<dyn MultiplexerTrait>,
    ) -> Result<(), std::io::Error> {
        let identity = Identity::new(&message.header.service);
        let operation = message.header.method.clone();
        let request_id = message.header.message_id;
        let request_data = message.payload;

        debug!(
            "Handling callback request: identity={}, operation={}, request_id={}",
            identity, operation, request_id
        );

        // Find servant
        let servant = match self.servants.get(&identity) {
            Some(entry) => entry.value().clone(),
            None => {
                warn!("Callback servant not found: {}", identity);
                // Send error response
                let error_msg = format!("Callback servant not found: {}", identity);
                Self::send_error_response(&mux, request_id, &error_msg).await?;
                return Ok(());
            }
        };

        // Create request context
        let context = RequestContext::new()
            .with_request_id(request_id);

        // Dispatch to servant
        match servant.dispatch(&identity, &operation, request_data, context).await {
            Ok(response_data) => {
                debug!("Callback request completed successfully");

                // Send response
                let response_msg = Message::response(
                    request_id,
                    0, // stream_id
                    response_data,
                );

                if let Err(e) = mux.send_message(response_msg).await {
                    error!("Failed to send callback response: {}", e);
                    return Err(e);
                }
            }
            Err(e) => {
                error!("Callback dispatch error: {}", e);

                // Send error response
                let error_msg = format!("Callback dispatch error: {}", e);
                Self::send_error_response(&mux, request_id, &error_msg).await?;
            }
        }

        Ok(())
    }

    /// Send error response to server
    async fn send_error_response(
        mux: &Arc<dyn MultiplexerTrait>,
        request_id: u64,
        error_msg: &str,
    ) -> Result<(), std::io::Error> {
        let error_response = Message::error(
            request_id,
            0, // stream_id
            error_msg.to_string(),
        );

        mux.send_message(error_response).await
    }

    /// Get number of registered servants
    pub fn servant_count(&self) -> usize {
        self.servants.len()
    }
}

impl Default for CallbackRegistry {
    fn default() -> Self {
        Self::new()
    }
}
