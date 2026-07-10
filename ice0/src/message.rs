//! Message types for the RPC protocol

use serde::{Deserialize, Serialize};
use std::time::Duration;

/// Unique identifier for messages
pub type MessageId = u64;

/// Unique identifier for streams within a connection
pub type StreamId = u32;

/// Type of message
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[repr(u8)]
pub enum MessageType {
    /// Unary request
    Request = 0,
    /// Unary response
    Response = 1,
    /// Streaming data
    StreamData = 2,
    /// Stream opened
    StreamOpen = 3,
    /// Stream closed
    StreamClose = 4,
    /// Cancel request
    Cancel = 5,
    /// Ping/pong for keepalive
    Ping = 6,
    Pong = 7,
    /// Connection-level error
    Error = 8,
}

/// Message header
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MessageHeader {
    /// Message type
    pub message_type: MessageType,
    /// Unique message ID
    pub message_id: MessageId,
    /// Stream ID (0 for connection-level messages)
    pub stream_id: StreamId,
    /// Service name
    pub service: String,
    /// Method name
    pub method: String,
    /// Deadline for request (optional)
    pub deadline: Option<Duration>,
    /// Content length
    pub content_length: usize,
}

/// Complete message with header and payload
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Message {
    pub header: MessageHeader,
    pub payload: Vec<u8>,
}

/// RPC request
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Request {
    /// Request ID
    pub id: MessageId,
    /// Service name
    pub service: String,
    /// Method name
    pub method: String,
    /// Serialized arguments
    pub args: Vec<u8>,
    /// Optional deadline
    pub deadline: Option<Duration>,
}

/// RPC response
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Response {
    /// Request ID this responds to
    pub request_id: MessageId,
    /// Serialized result (Ok or Err)
    pub result: Result<Vec<u8>, String>,
}

/// Streaming message
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StreamMessage {
    /// Stream ID
    pub stream_id: StreamId,
    /// Message sequence number
    pub sequence: u64,
    /// Whether this is the final message
    pub is_final: bool,
    /// Payload data
    pub data: Vec<u8>,
}

impl MessageHeader {
    /// Create a new request header
    pub fn request(message_id: MessageId, stream_id: StreamId, service: String, method: String, content_length: usize) -> Self {
        Self {
            message_type: MessageType::Request,
            message_id,
            stream_id,
            service,
            method,
            content_length,
            deadline: None,
        }
    }

    /// Create a new response header
    pub fn response(message_id: MessageId, stream_id: StreamId, content_length: usize) -> Self {
        Self {
            message_type: MessageType::Response,
            message_id,
            stream_id,
            service: String::new(),
            method: String::new(),
            content_length,
            deadline: None,
        }
    }

    /// Create a stream data header
    pub fn stream_data(stream_id: StreamId, content_length: usize) -> Self {
        Self {
            message_type: MessageType::StreamData,
            message_id: 0,
            stream_id,
            service: String::new(),
            method: String::new(),
            content_length,
            deadline: None,
        }
    }
}

impl Message {
    /// Create a new request message
    pub fn request(message_id: MessageId, stream_id: StreamId, service: String, method: String, payload: Vec<u8>) -> Self {
        let content_length = payload.len();
        Self {
            header: MessageHeader::request(message_id, stream_id, service, method, content_length),
            payload,
        }
    }

    /// Create a new response message
    pub fn response(message_id: MessageId, stream_id: StreamId, payload: Vec<u8>) -> Self {
        let content_length = payload.len();
        Self {
            header: MessageHeader::response(message_id, stream_id, content_length),
            payload,
        }
    }

    /// Create a new error message
    pub fn error(message_id: MessageId, stream_id: StreamId, error_message: String) -> Self {
        let payload = error_message.into_bytes();
        let content_length = payload.len();
        Self {
            header: MessageHeader::response(message_id, stream_id, content_length),
            payload,
        }
    }

    /// Serialize the message to bytes
    pub fn to_bytes(&self) -> Result<Vec<u8>, bincode::Error> {
        bincode::serialize(self)
    }

    /// Deserialize message from bytes
    pub fn from_bytes(bytes: &[u8]) -> Result<Self, bincode::Error> {
        bincode::deserialize(bytes)
    }
}
