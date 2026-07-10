//! Message codec for encoding/decoding Message structs
//!
//! This codec uses bincode for serialization and implements a simple length-prefix framing:
//! - 4 bytes: message length (little-endian u32)
//! - N bytes: bincode-encoded Message

use bytes::{BytesMut, Buf, BufMut};
use tokio_util::codec::{Encoder, Decoder};
use crate::message::Message;

/// Maximum message size (64MB)
const MAX_MESSAGE_SIZE: usize = 64 * 1024 * 1024;

/// Codec for encoding and decoding Message structs
#[derive(Debug, Clone, Default)]
pub struct MessageCodec;

/// Backward compatibility alias
pub type FrameCodec = MessageCodec;

impl MessageCodec {
    /// Create a new MessageCodec
    pub fn new() -> Self {
        Self::default()
    }
}

impl Encoder<Message> for MessageCodec {
    type Error = std::io::Error;

    fn encode(&mut self, message: Message, dst: &mut BytesMut) -> Result<(), Self::Error> {
        // Serialize message to bytes using bincode
        let encoded = bincode::serialize(&message)
            .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))?;
        
        let len = encoded.len();
        
        // Debug: print encoded size
        // eprintln!("Encoding message: {} bytes", len);
        
        // Check message size
        if len > MAX_MESSAGE_SIZE {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!("Message too large: {} bytes (max: {})", len, MAX_MESSAGE_SIZE),
            ));
        }
        
        // Reserve space for length prefix + message
        dst.reserve(4 + len);
        
        // Write length prefix (u32 little-endian)
        dst.put_u32(len as u32);
        
        // Write message bytes
        dst.put_slice(&encoded);
        
        Ok(())
    }
}

impl Decoder for MessageCodec {
    type Item = Message;
    type Error = std::io::Error;

    fn decode(&mut self, src: &mut BytesMut) -> Result<Option<Self::Item>, Self::Error> {
        // Need at least 4 bytes for length prefix
        if src.len() < 4 {
            return Ok(None);
        }
        
        // Read length prefix without consuming bytes
        let len = u32::from_be_bytes([src[0], src[1], src[2], src[3]]) as usize;
        
        // Debug
        // eprintln!("Decoding: buffer_len={}, declared_len={}", src.len(), len);
        
        // Validate message size
        if len > MAX_MESSAGE_SIZE {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!("Message too large: {} bytes (max: {})", len, MAX_MESSAGE_SIZE),
            ));
        }
        
        // Check if we have the full message
        if src.len() < 4 + len {
            return Ok(None);
        }
        
        // Advance past the length prefix
        src.advance(4);
        
        // Extract message bytes
        let message_bytes = src.split_to(len);
        
        // Deserialize message
        let message = bincode::deserialize(&message_bytes)
            .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))?;
        
        Ok(Some(message))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::message::{MessageHeader, MessageType};
    
    #[test]
    fn test_encode_decode() {
        let mut codec = MessageCodec;
        let mut buffer = BytesMut::new();
        
        // Create a test message
        let message = Message {
            header: MessageHeader {
                message_type: MessageType::Request,
                message_id: 1,
                stream_id: 0,
                service: "TestService".to_string(),
                method: "testMethod".to_string(),
                deadline: None,
                content_length: 5,
            },
            payload: b"hello".to_vec(),
        };
        
        // Encode
        codec.encode(message.clone(), &mut buffer).unwrap();
        
        // Decode
        let decoded = codec.decode(&mut buffer).unwrap().unwrap();
        
        // Verify
        assert_eq!(decoded.header.message_type, MessageType::Request);
        assert_eq!(decoded.header.message_id, 1);
        assert_eq!(decoded.header.service, "TestService");
        assert_eq!(decoded.payload, b"hello");
    }
    
    #[test]
    fn test_partial_decode() {
        let mut codec = MessageCodec;
        let mut buffer = BytesMut::new();
        
        let message = Message {
            header: MessageHeader {
                message_type: MessageType::Ping,
                message_id: 0,
                stream_id: 0,
                service: String::new(),
                method: String::new(),
                deadline: None,
                content_length: 0,
            },
            payload: Vec::new(),
        };
        
        // Encode
        codec.encode(message, &mut buffer).unwrap();
        
        // Clone buffer for partial test
        let mut partial = buffer.clone();
        // Truncate to simulate incomplete data
        partial.truncate(2);
        assert!(codec.decode(&mut partial).unwrap().is_none());
        
        // Decode with complete data
        let decoded = codec.decode(&mut buffer).unwrap().unwrap();
        assert_eq!(decoded.header.message_type, MessageType::Ping);
    }
}
