//! Request context with deadline and tracing support

use std::time::{Duration, Instant};

/// Context for RPC requests
/// 
/// Carries metadata about the request including deadlines and tracing information.
/// Context is automatically propagated when a server makes outbound RPC calls.
#[derive(Debug, Clone)]
pub struct Context {
    /// Request deadline (optional)
    pub deadline: Option<Instant>,
    
    /// Trace ID for distributed tracing
    pub trace_id: Option<String>,
    
    /// Parent span ID
    pub span_id: Option<String>,
    
    /// Whether cancellation has been requested
    pub cancelled: bool,
}

impl Context {
    /// Create a new context with default settings
    pub fn new() -> Self {
        Self {
            deadline: None,
            trace_id: None,
            span_id: None,
            cancelled: false,
        }
    }

    /// Create a context with the current time plus a timeout
    pub fn with_timeout(timeout: Duration) -> Self {
        Self {
            deadline: Some(Instant::now() + timeout),
            ..Default::default()
        }
    }

    /// Set the deadline
    pub fn with_deadline(mut self, deadline: Instant) -> Self {
        self.deadline = Some(deadline);
        self
    }

    /// Set trace ID
    pub fn with_trace_id(mut self, trace_id: String) -> Self {
        self.trace_id = Some(trace_id);
        self
    }

    /// Set span ID
    pub fn with_span_id(mut self, span_id: String) -> Self {
        self.span_id = Some(span_id);
        self
    }

    /// Check if deadline has passed
    pub fn is_expired(&self) -> bool {
        self.deadline.map(|d| Instant::now() > d).unwrap_or(false)
    }

    /// Get remaining time until deadline
    pub fn deadline_remaining(&self) -> Option<Duration> {
        self.deadline.map(|d| {
            if d > Instant::now() {
                d - Instant::now()
            } else {
                Duration::ZERO
            }
        })
    }

    /// Mark context as cancelled
    pub fn cancel(&mut self) {
        self.cancelled = true;
    }

    /// Check if cancelled
    pub fn is_cancelled(&self) -> bool {
        self.cancelled
    }
}

impl Default for Context {
    fn default() -> Self {
        Self::new()
    }
}

/// Get the current context (for use in server handlers)
pub fn current() -> Context {
    Context::new()
}
