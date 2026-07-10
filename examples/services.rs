//! Shared Service Definitions
//!
//! This file contains all public service interface definitions using #[ice_service] macro.
//! All examples import from this file to ensure consistent service definitions.

use serde::{Deserialize, Serialize};
use ice0::prelude::*;
use tracing::info;

// ============================================================================
// Service 1: Greeter
// ============================================================================
#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct Msg {
    pub from: String,
    pub to: String,
    pub msg: String,
}

/// Simple greeting service
#[ice_service]
pub trait Greeter {
    /// Greet a user by name
    async fn greet(name: Msg) -> String;

    /// Add two numbers
    async fn add(a: i32, b: i32) -> i32;
}

/// Greeter service implementation
pub struct GreeterImpl;

#[async_trait::async_trait]
impl Greeter for GreeterImpl {
    async fn greet(&self, _context: Context, name: Msg) -> String {
        format!("Hello, {:?}!", name)
    }

    async fn add(&self, _context: Context, a: i32, b: i32) -> i32 {
        a + b
    }
}

// ============================================================================
// Service 2: Calculator
// ============================================================================

/// Calculator service with mathematical operations
#[ice_service]
pub trait Calculator {
    /// Add two numbers
    async fn add(a: i32, b: i32) -> i32;

    /// Multiply two numbers
    async fn multiply(a: i32, b: i32) -> i32;

    /// Calculate fibonacci number
    async fn fibonacci(n: u32) -> u64;
}

/// Calculator service implementation
pub struct CalculatorImpl;

#[async_trait::async_trait]
impl Calculator for CalculatorImpl {
    async fn add(&self, _context: Context, a: i32, b: i32) -> i32 {
        info!("[Calculator Server] add(a={}, b={})", a, b);
        let result = a + b;
        info!("[Calculator Server] add result = {}", result);
        result
    }

    async fn multiply(&self, _context: Context, a: i32, b: i32) -> i32 {
        a * b
    }

    async fn fibonacci(&self, _context: Context, n: u32) -> u64 {
        fn fib(n: u64) -> u64 {
            if n <= 1 {
                return n;
            }
            let mut a = 0u64;
            let mut b = 1u64;
            for _ in 2..=n {
                let temp = a + b;
                a = b;
                b = temp;
            }
            b
        }
        fib(n as u64)
    }
}

// ============================================================================
// Service 3: GreeterWithCallback (Bidirectional RPC)
// ============================================================================

/// Greeter service with callback support for bidirectional RPC
#[ice_service]
pub trait GreeterWithCallback {
    /// Greet with callback notification
    async fn greet_with_callback(name: String, callback_identity: String) -> String;
}

/// GreeterWithCallback service implementation
pub struct GreeterWithCallbackImpl;

#[async_trait::async_trait]
impl GreeterWithCallback for GreeterWithCallbackImpl {
    async fn greet_with_callback(
        &self,
        _context: Context,
        name: String,
        callback_identity: String,
    ) -> String {
        format!("Hello, {}! Callback sent to {}", name, callback_identity)
    }
}

// ============================================================================
// Service 4: EventCallback (Callback Endpoint)
// ============================================================================

/// Event callback service for bidirectional RPC
#[ice_service]
pub trait EventCallback {
    /// Handle an event notification
    async fn on_event(event: String) -> String;

    /// Handle progress notification
    async fn on_progress(percent: u32) -> String;
}

/// EventCallback service implementation
pub struct EventCallbackImpl;

#[async_trait::async_trait]
impl EventCallback for EventCallbackImpl {
    async fn on_event(&self, _context: Context, event: String) -> String {
        info!("[Client Callback] 📨 Event: {}", event);
        format!("✓ Client received event: {}", event)
    }

    async fn on_progress(&self, _context: Context, percent: u32) -> String {
        info!("[Client Callback] 📊 Progress: {}%", percent);
        format!("✓ Client received progress: {}%", percent)
    }
}
