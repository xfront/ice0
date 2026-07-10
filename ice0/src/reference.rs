//! Reference types for proxy management
//!
//! This module implements Ice-style Reference classes:
//! - ReferenceFactory: Creates and manages references
//! - RoutableReference: Supports routing through routers
//! - FixedReference: Fixed connection references for bidirectional RPC
//!
//! Based on ZeroC Ice architecture:
//! - Reference is the internal representation of an ObjectPrx
//! - Different reference types support different routing strategies

use std::sync::Arc;

use crate::identity::Identity;
use crate::endpoint::Endpoint;
use crate::proxy::{InvocationMode, MultiplexerTrait, ObjectPrx};
use crate::router::RouterPrx;

/// Reference trait - common interface for all reference types
pub trait Reference: Send + Sync {
    /// Get the object identity
    fn identity(&self) -> &Identity;
    
    /// Get the endpoints
    fn endpoints(&self) -> &[Box<dyn Endpoint>];
    
    /// Get the invocation mode
    fn mode(&self) -> InvocationMode;
    
    /// Get the router (if any)
    fn router(&self) -> Option<ObjectPrx>;
    
    /// Check if this is a fixed reference
    fn is_fixed(&self) -> bool;
    
    /// Clone the reference with a new identity
    fn change_identity(&self, identity: Identity) -> Arc<dyn Reference>;
    
    /// Clone the reference with new endpoints
    fn change_endpoints(&self, endpoints: Vec<Box<dyn Endpoint>>) -> Arc<dyn Reference>;
    
    /// Clone the reference with a new mode
    fn change_mode(&self, mode: InvocationMode) -> Arc<dyn Reference>;
    
    /// Clone the reference with a router
    fn change_router(&self, router: Option<ObjectPrx>) -> Arc<dyn Reference>;
    
    /// Convert to debug string
    fn to_string(&self) -> String;
}

/// RoutableReference - supports routing through a Router
/// 
/// This is the default reference type. It can be routed through a Router
/// if one is configured.
pub struct RoutableReference {
    /// Object identity
    identity: Identity,
    /// Endpoint addresses
    endpoints: Vec<Box<dyn Endpoint>>,
    /// Invocation mode
    mode: InvocationMode,
    /// Optional router for indirect routing
    router: Option<ObjectPrx>,
}

impl RoutableReference {
    /// Create a new routable reference
    pub fn new(identity: Identity, endpoints: Vec<Box<dyn Endpoint>>) -> Self {
        Self {
            identity,
            endpoints,
            mode: InvocationMode::Twoway,
            router: None,
        }
    }
    
    /// Create with router
    pub fn with_router(identity: Identity, endpoints: Vec<Box<dyn Endpoint>>, router: ObjectPrx) -> Self {
        Self {
            identity,
            endpoints,
            mode: InvocationMode::Twoway,
            router: Some(router),
        }
    }
    
    /// Check if this reference has a router
    pub fn is_routed(&self) -> bool {
        self.router.is_some()
    }
    
    /// Get the router
    pub fn get_router(&self) -> Option<&ObjectPrx> {
        self.router.as_ref()
    }
}

impl Reference for RoutableReference {
    fn identity(&self) -> &Identity {
        &self.identity
    }
    
    fn endpoints(&self) -> &[Box<dyn Endpoint>] {
        &self.endpoints
    }
    
    fn mode(&self) -> InvocationMode {
        self.mode
    }
    
    fn router(&self) -> Option<ObjectPrx> {
        self.router.clone()
    }
    
    fn is_fixed(&self) -> bool {
        false
    }
    
    fn change_identity(&self, identity: Identity) -> Arc<dyn Reference> {
        Arc::new(Self {
            identity,
            endpoints: self.endpoints.clone(),
            mode: self.mode,
            router: self.router.clone(),
        })
    }
    
    fn change_endpoints(&self, endpoints: Vec<Box<dyn Endpoint>>) -> Arc<dyn Reference> {
        Arc::new(Self {
            identity: self.identity.clone(),
            endpoints,
            mode: self.mode,
            router: self.router.clone(),
        })
    }
    
    fn change_mode(&self, mode: InvocationMode) -> Arc<dyn Reference> {
        Arc::new(Self {
            identity: self.identity.clone(),
            endpoints: self.endpoints.clone(),
            mode,
            router: self.router.clone(),
        })
    }
    
    fn change_router(&self, router: Option<ObjectPrx>) -> Arc<dyn Reference> {
        Arc::new(Self {
            identity: self.identity.clone(),
            endpoints: self.endpoints.clone(),
            mode: self.mode,
            router,
        })
    }
    
    fn to_string(&self) -> String {
        let mut s = format!("{}", self.identity);
        if !self.endpoints.is_empty() {
            s.push_str(" at ");
            for (i, ep) in self.endpoints.iter().enumerate() {
                if i > 0 {
                    s.push_str(", ");
                }
                s.push_str(&ep.to_string());
            }
        }
        if self.router.is_some() {
            s.push_str(" (routed)");
        }
        s
    }
}

/// FixedReference - bound to a specific connection
/// 
/// This reference type is used for bidirectional RPC where the connection
/// is already established and should not be changed.
pub struct FixedReference {
    /// Object identity
    identity: Identity,
    /// No endpoints (fixed to connection)
    /// Invocation mode (usually Twoway)
    mode: InvocationMode,
    /// The multiplexer for the fixed connection
    mux: Arc<dyn MultiplexerTrait>,
}

impl FixedReference {
    /// Create a new fixed reference
    pub fn new(identity: Identity, mux: Arc<dyn MultiplexerTrait>) -> Self {
        Self {
            identity,
            mode: InvocationMode::Twoway,
            mux,
        }
    }
    
    /// Get the multiplexer
    pub fn multiplexer(&self) -> &Arc<dyn MultiplexerTrait> {
        &self.mux
    }
}

impl Reference for FixedReference {
    fn identity(&self) -> &Identity {
        &self.identity
    }
    
    fn endpoints(&self) -> &[Box<dyn Endpoint>] {
        // Fixed references have no endpoints
        &[]
    }
    
    fn mode(&self) -> InvocationMode {
        self.mode
    }
    
    fn router(&self) -> Option<ObjectPrx> {
        // Fixed references cannot be routed
        None
    }
    
    fn is_fixed(&self) -> bool {
        true
    }
    
    fn change_identity(&self, identity: Identity) -> Arc<dyn Reference> {
        Arc::new(Self {
            identity,
            mode: self.mode,
            mux: self.mux.clone(),
        })
    }
    
    fn change_endpoints(&self, _endpoints: Vec<Box<dyn Endpoint>>) -> Arc<dyn Reference> {
        // Fixed references ignore endpoint changes
        Arc::new(Self {
            identity: self.identity.clone(),
            mode: self.mode,
            mux: self.mux.clone(),
        })
    }
    
    fn change_mode(&self, mode: InvocationMode) -> Arc<dyn Reference> {
        Arc::new(Self {
            identity: self.identity.clone(),
            mode,
            mux: self.mux.clone(),
        })
    }
    
    fn change_router(&self, _router: Option<ObjectPrx>) -> Arc<dyn Reference> {
        // Fixed references ignore router changes
        Arc::new(Self {
            identity: self.identity.clone(),
            mode: self.mode,
            mux: self.mux.clone(),
        })
    }
    
    fn to_string(&self) -> String {
        format!("{} (fixed)", self.identity)
    }
}

/// ReferenceFactory - creates and manages references
/// 
/// This factory creates the appropriate reference type based on the context:
/// - Direct proxies -> RoutableReference
/// - Routed proxies -> RoutableReference with router
/// - Fixed proxies -> FixedReference
pub struct ReferenceFactory {
    /// Default router (if any)
    default_router: Option<ObjectPrx>,
}


impl ReferenceFactory {
    /// Create a new reference factory
    pub fn new() -> Self {
        Self {
            default_router: None,
        }
    }
    /// Create with default router
    pub fn with_default_router(router: ObjectPrx) -> Self {
        Self {
            default_router: Some(router),
        }
    }
    
    /// Set the default router
    pub fn set_default_router(&mut self, router: Option<ObjectPrx>) {
        self.default_router = router;
    }
    
    /// Get the default router
    pub fn default_router(&self) -> Option<&ObjectPrx> {
        self.default_router.as_ref()
    }
    
    /// Create a routable reference
    pub fn create_routable(
        &self,
        identity: Identity,
        endpoints: Vec<Box<dyn Endpoint>>,
    ) -> Arc<dyn Reference> {
        let router = self.default_router.clone();
        Arc::new(RoutableReference {
            identity,
            endpoints,
            mode: InvocationMode::Twoway,
            router,
        })
    }
    
    /// Create a routable reference with explicit router
    pub fn create_routable_with_router(
        &self,
        identity: Identity,
        endpoints: Vec<Box<dyn Endpoint>>,
        router: ObjectPrx,
    ) -> Arc<dyn Reference> {
        Arc::new(RoutableReference::with_router(identity, endpoints, router))
    }
    
    /// Create a fixed reference
    pub fn create_fixed(
        &self,
        identity: Identity,
        mux: Arc<dyn MultiplexerTrait>,
    ) -> Arc<dyn Reference> {
        Arc::new(FixedReference::new(identity, mux))
    }
    
    /// Create a reference from an existing reference with new identity
    pub fn change_identity(&self, reference: &dyn Reference, identity: Identity) -> Arc<dyn Reference> {
        reference.change_identity(identity)
    }
    
    /// Create a reference with new endpoints
    pub fn change_endpoints(
        &self,
        reference: &dyn Reference,
        endpoints: Vec<Box<dyn Endpoint>>,
    ) -> Arc<dyn Reference> {
        reference.change_endpoints(endpoints)
    }
    
    /// Create a reference with new mode
    pub fn change_mode(&self, reference: &dyn Reference, mode: InvocationMode) -> Arc<dyn Reference> {
        reference.change_mode(mode)
    }
    
    /// Create a reference with router
    pub fn change_router(&self, reference: &dyn Reference, router: Option<ObjectPrx>) -> Arc<dyn Reference> {
        reference.change_router(router)
    }
}

impl Default for ReferenceFactory {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    
    #[test]
    fn test_routable_reference_creation() {
        let identity = Identity::new("TestService");
        let reference = RoutableReference::new(identity.clone(), vec![]);
        
        assert_eq!(reference.identity().name, "TestService");
        assert!(!reference.is_fixed());
        assert!(!reference.is_routed());
    }
    
    #[test]
    fn test_fixed_reference_creation() {
        // Note: This test would require a mock MultiplexerTrait
        // For now, just verify the struct compiles
        let _ = std::mem::size_of::<FixedReference>();
    }
    
    #[test]
    fn test_reference_factory() {
        let factory = ReferenceFactory::new();
        let identity = Identity::new("TestService");
        
        let reference = factory.create_routable(identity.clone(), vec![]);
        assert_eq!(reference.identity().name, "TestService");
        assert!(!reference.is_fixed());
    }
}
