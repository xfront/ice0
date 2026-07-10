//! Ice Router and Locator services
//!
//! Standard Ice interfaces for routing and service location.
//! Uses #[ice_service] macro for type-safe RPC.
//!
//! Based on ZeroC Ice specifications:
//! - https://github.com/zeroc-ice/ice/blob/main/slice/Ice/Router.ice
//! - https://github.com/zeroc-ice/ice/blob/main/slice/Ice/Locator.ice

use crate::proxy::ObjectPrx;
use crate::identity::Identity;
use crate::context::Context;

// ============================================================================
// Router Service - Ice::Router
// ============================================================================

/// Ice::Router interface for request routing
#[ice_service(crate_path = "crate")]
pub trait Router {
    /// Get client proxy and routing table status
    async fn get_client_proxy() -> (Option<ObjectPrx>, bool);
    
    /// Get server proxy for bidirectional adapters
    async fn get_server_proxy() -> Option<ObjectPrx>;
    
    /// Add proxies to routing table
    async fn add_proxies(proxies: Vec<ObjectPrx>) -> Vec<ObjectPrx>;
}

/// Ice::RouterFinder - discover Router via fixed identity
#[ice_service(crate_path = "crate")]
pub trait RouterFinder {
    /// Get associated Router proxy
    async fn get_router() -> ObjectPrx;
}

// ============================================================================
// Locator Service - Ice::Locator  
// ============================================================================

/// Ice::Locator interface for object resolution
#[ice_service(crate_path = "crate")]
pub trait Locator {
    /// Find object by identity
    async fn find_object_by_id(id: Identity) -> Option<ObjectPrx>;
    
    /// Find adapter by ID
    async fn find_adapter_by_id(id: String) -> Option<ObjectPrx>;
    
    /// Get LocatorRegistry proxy
    async fn get_registry() -> Option<ObjectPrx>;
}

/// Ice::LocatorFinder - discover Locator via fixed identity
#[ice_service(crate_path = "crate")]
pub trait LocatorFinder {
    /// Get associated Locator proxy
    async fn get_locator() -> ObjectPrx;
}

// ============================================================================
// Default Implementations (Stubs)
// ============================================================================

/// Default Router implementation (Glacier2 should provide real implementation)
pub struct DefaultRouterImpl;

#[async_trait::async_trait]
impl Router for DefaultRouterImpl {
    async fn get_client_proxy(&self, _context: Context) -> (Option<ObjectPrx>, bool) {
        (None, false)
    }
    
    async fn get_server_proxy(&self, _context: Context) -> Option<ObjectPrx> {
        None
    }
    
    async fn add_proxies(&self, _context: Context, proxies: Vec<ObjectPrx>) -> Vec<ObjectPrx> {
        proxies
    }
}

/// Default RouterFinder implementation
pub struct DefaultRouterFinderImpl;

#[async_trait::async_trait]
impl RouterFinder for DefaultRouterFinderImpl {
    async fn get_router(&self, _context: Context) -> ObjectPrx {
        panic!("RouterFinder not configured");
    }
}

/// Default Locator implementation (IceGrid should provide real implementation)
pub struct DefaultLocatorImpl;

#[async_trait::async_trait]
impl Locator for DefaultLocatorImpl {
    async fn find_object_by_id(&self, _context: Context, _id: Identity) -> Option<ObjectPrx> {
        None
    }
    
    async fn find_adapter_by_id(&self, _context: Context, _id: String) -> Option<ObjectPrx> {
        None
    }
    
    async fn get_registry(&self, _context: Context) -> Option<ObjectPrx> {
        None
    }
}

/// Default LocatorFinder implementation
pub struct DefaultLocatorFinderImpl;

#[async_trait::async_trait]
impl LocatorFinder for DefaultLocatorFinderImpl {
    async fn get_locator(&self, _context: Context) -> ObjectPrx {
        panic!("LocatorFinder not configured");
    }
}
