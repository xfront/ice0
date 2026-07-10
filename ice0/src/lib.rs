//! # Ice RPC Framework - Fully Async API
//!
//! A fully asynchronous RPC framework inspired by ZeroC Ice,
//! with connection multiplexing over TCP/UDP.

// Core modules from ice-core
pub mod adapter;
pub mod callback;
pub mod codec;
pub mod communicator;
pub mod dispatch;
pub mod endpoint;
pub mod endpoints;
pub mod identity;
pub mod instance;
pub mod locator;
pub mod message;
pub mod mux;
pub mod proxy;
pub mod properties;
pub mod reference;
pub mod router;
pub mod servant_manager;
// TODO: Re-enable once macro issues are resolved
// pub mod router_service;
pub mod tls_config;
pub mod transport;

// Framework modules from ice
pub mod context;
pub mod error;

// Re-export core types
pub use adapter::{
    DispatchError, ObjectAdapter, RequestContext, Servant, ServantLocator,
};
pub use servant_manager::ServantManager;
pub use locator::{Locator, LocatorFinder, LocatorRegistry, LocatorManager};
pub use properties::{Properties, ObjectAdapterConfig};
pub use dispatch::{AMDServantPool, AMDResult, TypedAMDServant, TypedHandler};
pub use communicator::{Communicator, CommunicatorBuilder};
pub use endpoint::{Endpoint, EndpointFactory, EndpointFactoryManager};
pub use identity::Identity;
pub use proxy::{BidirectionalCallbackProxy, InvocationMode, ObjectPrx};
pub use communicator::{create_proxy, create_server};
pub use transport::{Acceptor, Connector, EndpointListener, Transport};

// Re-export router_service types
// TODO: Re-enable once router_service macro issues are resolved
// pub use router_service::{
//     Router, RouterPrx, RouterServer, RouterServant,
//     RouterFinder, RouterFinderPrx, RouterFinderServer, RouterFinderServant,
//     Locator, LocatorPrx, LocatorServer, LocatorServant,
//     LocatorFinder, LocatorFinderPrx, LocatorFinderServer, LocatorFinderServant,
//     DefaultRouterImpl, DefaultRouterFinderImpl,
//     DefaultLocatorImpl, DefaultLocatorFinderImpl,
// };

// Re-export reference types
pub use reference::{
    Reference, ReferenceFactory,
    RoutableReference, FixedReference,
};

// Re-export context
pub use error::{IceError, IceResult};

// Re-export transport implementations (feature-gated)
pub use endpoints::TcpTransport;
#[cfg(feature = "udp")]
pub use endpoints::UdpTransport;
#[cfg(feature = "ssl")]
pub use endpoints::SslEndpoint;
#[cfg(feature = "ssl")]
pub use endpoints::SslTransport;
#[cfg(feature = "ws")]
pub use endpoints::WSTransport;
#[cfg(feature = "http2")]
pub use endpoints::Http2Endpoint;
#[cfg(feature = "http2")]
pub use endpoints::Http2Transport;
#[cfg(feature = "http3")]
pub use endpoints::Http3Endpoint;
#[cfg(feature = "http3")]
pub use endpoints::Http3Transport;
#[cfg(feature = "ipc")]
pub use endpoints::IpcEndpoint;
#[cfg(feature = "ipc")]
pub use endpoints::IpcTransport;

pub use endpoints::parse_host_port_args;

// Prelude for easy imports
pub mod prelude {
    pub use async_trait::async_trait;
    pub use std::sync::Arc;
    pub use std::time::Duration;

    pub use crate::AMDResult;
    pub use crate::Communicator;
    pub use crate::CommunicatorBuilder;
    pub use crate::DispatchError;
    pub use crate::Endpoint;
    pub use crate::Identity;
    pub use crate::InvocationMode;
    pub use crate::ObjectAdapter;
    pub use crate::ObjectPrx;
    pub use crate::RequestContext;
    pub use crate::Servant;
    pub use crate::context::Context;
    pub use crate::create_proxy;
    pub use crate::create_server;
    pub use crate::error::{Error, IceResult};
    pub use crate::macros::ice_service;
}

// Re-export macro
pub mod macros {
    pub use ice0_macro::ice_service;
}

/// Framework version
pub const VERSION: &str = env!("CARGO_PKG_VERSION");

/// Ice protocol version
pub const ICE_PROTOCOL_VERSION: &str = "1.0";
