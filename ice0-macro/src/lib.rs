//! Procedural macros for ice service definitions
//!
//! This crate provides the `#[ice_service]` attribute macro that generates
//! client and server code from a trait definition.

extern crate proc_macro;

use proc_macro::TokenStream;
use proc_macro_error::proc_macro_error;
use quote::quote;
use syn::{parse_macro_input, FnArg, ItemTrait, TraitItem};

/// Define an RPC service from a trait
///
/// Example:
/// ```rust,ignore
/// #[ice_service]
/// trait Greeter {
///     async fn greet(name: String) -> String;
///     async fn add(a: i32, b: i32) -> i32;
/// }
/// ```
///
/// This generates:
/// - `Greeter` trait for server implementation
/// - `GreeterClient` for client-side calls
/// - `GreeterServer` for server-side dispatch
///
#[proc_macro_error]
#[proc_macro_attribute]
pub fn ice_service(attr: TokenStream, item: TokenStream) -> TokenStream {
    let input = parse_macro_input!(item as ItemTrait);

    let trait_name = &input.ident;
    let trait_vis = &input.vis;
    let trait_items = &input.items;
    
    // Parse attributes to determine crate path
    let attr_str = attr.to_string();
    let crate_path: proc_macro2::TokenStream = if attr_str.contains("crate") {
        quote! { crate }
    } else {
        quote! { ice0 }
    };

    // Extract methods
    let mut methods = Vec::new();
    for item in trait_items {
        if let TraitItem::Fn(method) = item {
            methods.push(method);
        }
    }

    // Generate client struct
    let client_name = quote::format_ident!("{}Prx", trait_name);
    let server_name = quote::format_ident!("{}Server", trait_name);
    let servant_name = quote::format_ident!("{}Servant", trait_name);
    let service_name = trait_name.to_string();

    // Generate client methods
    let mut client_methods = Vec::new();
    let mut server_match_arms = Vec::new();
    let mut trait_methods = Vec::new();

    for method in methods {
        let method_name = &method.sig.ident;
        let method_name_str = method_name.to_string();

        // Extract argument types and names
        let mut args = Vec::new();
        let mut arg_names = Vec::new();
        let mut arg_types = Vec::new();

        for arg in &method.sig.inputs {
            if let FnArg::Typed(pat_type) = arg {
                if let syn::Pat::Ident(pat_ident) = &*pat_type.pat {
                    arg_names.push(&pat_ident.ident);
                }
                arg_types.push(&*pat_type.ty);
                args.push(arg);
            }
        }

        // Get return type
        let return_type = if let syn::ReturnType::Type(_, ty) = &method.sig.output {
            ty.as_ref().clone()
        } else {
            syn::parse_quote!(())
        };

        // Build tuple expression for arguments
        let args_tuple = if arg_names.len() == 1 {
            let arg = &arg_names[0];
            quote! { (#arg,) }
        } else {
            quote! { (#(#arg_names),*) }
        };

        // Client method - makes RPC call using MultiplexerTrait
        client_methods.push(quote! {
            pub async fn #method_name(&self, #(#args),*) -> #crate_path::IceResult<#return_type> {
                let args = #args_tuple;
                let args_bytes = bincode::serialize(&args)
                    .map_err(|e| #crate_path::error::Error::Serialization(e.to_string()))?;

                // Create request - message_id will be allocated by send_request()
                // We use 0 as placeholder, send_request will allocate the real one
                let request = #crate_path::message::Message::request(
                    0,  // placeholder - send_request() will use its own message_id
                    self.proxy.get_stream_id().unwrap_or(0),
                    #service_name.to_string(),
                    #method_name_str.to_string(),
                    args_bytes,
                );

                // Send request and wait for response using the trait
                // send_request() will allocate message_id and register handler
                let mux = self.proxy.mux()
                    .ok_or_else(|| #crate_path::error::Error::Remote("No connection established".to_string()))?;
                    
                let response_bytes = mux.send_request(
                    request,
                    std::time::Duration::from_secs(30)
                ).await
                    .map_err(|e| match e {
                        #crate_path::proxy::ProxyError::Timeout => #crate_path::error::Error::Timeout,
                        #crate_path::proxy::ProxyError::Connection(err) => #crate_path::error::Error::Io(
                            std::io::Error::new(std::io::ErrorKind::ConnectionAborted, err)
                        ),
                        #crate_path::proxy::ProxyError::Remote(err) => #crate_path::error::Error::Remote(err),
                        _ => #crate_path::error::Error::Remote(format!("Proxy error: {:?}", e)),
                    })?;

                // Deserialize response
                let result: #return_type = bincode::deserialize(&response_bytes)
                    .map_err(|e| #crate_path::error::Error::Serialization(e.to_string()))?;
                Ok(result)
            }
        });

        // Build tuple expressions for server-side deserialization
        let args_type_tuple = if arg_types.len() == 1 {
            let ty = &arg_types[0];
            quote! { (#ty,) }
        } else {
            quote! { (#(#arg_types),*) }
        };
        
        let args_name_tuple = if arg_names.len() == 1 {
            let name = &arg_names[0];
            quote! { (#name,) }
        } else {
            quote! { (#(#arg_names),*) }
        };

        // Server match arm - dispatches to handler
        server_match_arms.push(quote! {
            #method_name_str => {
                tracing::info!("[Macro Server] Dispatching {} with payload len={}", #method_name_str, message.payload.len());
                let args: #args_type_tuple = bincode::deserialize(&message.payload)
                    .map_err(|e| #crate_path::error::Error::Serialization(e.to_string()))?;

                let #args_name_tuple = args;
                tracing::info!("[Macro Server] Deserialized args for {}", #method_name_str);
                let result = handler.#method_name(context, #(#arg_names),*).await;
                tracing::info!("[Macro Server] {} returned result", #method_name_str);

                let result_bytes = bincode::serialize(&result)
                    .map_err(|e| #crate_path::error::Error::Serialization(e.to_string()))?;

                #crate_path::message::Message::response(
                    message.header.message_id,
                    message.header.stream_id,
                    result_bytes,
                )
            }
        });

        // Trait method signature
        trait_methods.push(quote! {
            async fn #method_name(&self, context: #crate_path::context::Context, #(#args),*) -> #return_type;
        });
    }

    // Generate the expanded code
    let output = quote! {
        // Modified trait with context parameter and async_trait for Send bound
        #[async_trait::async_trait]
        #trait_vis trait #trait_name: Send + Sync + 'static {
            #(#trait_methods)*
        }

        // Client struct - uses type-erased MultiplexerTrait to support all transport types
        #[derive(Clone)]
        pub struct #client_name {
            proxy: #crate_path::proxy::ObjectPrx,
        }

        impl #client_name {
            pub fn new(
                mux: std::sync::Arc<dyn #crate_path::proxy::MultiplexerTrait>,
                stream_id: #crate_path::message::StreamId,
            ) -> Self {
                // Create a proxy with the multiplexer
                let reference = std::sync::Arc::new(#crate_path::reference::RoutableReference::new(
                    #crate_path::prelude::Identity::new(#service_name),
                    vec![],
                ));
                let proxy = #crate_path::ObjectPrx::with_mux_trait(reference, mux)
                    .stream_id(stream_id);
                
                Self { proxy }
            }

            /// Cast from a generic ObjectPrx to this typed proxy
            pub fn checked_cast(proxy: #crate_path::ObjectPrx) -> #crate_path::proxy::ProxyResult<Self> {
                // Verify the proxy's identity matches this service
                if proxy.identity().name != #service_name {
                    return Err(#crate_path::proxy::ProxyError::Remote(
                        format!("ObjectPrx identity '{}' does not match service '{}'",
                                proxy.identity().name, #service_name)
                    ));
                }
                
                Ok(Self { proxy })
            }

            /// Get the underlying proxy
            pub fn to_proxy(&self) -> &#crate_path::ObjectPrx {
                &self.proxy
            }

            /// Create a new instance with a different stream ID
            pub fn with_stream_id(&self, stream_id: #crate_path::message::StreamId) -> Self {
                Self {
                    proxy: self.proxy.clone().stream_id(stream_id),
                }
            }

            #(#client_methods)*
        }

        // Implement ProxyTrait for checked_cast support
        impl #crate_path::proxy::ProxyTrait for #client_name {
            fn from_proxy(proxy: #crate_path::ObjectPrx) -> #crate_path::proxy::ProxyResult<Self> {
                Self::checked_cast(proxy)
            }

            fn to_proxy(&self) -> &#crate_path::ObjectPrx {
                &self.proxy
            }
        }

        // Server wrapper
        pub struct #server_name<S: #trait_name> {
            service: S,
        }

        impl<S: #trait_name> #server_name<S> {
            pub fn new(service: S) -> Self {
                Self { service }
            }

            pub async fn handle_request(
                &self,
                context: #crate_path::context::Context,
                message: #crate_path::message::Message,
            ) -> #crate_path::IceResult<#crate_path::message::Message> {
                let handler = &self.service;
                let method = &message.header.method;

                let response = match method.as_str() {
                    #(#server_match_arms)*
                    _ => {
                        return Err(#crate_path::error::Error::NotFound(format!(
                            "Method {} not found",
                            method
                        )));
                    }
                };

                Ok(response)
            }
        }

        // Auto-generated Servant implementation
        pub struct #servant_name<S: #trait_name> {
            server: std::sync::Arc<#server_name<S>>,
        }

        impl<S: #trait_name + 'static> #servant_name<S> {
            pub fn new(service: S) -> Self {
                Self {
                    server: std::sync::Arc::new(#server_name::new(service)),
                }
            }

            pub fn from_arc(server: std::sync::Arc<#server_name<S>>) -> Self {
                Self { server }
            }
        }

        #[async_trait]
        impl<S: #trait_name + 'static> #crate_path::adapter::Servant for #servant_name<S> {
            async fn dispatch(
                &self,
                _identity: &#crate_path::identity::Identity,
                operation: &str,
                request: Vec<u8>,
                _context: #crate_path::adapter::RequestContext,
            ) -> std::result::Result<Vec<u8>, #crate_path::adapter::DispatchError> {
                // Create internal message for handle_request
                let message = #crate_path::message::Message {
                    header: #crate_path::message::MessageHeader {
                        message_type: #crate_path::message::MessageType::Request,
                        message_id: 0,
                        stream_id: 0,
                        service: #service_name.to_string(),
                        method: operation.to_string(),
                        deadline: None,
                        content_length: request.len(),
                    },
                    payload: request,
                };

                // Handle request through server wrapper
                let context = #crate_path::context::Context::new();
                let response = self.server
                    .handle_request(context, message)
                    .await
                    .map_err(|e| #crate_path::adapter::DispatchError::Serialization(e.to_string()))?;

                // Return response payload
                Ok(response.payload)
            }
        }
    };

    output.into()
}
