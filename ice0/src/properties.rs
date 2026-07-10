//! Properties - Configuration property management
//!
//! Based on ZeroC Ice Properties:
//! - Key-value configuration system
//! - Property patterns (Ice.*, Ice.Default.*, Ice.Plugin.*, etc.)
//! - Property validation and defaults
//!
//! Common Ice properties:
//! - Ice.Default.Host - Default host for endpoints
//! - Ice.Default.Port - Default port for endpoints
//! - Ice.Default.Router - Default router proxy
//! - Ice.Default.Locator - Default locator proxy
//! - Ice.ThreadPool.Size - Thread pool configuration
//! - Ice.Trace.* - Tracing configuration

use std::collections::HashMap;
use std::sync::Arc;

use tokio::sync::RwLock;
use tracing::warn;

/// Properties - thread-safe key-value configuration
/// 
/// Based on ZeroC Ice::Properties
#[derive(Clone)]
pub struct Properties {
    /// Property storage
    properties: Arc<RwLock<HashMap<String, String>>>,
    /// Default properties (fallback values)
    defaults: HashMap<String, String>,
}

impl Properties {
    /// Create a new empty Properties instance
    pub fn new() -> Self {
        Self {
            properties: Arc::new(RwLock::new(HashMap::new())),
            defaults: Self::create_defaults(),
        }
    }
    
    /// Create Properties with initial values
    pub fn with_properties(props: HashMap<String, String>) -> Self {
        Self {
            properties: Arc::new(RwLock::new(props)),
            defaults: Self::create_defaults(),
        }
    }
    
    /// Create default Ice properties
    fn create_defaults() -> HashMap<String, String> {
        let mut defaults = HashMap::new();
        
        // Default endpoint settings
        defaults.insert("Ice.Default.Host".to_string(), "127.0.0.1".to_string());
        defaults.insert("Ice.Default.Port".to_string(), "10000".to_string());
        defaults.insert("Ice.Default.Protocol".to_string(), "tcp".to_string());
        
        // Default timeouts
        defaults.insert("Ice.Default.Timeout".to_string(), "30000".to_string()); // 30 seconds
        defaults.insert("Ice.Default.ConnectTimeout".to_string(), "10000".to_string());
        
        // Thread pool (for future use)
        defaults.insert("Ice.ThreadPool.Server.Size".to_string(), "1".to_string());
        defaults.insert("Ice.ThreadPool.Server.SizeMax".to_string(), "100".to_string());
        defaults.insert("Ice.ThreadPool.Client.Size".to_string(), "1".to_string());
        defaults.insert("Ice.ThreadPool.Client.SizeMax".to_string(), "100".to_string());
        
        // Trace levels (0=off, 1=errors, 2=warnings, 3=info, 4=debug)
        defaults.insert("Ice.Trace.Network".to_string(), "0".to_string());
        defaults.insert("Ice.Trace.Protocol".to_string(), "0".to_string());
        defaults.insert("Ice.Trace.Retry".to_string(), "0".to_string());
        defaults.insert("Ice.Trace.Locator".to_string(), "0".to_string());
        defaults.insert("Ice.Trace.Router".to_string(), "0".to_string());
        
        // Retry settings
        defaults.insert("Ice.Default.RetryIntervals".to_string(), "0".to_string());
        
        defaults
    }
    
    /// Get a property value
    /// 
    /// Returns the property value, or the default if not set, or None if neither exists.
    pub async fn get_property(&self, key: &str) -> Option<String> {
        let properties = self.properties.read().await;
        properties.get(key).cloned().or_else(|| {
            self.defaults.get(key).cloned()
        })
    }
    
    /// Get a property value as integer
    pub async fn get_property_as_int(&self, key: &str) -> Option<i64> {
        let value = self.get_property(key).await?;
        value.parse::<i64>().ok()
    }
    
    /// Get a property value as boolean
    pub async fn get_property_as_bool(&self, key: &str) -> bool {
        let value = self.get_property(key).await;
        match value.as_deref() {
            Some("1") | Some("true") | Some("True") | Some("TRUE") => true,
            Some("0") | Some("false") | Some("False") | Some("FALSE") => false,
            _ => false,
        }
    }
    
    /// Set a property value
    pub async fn set_property(&self, key: impl Into<String>, value: impl Into<String>) {
        let mut properties = self.properties.write().await;
        properties.insert(key.into(), value.into());
    }
    
    /// Remove a property
    pub async fn remove_property(&self, key: &str) -> Option<String> {
        let mut properties = self.properties.write().await;
        properties.remove(key)
    }
    
    /// Check if a property exists (either in properties or defaults)
    pub async fn contains_property(&self, key: &str) -> bool {
        let properties = self.properties.read().await;
        properties.contains_key(key) || self.defaults.contains_key(key)
    }
    
    /// Get all properties with a given prefix
    pub async fn get_properties_for_prefix(&self, prefix: &str) -> HashMap<String, String> {
        let properties = self.properties.read().await;
        properties
            .iter()
            .filter(|(k, _)| k.starts_with(prefix))
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect()
    }
    
    /// Get all properties
    pub async fn get_all_properties(&self) -> HashMap<String, String> {
        let properties = self.properties.read().await;
        properties.clone()
    }
    
    /// Clone properties from another instance
    pub async fn clone_from(&self, other: &Properties) {
        let other_props = other.properties.read().await;
        let mut self_props = self.properties.write().await;
        *self_props = other_props.clone();
    }
}

impl Default for Properties {
    fn default() -> Self {
        Self::new()
    }
}

/// ObjectAdapter configuration from properties
/// 
/// Parsed configuration for creating ObjectAdapter
pub struct ObjectAdapterConfig {
    /// Adapter name
    pub name: String,
    /// Endpoint strings (e.g., "tcp -h 127.0.0.1 -p 10000")
    pub endpoints: Vec<String>,
    /// Router proxy string (optional)
    pub router: Option<String>,
    /// Locator proxy string (optional)
    pub locator: Option<String>,
    /// Adapter ID for locator registration
    pub adapter_id: Option<String>,
    /// Whether to use a thread pool (for future use)
    pub thread_pool_enabled: bool,
    /// Maximum connections for this adapter
    pub max_connections: Option<usize>,
    /// Timeout in milliseconds
    pub timeout_ms: Option<u64>,
}

impl ObjectAdapterConfig {
    /// Parse ObjectAdapter configuration from Properties
    /// 
    /// Reads properties with prefix: `AdapterName.*`
    /// 
    /// # Properties read:
    /// - `{Name}.Endpoints` - Required: endpoint strings
    /// - `{Name}.Router` - Optional: router proxy string
    /// - `{Name}.Locator` - Optional: locator proxy string
    /// - `{Name}.AdapterId` - Optional: adapter ID for locator
    /// - `{Name}.ThreadPool.Enabled` - Optional: enable thread pool
    /// - `{Name}.MaxConnections` - Optional: max connections
    /// - `{Name}.Timeout` - Optional: timeout in ms
    pub async fn from_properties(properties: &Properties, name: &str) -> Self {
        let prefix = name.to_string();
        
        // Parse endpoints (required)
        let endpoints_key = format!("{}.Endpoints", prefix);
        let endpoints_str = properties.get_property(&endpoints_key).await.unwrap_or_default();
        let endpoints = Self::parse_endpoints(&endpoints_str);
        
        // Parse router (optional)
        let router_key = format!("{}.Router", prefix);
        let router = properties.get_property(&router_key).await;
        
        // Parse locator (optional)
        let locator_key = format!("{}.Locator", prefix);
        let locator = properties.get_property(&locator_key).await;
        
        // Parse adapter ID (optional)
        let adapter_id_key = format!("{}.AdapterId", prefix);
        let adapter_id = properties.get_property(&adapter_id_key).await;
        
        // Parse thread pool setting
        let thread_pool_key = format!("{}.ThreadPool.Enabled", prefix);
        let thread_pool_enabled = properties.get_property_as_bool(&thread_pool_key).await;
        
        // Parse max connections
        let max_conn_key = format!("{}.MaxConnections", prefix);
        let max_connections = properties.get_property_as_int(&max_conn_key).await
            .map(|v| v as usize);
        
        // Parse timeout
        let timeout_key = format!("{}.Timeout", prefix);
        let timeout_ms = properties.get_property_as_int(&timeout_key).await
            .map(|v| v as u64);
        
        Self {
            name: name.to_string(),
            endpoints,
            router,
            locator,
            adapter_id,
            thread_pool_enabled,
            max_connections,
            timeout_ms,
        }
    }
    
    /// Parse endpoint strings
    /// 
    /// Format: "tcp -h 127.0.0.1 -p 10000 : ssl -h 127.0.0.1 -p 10001"
    /// Splits by ' : ' (space-colon-space)
    fn parse_endpoints(endpoints_str: &str) -> Vec<String> {
        if endpoints_str.is_empty() {
            return vec![];
        }
        
        endpoints_str
            .split(":")
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .collect()
    }
    
    /// Check if configuration is valid (has endpoints)
    pub fn is_valid(&self) -> bool {
        !self.endpoints.is_empty()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    
    #[tokio::test]
    async fn test_properties_defaults() {
        let props = Properties::new();
        
        // Should have defaults
        assert!(props.contains_property("Ice.Default.Host").await);
        assert_eq!(
            props.get_property("Ice.Default.Host").await,
            Some("127.0.0.1".to_string())
        );
        
        assert!(props.contains_property("Ice.Default.Port").await);
        assert_eq!(
            props.get_property("Ice.Default.Port").await,
            Some("10000".to_string())
        );
    }
    
    #[tokio::test]
    async fn test_properties_set_get() {
        let props = Properties::new();
        
        props.set_property("Ice.Default.Host", "192.168.1.1").await;
        assert_eq!(
            props.get_property("Ice.Default.Host").await,
            Some("192.168.1.1".to_string())
        );
        
        // Override default
        props.set_property("Ice.Default.Port", "20000").await;
        assert_eq!(
            props.get_property("Ice.Default.Port").await,
            Some("20000".to_string())
        );
    }
    
    #[tokio::test]
    async fn test_properties_prefix() {
        let props = Properties::new();
        
        props.set_property("Ice.MyAdapter.Endpoints", "tcp -h 127.0.0.1 -p 10000").await;
        props.set_property("Ice.MyAdapter.Router", "Glacier2/router").await;
        props.set_property("Ice.Other.Property", "value").await;
        
        let adapter_props = props.get_properties_for_prefix("Ice.MyAdapter").await;
        assert_eq!(adapter_props.len(), 2);
        assert!(adapter_props.contains_key("Ice.MyAdapter.Endpoints"));
        assert!(adapter_props.contains_key("Ice.MyAdapter.Router"));
    }
    
    #[tokio::test]
    async fn test_object_adapter_config() {
        let props = Properties::new();
        
        props.set_property("Ice.MyAdapter.Endpoints", "tcp -h 127.0.0.1 -p 10000 : ssl -h 127.0.0.1 -p 10001").await;
        props.set_property("Ice.MyAdapter.Router", "Glacier2/router:tcp -h router.example.com -p 4063").await;
        props.set_property("Ice.MyAdapter.AdapterId", "MyAdapter-001").await;
        props.set_property("Ice.MyAdapter.MaxConnections", "100").await;
        props.set_property("Ice.MyAdapter.Timeout", "5000").await;
        
        let config = ObjectAdapterConfig::from_properties(&props, "MyAdapter").await;
        
        assert_eq!(config.name, "MyAdapter");
        assert_eq!(config.endpoints.len(), 2);
        assert_eq!(config.endpoints[0], "tcp -h 127.0.0.1 -p 10000");
        assert_eq!(config.endpoints[1], "ssl -h 127.0.0.1 -p 10001");
        assert!(config.router.is_some());
        assert!(config.adapter_id.is_some());
        assert_eq!(config.max_connections, Some(100));
        assert_eq!(config.timeout_ms, Some(5000));
        assert!(config.is_valid());
    }
    
    #[tokio::test]
    async fn test_object_adapter_config_empty() {
        let props = Properties::new();
        
        let config = ObjectAdapterConfig::from_properties(&props, "EmptyAdapter").await;
        
        assert_eq!(config.name, "EmptyAdapter");
        assert!(config.endpoints.is_empty());
        assert!(!config.is_valid());
    }
    
    #[tokio::test]
    async fn test_parse_endpoints() {
        let endpoints = ObjectAdapterConfig::parse_endpoints("tcp -h 127.0.0.1 -p 10000");
        assert_eq!(endpoints.len(), 1);
        
        let endpoints = ObjectAdapterConfig::parse_endpoints("tcp -h 127.0.0.1 -p 10000 : ssl -h 127.0.0.1 -p 10001");
        assert_eq!(endpoints.len(), 2);
        
        let endpoints = ObjectAdapterConfig::parse_endpoints("");
        assert_eq!(endpoints.len(), 0);
    }
}
