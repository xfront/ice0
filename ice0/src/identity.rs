//! Ice-style Identity and Object Reference System
//!
//! Inspired by ZeroC Ice's object identity and proxy system.

use crate::endpoint::Endpoint;
use serde::{Deserialize, Serialize};
use std::fmt;
use std::hash::{Hash, Hasher};

/// Object identity - uniquely identifies a servant in the object adapter
/// 
/// Similar to Ice::Identity in ZeroC Ice
#[derive(Debug, Clone, Serialize, Deserialize, Eq)]
pub struct Identity {
    /// Object name (required)
    pub name: String,
    /// Object category (optional, for grouping)
    pub category: String,
}

impl Identity {
    /// Create a new identity with just a name
    pub fn new(name: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            category: String::new(),
        }
    }

    /// Create a new identity with name and category
    pub fn with_category(name: impl Into<String>, category: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            category: category.into(),
        }
    }

    /// Check if identity is empty
    pub fn is_empty(&self) -> bool {
        self.name.is_empty()
    }

    /// Convert to string representation
    pub fn to_string(&self) -> String {
        if self.category.is_empty() {
            self.name.clone()
        } else {
            format!("{}/{}", self.category, self.name)
        }
    }

    /// Parse from string representation
    pub fn from_string(s: &str) -> Result<Self, String> {
        let parts: Vec<&str> = s.splitn(2, '/').collect();
        match parts.len() {
            1 => Ok(Self::new(parts[0])),
            2 => Ok(Self::with_category(parts[1], parts[0])),
            _ => Err(format!("Invalid identity string: {}", s)),
        }
    }
}

impl PartialEq for Identity {
    fn eq(&self, other: &Self) -> bool {
        self.name == other.name && self.category == other.category
    }
}

impl Hash for Identity {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.name.hash(state);
        self.category.hash(state);
    }
}

impl fmt::Display for Identity {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "{}", self.to_string())
    }
}

/// Object reference - contains identity and endpoint information
/// 
#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_identity_creation() {
        let id = Identity::new("Greeter");
        assert_eq!(id.name, "Greeter");
        assert_eq!(id.category, "");
    }

    #[test]
    fn test_identity_with_category() {
        let id = Identity::with_category("Greeter", "services");
        assert_eq!(id.name, "Greeter");
        assert_eq!(id.category, "services");
        assert_eq!(id.to_string(), "services/Greeter");
    }
}
