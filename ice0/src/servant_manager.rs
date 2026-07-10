//! ServantManager - Manages Active Servant Map (ASM) and servant lookup
//!
//! Based on ZeroC Ice ServantManager:
//! - Active Servant Map: {identity, facet} -> servant
//! - Default servants by category
//! - Servant locators for dynamic lookup
//!
//! Lookup order (matching ZeroC Ice):
//! 1. Try to find servant in ASM by {identity, facet}
//! 2. Try to find default servant for the identity's category
//! 3. Try to find default servant for empty category
//! 4. Try to find servant locator for the identity's category
//! 5. Try to find servant locator for empty category
//! 6. If all fail, return ObjectNotExistException

use std::collections::HashMap;
use std::sync::Arc;

use async_trait::async_trait;
use dashmap::DashMap;
use tokio::sync::RwLock;
use tracing::{info, warn};

use crate::identity::Identity;
use crate::adapter::{Servant, ServantLocator, DispatchError};

/// Key for the Active Servant Map: {identity, facet}
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct ServantKey {
    pub identity: Identity,
    pub facet: String,
}

impl ServantKey {
    pub fn new(identity: Identity, facet: impl Into<String>) -> Self {
        Self {
            identity,
            facet: facet.into(),
        }
    }
    
    pub fn with_default_facet(identity: Identity) -> Self {
        Self {
            identity,
            facet: String::new(),
        }
    }
}

/// ServantManager - manages servant registration and lookup
/// 
/// Based on ZeroC Ice's ServantManager implementation.
/// Manages:
/// - Active Servant Map (ASM): maps {identity, facet} to servants
/// - Default servants: maps category to servant
/// - Servant locators: maps category to locator for dynamic lookup
pub struct ServantManager {
    /// Active Servant Map: {identity, facet} -> servant
    asm: Arc<DashMap<ServantKey, Arc<dyn Servant>>>,
    
    /// Default servants: category -> servant
    default_servants: Arc<RwLock<HashMap<String, Arc<dyn Servant>>>>,
    
    /// Servant locators: category -> locator
    servant_locators: Arc<RwLock<HashMap<String, Arc<dyn ServantLocator>>>>,
    
    /// Adapter name (for logging)
    adapter_name: String,
}

impl ServantManager {
    /// Create a new ServantManager
    pub fn new(adapter_name: impl Into<String>) -> Self {
        Self {
            asm: Arc::new(DashMap::new()),
            default_servants: Arc::new(RwLock::new(HashMap::new())),
            servant_locators: Arc::new(RwLock::new(HashMap::new())),
            adapter_name: adapter_name.into(),
        }
    }
    
    // === Active Servant Map (ASM) Operations ===
    
    /// Add a servant to the ASM with a specific facet
    /// 
    /// Based on ZeroC Ice: adapter->addFacet(servant, identity, facet)
    /// 
    /// # Arguments
    /// * `servant` - The servant implementation
    /// * `identity` - The Ice identity
    /// * `facet` - The facet name (empty string for default facet)
    /// 
    /// # Returns
    /// Result indicating success or if servant is already registered
    pub async fn add_servant(
        &self,
        servant: Arc<dyn Servant>,
        identity: Identity,
        facet: impl Into<String>,
    ) -> Result<(), DispatchError> {
        let facet = facet.into();
        let key = ServantKey::new(identity.clone(), &facet);
        
        if self.asm.contains_key(&key) {
            return Err(DispatchError::Unknown(format!(
                "Servant for identity '{}' with facet '{}' is already registered",
                identity, facet
            )));
        }
        
        self.asm.insert(key, servant);
        info!(
            "Added servant for identity '{}' with facet '{}' on adapter '{}'",
            identity, facet, self.adapter_name
        );
        Ok(())
    }
    
    /// Add a servant with default facet (empty string)
    /// 
    /// Based on ZeroC Ice: adapter->add(servant, identity)
    pub async fn add_servant_with_default_facet(
        &self,
        servant: Arc<dyn Servant>,
        identity: Identity,
    ) -> Result<(), DispatchError> {
        self.add_servant(servant, identity, "").await
    }
    
    /// Remove a servant from the ASM
    /// 
    /// Based on ZeroC Ice: adapter->removeFacet(identity, facet)
    pub async fn remove_servant(
        &self,
        identity: &Identity,
        facet: &str,
    ) -> Result<Arc<dyn Servant>, DispatchError> {
        let key = ServantKey::new(identity.clone(), facet);
        
        if let Some((_, servant)) = self.asm.remove(&key) {
            info!(
                "Removed servant for identity '{}' with facet '{}' on adapter '{}'",
                identity, facet, self.adapter_name
            );
            Ok(servant)
        } else {
            Err(DispatchError::Unknown(format!(
                "No servant found for identity '{}' with facet '{}'",
                identity, facet
            )))
        }
    }
    
    /// Remove a servant with default facet
    /// 
    /// Based on ZeroC Ice: adapter->remove(identity)
    pub async fn remove_servant_with_default_facet(
        &self,
        identity: &Identity,
    ) -> Result<Arc<dyn Servant>, DispatchError> {
        self.remove_servant(identity, "").await
    }
    
    /// Find a servant in the ASM
    /// 
    /// Based on ZeroC Ice: adapter->findFacet(identity, facet)
    /// 
    /// This method ONLY searches the ASM, not default servants or locators.
    pub fn find_servant(&self, identity: &Identity, facet: &str) -> Option<Arc<dyn Servant>> {
        let key = ServantKey::new(identity.clone(), facet);
        self.asm.get(&key).map(|entry| entry.value().clone())
    }
    
    /// Find a servant with default facet
    /// 
    /// Based on ZeroC Ice: adapter->find(identity)
    pub fn find_servant_with_default_facet(&self, identity: &Identity) -> Option<Arc<dyn Servant>> {
        self.find_servant(identity, "")
    }
    
    /// Find all facets for a given identity
    /// 
    /// Based on ZeroC Ice: adapter->findAllFacets(identity)
    pub fn find_all_facets(&self, identity: &Identity) -> HashMap<String, Arc<dyn Servant>> {
        let mut facets = HashMap::new();
        
        for entry in self.asm.iter() {
            let (key, servant) = entry.pair();
            if key.identity == *identity {
                facets.insert(key.facet.clone(), servant.clone());
            }
        }
        
        facets
    }
    
    /// Remove all facets for a given identity
    /// 
    /// Based on ZeroC Ice: adapter->removeAllFacets(identity)
    pub async fn remove_all_facets(
        &self,
        identity: &Identity,
    ) -> Result<HashMap<String, Arc<dyn Servant>>, DispatchError> {
        let facets = self.find_all_facets(identity);
        
        if facets.is_empty() {
            return Err(DispatchError::Unknown(format!(
                "No servant found for identity '{}'",
                identity
            )));
        }
        
        // Remove all facets
        let keys_to_remove: Vec<ServantKey> = self.asm
            .iter()
            .filter(|entry| entry.key().identity == *identity)
            .map(|entry| entry.key().clone())
            .collect();
        
        for key in keys_to_remove {
            self.asm.remove(&key);
        }
        
        info!(
            "Removed {} facets for identity '{}' on adapter '{}'",
            facets.len(),
            identity,
            self.adapter_name
        );
        
        Ok(facets)
    }
    
    /// Check if a servant exists in the ASM
    pub fn has_servant(&self, identity: &Identity, facet: &str) -> bool {
        let key = ServantKey::new(identity.clone(), facet);
        self.asm.contains_key(&key)
    }
    
    /// Get the number of servants in the ASM
    pub fn servant_count(&self) -> usize {
        self.asm.len()
    }
    
    // === Default Servant Operations ===
    
    /// Add a default servant for a specific category
    /// 
    /// Based on ZeroC Ice: adapter->addDefaultServant(servant, category)
    pub async fn add_default_servant(
        &self,
        servant: Arc<dyn Servant>,
        category: impl Into<String>,
    ) -> Result<(), DispatchError> {
        let category = category.into();
        let mut default_servants = self.default_servants.write().await;
        
        if default_servants.contains_key(&category) {
            return Err(DispatchError::Unknown(format!(
                "Default servant for category '{}' is already registered",
                category
            )));
        }
        
        default_servants.insert(category.clone(), servant);
        info!(
            "Added default servant for category '{}' on adapter '{}'",
            category, self.adapter_name
        );
        Ok(())
    }
    
    /// Remove a default servant by category
    /// 
    /// Based on ZeroC Ice: adapter->removeDefaultServant(category)
    pub async fn remove_default_servant(
        &self,
        category: &str,
    ) -> Result<Arc<dyn Servant>, DispatchError> {
        let mut default_servants = self.default_servants.write().await;
        
        if let Some(servant) = default_servants.remove(category) {
            info!(
                "Removed default servant for category '{}' on adapter '{}'",
                category, self.adapter_name
            );
            Ok(servant)
        } else {
            Err(DispatchError::Unknown(format!(
                "No default servant found for category '{}'",
                category
            )))
        }
    }
    
    /// Find a default servant by category
    /// 
    /// Based on ZeroC Ice: adapter->findDefaultServant(category)
    pub async fn find_default_servant(&self, category: &str) -> Option<Arc<dyn Servant>> {
        let default_servants = self.default_servants.read().await;
        default_servants.get(category).cloned()
    }
    
    // === Servant Locator Operations ===
    
    /// Add a servant locator for a specific category
    /// 
    /// Based on ZeroC Ice: adapter->addServantLocator(locator, category)
    pub async fn add_servant_locator(
        &self,
        locator: Arc<dyn ServantLocator>,
        category: impl Into<String>,
    ) -> Result<(), DispatchError> {
        let category = category.into();
        let mut servant_locators = self.servant_locators.write().await;
        
        if servant_locators.contains_key(&category) {
            return Err(DispatchError::Unknown(format!(
                "Servant locator for category '{}' is already registered",
                category
            )));
        }
        
        servant_locators.insert(category.clone(), locator);
        info!(
            "Added servant locator for category '{}' on adapter '{}'",
            category, self.adapter_name
        );
        Ok(())
    }
    
    /// Remove a servant locator by category
    /// 
    /// Based on ZeroC Ice: adapter->removeServantLocator(category)
    pub async fn remove_servant_locator(
        &self,
        category: &str,
    ) -> Result<Arc<dyn ServantLocator>, DispatchError> {
        let mut servant_locators = self.servant_locators.write().await;
        
        if let Some(locator) = servant_locators.remove(category) {
            info!(
                "Removed servant locator for category '{}' on adapter '{}'",
                category, self.adapter_name
            );
            Ok(locator)
        } else {
            Err(DispatchError::Unknown(format!(
                "No servant locator found for category '{}'",
                category
            )))
        }
    }
    
    /// Find a servant locator by category
    /// 
    /// Based on ZeroC Ice: adapter->findServantLocator(category)
    pub async fn find_servant_locator(&self, category: &str) -> Option<Arc<dyn ServantLocator>> {
        let servant_locators = self.servant_locators.read().await;
        servant_locators.get(category).cloned()
    }
    
    // === Combined Lookup (Following ZeroC Ice Order) ===
    
    /// Locate a servant using the complete lookup strategy
    /// 
    /// This follows the ZeroC Ice lookup order:
    /// 1. Try ASM with {identity, facet}
    /// 2. Try default servant for identity's category
    /// 3. Try default servant for empty category
    /// 4. Try servant locator for identity's category
    /// 5. Try servant locator for empty category
    /// 
    /// # Arguments
    /// * `identity` - The object identity
    /// * `facet` - The facet name
    /// * `operation` - The operation being invoked (for locator)
    /// 
    /// # Returns
    /// The located servant, or error if not found
    pub async fn locate_servant(
        &self,
        identity: &Identity,
        facet: &str,
        operation: &str,
    ) -> Result<Arc<dyn Servant>, DispatchError> {
        // Step 1: Try ASM
        if let Some(servant) = self.find_servant(identity, facet) {
            return Ok(servant);
        }
        
        // Step 2 & 3: Try default servants
        // First try the identity's category
        if !identity.category.is_empty() {
            if let Some(servant) = self.find_default_servant(&identity.category).await {
                return Ok(servant);
            }
        }
        // Then try empty category
        if let Some(servant) = self.find_default_servant("").await {
            return Ok(servant);
        }
        
        // Step 4 & 5: Try servant locators
        // First try the identity's category
        if !identity.category.is_empty() {
            if let Some(locator) = self.find_servant_locator(&identity.category).await {
                let mut cookie = None;
                match locator.locate(identity, operation, &mut cookie).await {
                    Ok(servant) => return Ok(servant),
                    Err(_) => {
                        // Locator failed, try next strategy
                    }
                }
            }
        }
        // Then try empty category
        if let Some(locator) = self.find_servant_locator("").await {
            let mut cookie = None;
            match locator.locate(identity, operation, &mut cookie).await {
                Ok(servant) => return Ok(servant),
                Err(_) => {
                    // Locator failed
                }
            }
        }
        
        // All strategies failed
        Err(DispatchError::Unknown(format!(
            "No servant found for identity '{}' with facet '{}'",
            identity, facet
        )))
    }
    
    /// Destroy the ServantManager and clean up all resources
    pub async fn destroy(&self) {
        let mut default_servants = self.default_servants.write().await;
        let mut servant_locators = self.servant_locators.write().await;
        
        default_servants.clear();
        servant_locators.clear();
        self.asm.clear();
        
        info!("ServantManager destroyed for adapter '{}'", self.adapter_name);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    
    struct TestServant;
    
    #[async_trait]
    impl Servant for TestServant {
        async fn dispatch(
            &self,
            _identity: &Identity,
            _operation: &str,
            _request: Vec<u8>,
            _context: crate::adapter::RequestContext,
        ) -> Result<Vec<u8>, DispatchError> {
            Ok(vec![])
        }
    }
    
    #[tokio::test]
    async fn test_add_and_find_servant() {
        let manager = ServantManager::new("TestAdapter");
        let servant = Arc::new(TestServant);
        let identity = Identity::new("TestService");
        
        manager.add_servant_with_default_facet(servant.clone(), identity.clone()).await.unwrap();
        
        let found = manager.find_servant_with_default_facet(&identity);
        assert!(found.is_some());
    }
    
    #[tokio::test]
    async fn test_remove_servant() {
        let manager = ServantManager::new("TestAdapter");
        let servant = Arc::new(TestServant);
        let identity = Identity::new("TestService");
        
        manager.add_servant_with_default_facet(servant, identity.clone()).await.unwrap();
        let removed = manager.remove_servant_with_default_facet(&identity).await;
        
        assert!(removed.is_ok());
        assert!(manager.find_servant_with_default_facet(&identity).is_none());
    }
    
    #[tokio::test]
    async fn test_default_servant() {
        let manager = ServantManager::new("TestAdapter");
        let servant = Arc::new(TestServant);
        
        manager.add_default_servant(servant.clone(), "test").await.unwrap();
        
        let found = manager.find_default_servant("test").await;
        assert!(found.is_some());
    }
}
