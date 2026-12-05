use std::collections::HashMap;
use std::sync::Arc;

use thiserror::Error;

use crate::pulse_worker::function::{FunctionSignature, TaskFunction};

#[derive(Debug, Error, PartialEq)]
pub enum RegistryError {
    #[error("function name must be non-empty")]
    EmptyName,
    #[error("function {0} is already registered")]
    DuplicateFunction(String),
}

/// Functions registered on a worker, keyed by name.
#[derive(Default)]
pub struct FunctionRegistry {
    functions: HashMap<String, Arc<dyn TaskFunction>>,
}

impl FunctionRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    /// Adds a function. Fails if its name is empty or already registered.
    pub fn register(&mut self, function: Arc<dyn TaskFunction>) -> Result<(), RegistryError> {
        let name = function.name().to_string();
        if name.is_empty() {
            return Err(RegistryError::EmptyName);
        }
        if self.functions.contains_key(&name) {
            return Err(RegistryError::DuplicateFunction(name));
        }
        self.functions.insert(name, function);
        Ok(())
    }

    pub fn get(&self, name: &str) -> Option<Arc<dyn TaskFunction>> {
        self.functions.get(name).cloned()
    }

    pub fn len(&self) -> usize {
        self.functions.len()
    }

    pub fn is_empty(&self) -> bool {
        self.functions.is_empty()
    }

    /// Signatures of all registered functions, sorted by name.
    pub fn signatures(&self) -> Vec<FunctionSignature> {
        let mut signatures: Vec<_> = self.functions.values().map(|f| f.signature()).collect();
        signatures.sort_by(|a, b| a.name.cmp(&b.name));
        signatures
    }
}
