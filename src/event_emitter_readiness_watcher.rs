use crate::utils::{PromiseWithResolvers, promiseWithResolvers};
use thiserror::Error;

#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum ReadinessError {
    #[error("{0}")]
    Error(String),
}

pub type ReadinessResult = Result<(), ReadinessError>;

#[derive(Clone)]
pub struct EventEmitterReadinessWatcher {
    readyPromise: PromiseWithResolvers<(), ReadinessError>,
}

impl Default for EventEmitterReadinessWatcher {
    fn default() -> Self {
        Self::new()
    }
}

impl EventEmitterReadinessWatcher {
    pub fn new() -> Self {
        Self {
            readyPromise: promiseWithResolvers(),
        }
    }

    pub fn waitUntilReady(self) -> ReadinessResult {
        self.readyPromise.wait()
    }

    pub fn setReady(&self) {
        self.readyPromise.resolve(());
    }

    pub fn setErrored(&self, error: impl ToString) {
        self.readyPromise
            .reject(ReadinessError::Error(error.to_string()));
    }
}
