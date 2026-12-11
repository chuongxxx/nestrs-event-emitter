use std::sync::{Arc, Condvar, Mutex};

#[derive(Clone)]
pub struct PromiseWithResolvers<T, E> {
    state: Arc<(Mutex<Option<Result<T, E>>>, Condvar)>,
}

pub fn promiseWithResolvers<T, E>() -> PromiseWithResolvers<T, E> {
    PromiseWithResolvers::new()
}

impl<T, E> PromiseWithResolvers<T, E> {
    pub fn new() -> Self {
        Self {
            state: Arc::new((Mutex::new(None), Condvar::new())),
        }
    }

    pub fn resolve(&self, value: T) {
        let (lock, cvar) = &*self.state;
        *lock.lock().unwrap() = Some(Ok(value));
        cvar.notify_all();
    }

    pub fn reject(&self, error: E) {
        let (lock, cvar) = &*self.state;
        *lock.lock().unwrap() = Some(Err(error));
        cvar.notify_all();
    }

    pub fn wait(self) -> Result<T, E> {
        let (lock, cvar) = &*self.state;
        let mut guard = lock.lock().unwrap();
        loop {
            if let Some(result) = guard.take() {
                return result;
            }
            guard = cvar.wait(guard).unwrap();
        }
    }
}

impl<T, E> Default for PromiseWithResolvers<T, E> {
    fn default() -> Self {
        Self::new()
    }
}
