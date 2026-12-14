use serde_json::Value;
use std::collections::HashMap;
use std::fmt;
use std::sync::{Arc, Mutex};
use thiserror::Error;

pub type EventPayload = Vec<Value>;
pub type ListenerId = u64;

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum EventName {
    Name(String),
    Namespace(Vec<String>),
}

impl EventName {
    pub fn parts(&self, delimiter: &str) -> Vec<String> {
        match self {
            Self::Name(name) => name.split(delimiter).map(ToOwned::to_owned).collect(),
            Self::Namespace(parts) => parts.clone(),
        }
    }
}

impl From<&str> for EventName {
    fn from(value: &str) -> Self {
        Self::Name(value.to_owned())
    }
}

impl From<String> for EventName {
    fn from(value: String) -> Self {
        Self::Name(value)
    }
}

impl From<Vec<&str>> for EventName {
    fn from(value: Vec<&str>) -> Self {
        Self::Namespace(value.into_iter().map(ToOwned::to_owned).collect())
    }
}

impl fmt::Display for EventName {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Name(name) => write!(f, "{name}"),
            Self::Namespace(parts) => write!(f, "{}", parts.join(".")),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConstructorOptions {
    pub wildcard: bool,
    pub delimiter: String,
    pub max_listeners: Option<usize>,
    pub verbose_memory_leak: bool,
    pub ignore_errors: bool,
}

impl Default for ConstructorOptions {
    fn default() -> Self {
        Self {
            wildcard: false,
            delimiter: ".".to_owned(),
            max_listeners: None,
            verbose_memory_leak: false,
            ignore_errors: false,
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct OnOptions {
    pub ttl: Option<usize>,
    pub async_listener: bool,
    pub promisify: bool,
    pub next_tick: bool,
    pub objectify: bool,
}

#[derive(Debug, Error, PartialEq, Eq)]
pub enum EmitError {
    #[error("listener {listener_id} failed for event {event}: {message}")]
    Listener {
        event: String,
        listener_id: ListenerId,
        message: String,
    },
}

pub(crate) type AsyncListenerFuture =
    std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), String>> + Send>>;
pub(crate) type EventContext = nest_core::injector::instance_wrapper::ContextId;

#[derive(Clone)]
enum ListenerCallback {
    Sync(Arc<dyn Fn(&[Value]) -> Result<(), String> + Send + Sync>),
    Async(Arc<dyn Fn(Arc<[Value]>, Option<EventContext>) -> AsyncListenerFuture + Send + Sync>),
}

#[derive(Clone)]
struct Listener {
    id: ListenerId,
    pattern: EventName,
    callback: ListenerCallback,
    remaining: Option<usize>,
}

struct EmitterState {
    listeners: Vec<Listener>,
    next_id: ListenerId,
}

#[derive(Clone)]
pub struct EventEmitter2 {
    options: ConstructorOptions,
    state: Arc<Mutex<EmitterState>>,
}

impl Default for EventEmitter2 {
    fn default() -> Self {
        Self::new(ConstructorOptions::default())
    }
}

impl EventEmitter2 {
    pub fn new(options: ConstructorOptions) -> Self {
        Self {
            options,
            state: Arc::new(Mutex::new(EmitterState {
                listeners: Vec::new(),
                next_id: 1,
            })),
        }
    }

    pub fn options(&self) -> &ConstructorOptions {
        &self.options
    }

    pub fn on<F>(&self, event: impl Into<EventName>, listener: F) -> ListenerId
    where
        F: Fn(&[Value]) -> Result<(), String> + Send + Sync + 'static,
    {
        self.on_with_options(event, OnOptions::default(), listener)
    }

    pub fn on_with_options<F>(
        &self,
        event: impl Into<EventName>,
        options: OnOptions,
        listener: F,
    ) -> ListenerId
    where
        F: Fn(&[Value]) -> Result<(), String> + Send + Sync + 'static,
    {
        self.add_sync(event.into(), options.ttl, listener, false)
    }

    pub fn prependListener<F>(&self, event: impl Into<EventName>, listener: F) -> ListenerId
    where
        F: Fn(&[Value]) -> Result<(), String> + Send + Sync + 'static,
    {
        self.add_sync(event.into(), None, listener, true)
    }

    pub fn once<F>(&self, event: impl Into<EventName>, listener: F) -> ListenerId
    where
        F: Fn(&[Value]) -> Result<(), String> + Send + Sync + 'static,
    {
        self.add_sync(event.into(), Some(1), listener, false)
    }

    pub fn many<F>(&self, event: impl Into<EventName>, ttl: usize, listener: F) -> ListenerId
    where
        F: Fn(&[Value]) -> Result<(), String> + Send + Sync + 'static,
    {
        self.add_sync(event.into(), Some(ttl), listener, false)
    }

    pub fn off(&self, listener_id: ListenerId) -> bool {
        let mut state = self.state.lock().unwrap();
        let before = state.listeners.len();
        state
            .listeners
            .retain(|listener| listener.id != listener_id);
        before != state.listeners.len()
    }

    pub fn removeAllListeners(&self) {
        self.state.lock().unwrap().listeners.clear();
    }

    pub fn listener_count(&self, event: impl Into<EventName>) -> usize {
        let event = event.into();
        self.state
            .lock()
            .unwrap()
            .listeners
            .iter()
            .filter(|listener| self.event_matches(&listener.pattern, &event))
            .count()
    }

    pub fn event_names(&self) -> Vec<EventName> {
        let mut names = Vec::new();
        let state = self.state.lock().unwrap();
        for listener in &state.listeners {
            if !names.contains(&listener.pattern) {
                names.push(listener.pattern.clone());
            }
        }
        names
    }

    pub fn emit(
        &self,
        event: impl Into<EventName>,
        payload: EventPayload,
    ) -> Result<usize, EmitError> {
        let event = event.into();
        let payload: Arc<[Value]> = payload.into();
        let calls = self.matching_listeners(&event);
        let mut emitted = 0;
        for listener in calls {
            let error = |message| EmitError::Listener {
                event: event.to_string(),
                listener_id: listener.id,
                message,
            };
            let runtime = if matches!(&listener.callback, ListenerCallback::Async(_)) {
                Some(tokio::runtime::Handle::try_current().map_err(|err| error(err.to_string()))?)
            } else {
                None
            };
            if !self.claim_listener(&listener) {
                continue;
            }
            match listener.callback {
                ListenerCallback::Sync(callback) => callback(&payload).map_err(error)?,
                ListenerCallback::Async(callback) => {
                    let pending = callback(payload.clone(), None);
                    let event = event.to_string();
                    runtime.expect("async listener has a runtime").spawn(async move {
                        if let Err(message) = pending.await {
                            tracing::error!(%event, listener_id = listener.id, %message, "event listener failed");
                        }
                    });
                }
            }
            emitted += 1;
        }
        Ok(emitted)
    }

    pub async fn emitAsync(
        &self,
        event: impl Into<EventName>,
        payload: EventPayload,
    ) -> Result<usize, EmitError> {
        self.emit_async_in_context(event.into(), payload, None)
            .await
    }

    /// Delivers an event inside the caller's existing DI request context for
    /// modules configured to inherit it.
    pub async fn emitAsyncWithContext(
        &self,
        event: impl Into<EventName>,
        payload: EventPayload,
        context: EventContext,
    ) -> Result<usize, EmitError> {
        self.emit_async_in_context(event.into(), payload, Some(context))
            .await
    }

    async fn emit_async_in_context(
        &self,
        event: EventName,
        payload: EventPayload,
        context: Option<EventContext>,
    ) -> Result<usize, EmitError> {
        let payload: Arc<[Value]> = payload.into();
        let mut emitted = 0;
        let mut pending = Vec::new();
        for listener in self.matching_listeners(&event) {
            if !self.claim_listener(&listener) {
                continue;
            }
            match listener.callback {
                ListenerCallback::Sync(callback) => {
                    callback(&payload).map_err(|message| EmitError::Listener {
                        event: event.to_string(),
                        listener_id: listener.id,
                        message,
                    })?
                }
                ListenerCallback::Async(callback) => {
                    pending.push((listener.id, callback(payload.clone(), context.clone())))
                }
            }
            emitted += 1;
        }
        for (listener_id, result) in futures_util::future::join_all(
            pending
                .into_iter()
                .map(|(id, pending)| async move { (id, pending.await) }),
        )
        .await
        {
            result.map_err(|message| EmitError::Listener {
                event: event.to_string(),
                listener_id,
                message,
            })?;
        }
        Ok(emitted)
    }

    fn matching_listeners(&self, event: &EventName) -> Vec<Listener> {
        self.state
            .lock()
            .unwrap()
            .listeners
            .iter()
            .filter(|listener| self.event_matches(&listener.pattern, event))
            .cloned()
            .collect()
    }

    fn claim_listener(&self, listener: &Listener) -> bool {
        if listener.remaining.is_none() {
            return true;
        }
        let mut state = self.state.lock().unwrap();
        let Some(index) = state
            .listeners
            .iter()
            .position(|item| item.id == listener.id)
        else {
            return false;
        };
        let remaining = state.listeners[index].remaining.get_or_insert(0);
        let claimed = *remaining > 0;
        *remaining = remaining.saturating_sub(1);
        if *remaining == 0 {
            state.listeners.remove(index);
        }
        claimed
    }

    pub fn emit_single(
        &self,
        event: impl Into<EventName>,
        payload: Value,
    ) -> Result<usize, EmitError> {
        self.emit(event, vec![payload])
    }

    pub(crate) fn add_sync<F>(
        &self,
        pattern: EventName,
        ttl: Option<usize>,
        listener: F,
        prepend: bool,
    ) -> ListenerId
    where
        F: Fn(&[Value]) -> Result<(), String> + Send + Sync + 'static,
    {
        self.insert_listener(
            pattern,
            ttl,
            ListenerCallback::Sync(Arc::new(listener)),
            prepend,
        )
    }

    pub(crate) fn add_async(
        &self,
        pattern: EventName,
        ttl: Option<usize>,
        listener: impl Fn(Arc<[Value]>, Option<EventContext>) -> AsyncListenerFuture
        + Send
        + Sync
        + 'static,
        prepend: bool,
    ) -> ListenerId {
        self.insert_listener(
            pattern,
            ttl,
            ListenerCallback::Async(Arc::new(listener)),
            prepend,
        )
    }

    fn insert_listener(
        &self,
        pattern: EventName,
        ttl: Option<usize>,
        callback: ListenerCallback,
        prepend: bool,
    ) -> ListenerId {
        let mut state = self.state.lock().unwrap();
        let id = state.next_id;
        state.next_id += 1;
        let listener = Listener {
            id,
            pattern,
            callback,
            remaining: ttl,
        };
        if prepend {
            state.listeners.insert(0, listener);
        } else {
            state.listeners.push(listener);
        }
        id
    }

    fn event_matches(&self, pattern: &EventName, event: &EventName) -> bool {
        if pattern == event {
            return true;
        }
        if !self.options.wildcard {
            return false;
        }
        let pattern = pattern.parts(&self.options.delimiter);
        let event = event.parts(&self.options.delimiter);
        wildcard_match(&pattern, &event)
    }
}

fn wildcard_match(pattern: &[String], event: &[String]) -> bool {
    fn inner(
        pattern: &[String],
        event: &[String],
        memo: &mut HashMap<(usize, usize), bool>,
        i: usize,
        j: usize,
    ) -> bool {
        if let Some(value) = memo.get(&(i, j)) {
            return *value;
        }
        let result = if i == pattern.len() {
            j == event.len()
        } else if pattern[i] == "**" {
            inner(pattern, event, memo, i + 1, j)
                || (j < event.len() && inner(pattern, event, memo, i, j + 1))
        } else {
            j < event.len()
                && (pattern[i] == "*" || pattern[i] == event[j])
                && inner(pattern, event, memo, i + 1, j + 1)
        };
        memo.insert((i, j), result);
        result
    }

    inner(pattern, event, &mut HashMap::new(), 0, 0)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use std::sync::{Arc, Mutex};

    #[test]
    fn supports_wildcard_namespaces() {
        let emitter = EventEmitter2::new(ConstructorOptions {
            wildcard: true,
            ..Default::default()
        });
        let seen = Arc::new(Mutex::new(Vec::new()));
        let seen_listener = seen.clone();
        emitter.on("order.*", move |payload| {
            seen_listener.lock().unwrap().push(payload[0].clone());
            Ok(())
        });

        assert_eq!(emitter.emit_single("order.created", json!(1)).unwrap(), 1);
        assert_eq!(emitter.emit_single("order.deleted", json!(2)).unwrap(), 1);
        assert_eq!(*seen.lock().unwrap(), vec![json!(1), json!(2)]);
    }
}
