use crate::decorators::OnEventMetadata;
use crate::event_emitter_readiness_watcher::EventEmitterReadinessWatcher;
use crate::eventemitter2::{EmitError, EventEmitter2, EventName, EventPayload};
use crate::interfaces::{EventEmitterModuleOptions, OnEventOptions};
use serde_json::Value;
use std::sync::{Arc, Mutex};
use thiserror::Error;

pub type EventSubscriberResult<T> = Result<T, EventSubscriberError>;

#[derive(Debug, Error, PartialEq, Eq)]
pub enum EventSubscriberError {
    #[error("{0}")]
    Listener(String),
    #[error(transparent)]
    Emit(#[from] EmitError),
}

#[derive(Clone)]
pub struct EventListener {
    pub metadata: OnEventMetadata,
    callback: Arc<dyn Fn(&[Value]) -> EventSubscriberResult<()> + Send + Sync + 'static>,
}

impl EventListener {
    pub fn new<F>(metadata: OnEventMetadata, callback: F) -> Self
    where
        F: Fn(&[Value]) -> EventSubscriberResult<()> + Send + Sync + 'static,
    {
        Self {
            metadata,
            callback: Arc::new(callback),
        }
    }
}

#[derive(Clone)]
pub struct EventSubscribersLoader {
    eventEmitter: Arc<Mutex<EventEmitter2>>,
    eventEmitterReadinessWatcher: EventEmitterReadinessWatcher,
    options: EventEmitterModuleOptions,
    listeners: Arc<Mutex<Vec<EventListener>>>,
}

impl EventSubscribersLoader {
    pub fn new(
        eventEmitter: EventEmitter2,
        eventEmitterReadinessWatcher: EventEmitterReadinessWatcher,
        options: EventEmitterModuleOptions,
    ) -> Self {
        Self {
            eventEmitter: Arc::new(Mutex::new(eventEmitter)),
            eventEmitterReadinessWatcher,
            options,
            listeners: Arc::new(Mutex::new(Vec::new())),
        }
    }

    pub fn add_listener(&self, listener: EventListener) {
        self.listeners.lock().unwrap().push(listener);
    }

    pub fn onApplicationBootstrap(&self) {
        match self.loadEventListeners() {
            Ok(()) => self.eventEmitterReadinessWatcher.setReady(),
            Err(error) => self
                .eventEmitterReadinessWatcher
                .setErrored(error.to_string()),
        }
    }

    pub fn onApplicationShutdown(&self) {
        self.eventEmitter.lock().unwrap().removeAllListeners();
    }

    pub fn loadEventListeners(&self) -> EventSubscriberResult<()> {
        for listener in self.listeners.lock().unwrap().clone() {
            self.subscribeToEventIfListener(listener)?;
        }
        Ok(())
    }

    pub fn emit(
        &self,
        event: impl Into<EventName>,
        payload: EventPayload,
    ) -> Result<usize, EmitError> {
        self.eventEmitter.lock().unwrap().emit(event, payload)
    }

    fn subscribeToEventIfListener(&self, listener: EventListener) -> EventSubscriberResult<()> {
        let options = listener.metadata.options.clone();
        let callback = listener.callback.clone();
        let event = listener.metadata.event.clone();

        let emitter = self.eventEmitter.lock().unwrap();
        if options
            .as_ref()
            .map(|item| item.prependListener)
            .unwrap_or(false)
        {
            emitter.prependListener(event, move |payload| {
                wrapFunctionInTryCatchBlocks(callback.as_ref(), payload, options.as_ref())
                    .map_err(|error| error.to_string())
            });
        } else {
            let on_options = options
                .as_ref()
                .map(|item| item.on_options.clone())
                .unwrap_or_default();
            emitter.on_with_options(event, on_options, move |payload| {
                wrapFunctionInTryCatchBlocks(callback.as_ref(), payload, options.as_ref())
                    .map_err(|error| error.to_string())
            });
        }
        Ok(())
    }

    pub fn getRequestFromEventPayload(eventPayload: &[Value]) -> Option<Value> {
        match eventPayload {
            [] => None,
            [single] => Some(single.clone()),
            many => Some(Value::Array(many.to_vec())),
        }
    }

    pub fn options(&self) -> &EventEmitterModuleOptions {
        &self.options
    }
}

fn wrapFunctionInTryCatchBlocks(
    callback: &(dyn Fn(&[Value]) -> EventSubscriberResult<()> + Send + Sync + 'static),
    args: &[Value],
    options: Option<&OnEventOptions>,
) -> EventSubscriberResult<()> {
    match callback(args) {
        Ok(()) => Ok(()),
        Err(_) if options.and_then(|item| item.suppressErrors).unwrap_or(true) => Ok(()),
        Err(error) => Err(error),
    }
}
