use crate::decorators::OnEventMetadata;
use crate::event_emitter_readiness_watcher::EventEmitterReadinessWatcher;
use crate::eventemitter2::{EmitError, EventEmitter2, EventName, EventPayload};
use crate::interfaces::EventEmitterModuleOptions;
use nest_core::injector::{
    instance_wrapper::{ContextId, InjectionToken, Instance},
    module_ref::{ModuleRef, ModuleRefGetOrResolveOpts},
    modules_container::ModulesContainer,
};
use serde_json::Value;
use std::sync::{Arc, Mutex};
use thiserror::Error;

#[doc(hidden)]
pub struct SubscriberRegistration {
    pub owner: fn() -> std::any::TypeId,
    pub bind: fn(Instance, &EventSubscribersLoader),
    pub bind_scoped: fn(ScopedSubscriber, &EventSubscribersLoader),
}
inventory::collect!(SubscriberRegistration);

#[doc(hidden)]
#[derive(Clone)]
pub struct ScopedSubscriber {
    module: ModuleRef,
    token: InjectionToken,
    controller: bool,
    inherit: bool,
}

impl ScopedSubscriber {
    pub async fn resolve(
        &self,
        payload: &[Value],
        context: Option<ContextId>,
    ) -> EventSubscriberResult<(Instance, ContextId)> {
        let context = if let Some(context) = context.filter(|_| self.inherit) {
            context
        } else {
            let context = ContextId::new();
            let request =
                EventSubscribersLoader::getRequestFromEventPayload(payload).unwrap_or(Value::Null);
            let request: Instance = Arc::new(request);
            self.module
                .registerRequestByContextId(request, &context)
                .map_err(EventSubscriberError::Listener)?;
            context
        };
        let instance = if self.controller {
            self.module.resolveController(&self.token, &context).await
        } else {
            self.module
                .resolve(
                    &self.token,
                    Some(context.clone()),
                    ModuleRefGetOrResolveOpts {
                        strict: true,
                        each: false,
                    },
                )
                .await
                .and_then(|result| result.one())
        }
        .map_err(EventSubscriberError::Listener)?;
        Ok((instance, context))
    }
}

#[doc(hidden)]
pub trait ListenerResult {
    fn into_listener_result(self) -> EventSubscriberResult<()>;
}
impl ListenerResult for () {
    fn into_listener_result(self) -> EventSubscriberResult<()> {
        Ok(())
    }
}
impl<E: std::fmt::Display> ListenerResult for Result<(), E> {
    fn into_listener_result(self) -> EventSubscriberResult<()> {
        self.map_err(|error| EventSubscriberError::Listener(error.to_string()))
    }
}

pub type EventSubscriberResult<T> = Result<T, EventSubscriberError>;

#[derive(Debug, Error, PartialEq, Eq)]
pub enum EventSubscriberError {
    #[error("{0}")]
    Listener(String),
    #[error(transparent)]
    Emit(#[from] EmitError),
}

/// Decodes the single event argument for typed subscriber macros.
#[doc(hidden)]
pub fn decode_event_payload<T: serde::de::DeserializeOwned>(
    payload: &[Value],
) -> EventSubscriberResult<T> {
    let [value] = payload else {
        return Err(EventSubscriberError::Listener(
            "typed event listener requires exactly one payload argument".into(),
        ));
    };
    T::deserialize(value).map_err(|_| {
        EventSubscriberError::Listener("event payload does not match the listener type".into())
    })
}

#[derive(Clone)]
pub struct EventListener {
    pub metadata: OnEventMetadata,
    callback: Callback,
}

type SubscriberFuture =
    std::pin::Pin<Box<dyn std::future::Future<Output = EventSubscriberResult<()>> + Send>>;

#[derive(Clone)]
enum Callback {
    Sync(Arc<dyn Fn(&[Value]) -> EventSubscriberResult<()> + Send + Sync>),
    Async(Arc<dyn Fn(Arc<[Value]>, Option<ContextId>) -> SubscriberFuture + Send + Sync>),
}

impl EventListener {
    pub fn new<F>(metadata: OnEventMetadata, callback: F) -> Self
    where
        F: Fn(&[Value]) -> EventSubscriberResult<()> + Send + Sync + 'static,
    {
        Self {
            metadata,
            callback: Callback::Sync(Arc::new(callback)),
        }
    }

    pub fn new_async<F, Fut>(metadata: OnEventMetadata, callback: F) -> Self
    where
        F: Fn(Arc<[Value]>) -> Fut + Send + Sync + 'static,
        Fut: std::future::Future<Output = EventSubscriberResult<()>> + Send + 'static,
    {
        Self::new_contextual(metadata, move |payload, _| callback(payload))
    }

    #[doc(hidden)]
    pub fn new_contextual<F, Fut>(metadata: OnEventMetadata, callback: F) -> Self
    where
        F: Fn(Arc<[Value]>, Option<ContextId>) -> Fut + Send + Sync + 'static,
        Fut: std::future::Future<Output = EventSubscriberResult<()>> + Send + 'static,
    {
        Self {
            metadata,
            callback: Callback::Async(Arc::new(move |args, context| {
                Box::pin(callback(args, context))
            })),
        }
    }
}

#[derive(Clone)]
pub struct EventSubscribersLoader {
    eventEmitter: EventEmitter2,
    eventEmitterReadinessWatcher: EventEmitterReadinessWatcher,
    options: EventEmitterModuleOptions,
    listeners: Arc<Mutex<Vec<EventListener>>>,
}

impl EventSubscribersLoader {
    pub(crate) fn discover(&self, modules: &ModulesContainer) -> Result<(), String> {
        let _graph = modules.tryGraphRead()?;
        let mut registrations = std::collections::HashMap::<_, Vec<_>>::new();
        for registration in inventory::iter::<SubscriberRegistration> {
            registrations
                .entry((registration.owner)())
                .or_default()
                .push(registration);
        }
        for module in modules.values() {
            let module_ref = module
                .getProviderByKey(&InjectionToken::of::<ModuleRef>())
                .and_then(|wrapper| wrapper.instance())
                .and_then(|instance| instance.downcast::<ModuleRef>().ok());
            let providers = module
                .providers()
                .into_iter()
                .map(|(_, wrapper)| (wrapper, false));
            let controllers = module
                .controllers()
                .into_iter()
                .map(|(_, wrapper)| (wrapper, true));
            for (wrapper, controller) in providers.chain(controllers) {
                if wrapper.isAlias() || wrapper.isDetached() {
                    continue;
                }
                let Some(owner) = wrapper.class_ref() else {
                    continue;
                };
                for registration in registrations.get(&owner).into_iter().flatten() {
                    if wrapper.isDependencyTreeStatic() {
                        if let Some(instance) = wrapper.instance() {
                            (registration.bind)(instance, self);
                        }
                    } else if let Some(module) = &module_ref {
                        (registration.bind_scoped)(
                            ScopedSubscriber {
                                module: (**module).clone(),
                                token: wrapper.token.clone(),
                                controller,
                                inherit: self.options.inherit_request_context_id,
                            },
                            self,
                        );
                    }
                }
            }
        }
        Ok(())
    }

    pub fn new(
        eventEmitter: EventEmitter2,
        eventEmitterReadinessWatcher: EventEmitterReadinessWatcher,
        options: EventEmitterModuleOptions,
    ) -> Self {
        Self {
            eventEmitter,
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
        self.eventEmitter.removeAllListeners();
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
        self.eventEmitter.emit(event, payload)
    }

    fn subscribeToEventIfListener(&self, listener: EventListener) -> EventSubscriberResult<()> {
        let options = listener.metadata.options.unwrap_or_default();
        let event = listener.metadata.event;
        let ttl = options.on_options.ttl;
        let prepend = options.prependListener;
        let suppress = options.suppressErrors.unwrap_or(true);
        match listener.callback {
            Callback::Sync(callback)
                if options.on_options.async_listener
                    || options.on_options.next_tick
                    || options.on_options.promisify =>
            {
                self.eventEmitter.add_async(
                    event,
                    ttl,
                    move |payload, _| {
                        let callback = callback.clone();
                        Box::pin(async move { listener_result(callback(&payload), suppress) })
                    },
                    prepend,
                );
            }
            Callback::Sync(callback) => {
                self.eventEmitter.add_sync(
                    event,
                    ttl,
                    move |payload| listener_result(callback(payload), suppress),
                    prepend,
                );
            }
            Callback::Async(callback) => {
                self.eventEmitter.add_async(
                    event,
                    ttl,
                    move |payload, context| {
                        let pending = callback(payload, context);
                        Box::pin(async move { listener_result(pending.await, suppress) })
                    },
                    prepend,
                );
            }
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

fn listener_result(result: EventSubscriberResult<()>, suppress: bool) -> Result<(), String> {
    match result {
        Ok(()) => Ok(()),
        Err(error) if suppress => {
            tracing::error!(%error, "event subscriber failed");
            Ok(())
        }
        Err(error) => Err(error.to_string()),
    }
}
