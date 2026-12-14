//! Rust port of `@nestjs/event-emitter`.
//!
//! Source baseline: `event-emitter-upstream` package `@nestjs/event-emitter`
//! 3.1.0.
//!
//! Upstream delegates event dispatching to npm `eventemitter2`. Existing Rust
//! event-emitter crates do not cover the EventEmitter2 surface Nest uses
//! (wildcard namespaces, prepend listeners, TTL/many listeners, and multi-arg
//! payloads), so this crate includes a small Rust-native `EventEmitter2`.

#![allow(non_snake_case, non_camel_case_types)]

extern crate self as event_emitter;

pub mod constants;
pub mod decorators;
pub mod event_emitter_module;
pub mod event_emitter_readiness_watcher;
pub mod event_subscribers_loader;
pub mod eventemitter2;
pub mod events_metadata_accessor;
pub mod interfaces;
pub mod utils;
#[doc(hidden)]
pub use inventory;

pub use constants::{EVENT_EMITTER_MODULE_OPTIONS, EVENT_LISTENER_METADATA, EVENT_PAYLOAD};
pub use decorators::{OnEvent, OnEventMetadata, OnEventType};
pub use event_emitter_macros::EventSubscriber;
pub use event_emitter_module::{DynamicModule, EventEmitterModule, Provider, ProviderKind};
pub use event_emitter_readiness_watcher::{
    EventEmitterReadinessWatcher, ReadinessError, ReadinessResult,
};
pub use event_subscribers_loader::{
    EventListener, EventSubscriberError, EventSubscriberResult, EventSubscribersLoader,
};
pub use eventemitter2::{
    ConstructorOptions, EmitError, EventEmitter2, EventName, EventPayload, ListenerId, OnOptions,
};
pub use events_metadata_accessor::EventsMetadataAccessor;
pub use interfaces::{EventEmitterModuleOptions, EventPayloadHost, OnEventOptions};
