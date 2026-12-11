use event_emitter::{
    ConstructorOptions, EventEmitter2, EventEmitterModule, EventEmitterModuleOptions,
    EventListener, OnEvent, OnEventOptions,
};
use serde_json::json;
use std::sync::{Arc, Mutex};

#[test]
fn module_for_root_defaults_to_global_and_exports_emitter() {
    let module = EventEmitterModule::forRoot(None);

    assert!(module.global);
    assert_eq!(module.exports.len(), 2);
}

#[test]
fn on_event_metadata_registers_listener_and_emits_payload() {
    let module = EventEmitterModule::forRoot(Some(EventEmitterModuleOptions {
        constructor: ConstructorOptions {
            wildcard: true,
            ..Default::default()
        },
        ..Default::default()
    }));
    let seen = Arc::new(Mutex::new(Vec::new()));
    let seen_listener = seen.clone();

    module.subscribers_loader.add_listener(EventListener::new(
        OnEvent("user.*", None),
        move |payload| {
            seen_listener.lock().unwrap().push(payload[0].clone());
            Ok(())
        },
    ));
    module.subscribers_loader.onApplicationBootstrap();

    assert_eq!(
        module
            .event_emitter
            .emit("user.created", vec![json!({"id": 1})])
            .unwrap(),
        1
    );
    assert_eq!(*seen.lock().unwrap(), vec![json!({"id": 1})]);
}

#[test]
fn suppress_errors_matches_upstream_default() {
    let module = EventEmitterModule::forRoot(None);
    module.subscribers_loader.add_listener(EventListener::new(
        OnEvent("broken", Some(OnEventOptions::default())),
        |_payload| Err(event_emitter::EventSubscriberError::Listener("boom".into())),
    ));
    module.subscribers_loader.onApplicationBootstrap();

    assert!(module.subscribers_loader.emit("broken", vec![]).is_ok());
}

#[test]
fn many_listener_expires_after_ttl() {
    let emitter = EventEmitter2::default();
    emitter.many("tick", 2, |_payload| Ok(()));

    assert_eq!(emitter.emit("tick", vec![]).unwrap(), 1);
    assert_eq!(emitter.emit("tick", vec![]).unwrap(), 1);
    assert_eq!(emitter.emit("tick", vec![]).unwrap(), 0);
}
