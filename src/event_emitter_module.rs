use crate::event_emitter_readiness_watcher::EventEmitterReadinessWatcher;
use crate::event_subscribers_loader::EventSubscribersLoader;
use crate::eventemitter2::EventEmitter2;
use crate::interfaces::EventEmitterModuleOptions;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ProviderKind {
    EventSubscribersLoader,
    EventsMetadataAccessor,
    EventEmitterReadinessWatcher,
    EventEmitterModuleOptions,
    EventEmitter2,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Provider {
    pub kind: ProviderKind,
}

#[derive(Clone)]
pub struct DynamicModule {
    pub global: bool,
    pub providers: Vec<Provider>,
    pub exports: Vec<ProviderKind>,
    pub event_emitter: EventEmitter2,
    pub readiness_watcher: EventEmitterReadinessWatcher,
    pub subscribers_loader: EventSubscribersLoader,
}

pub struct EventEmitterModule;

impl EventEmitterModule {
    pub fn forRoot(options: Option<EventEmitterModuleOptions>) -> DynamicModule {
        let options = options.unwrap_or_default();
        let event_emitter = EventEmitter2::new(options.constructor.clone());
        let readiness_watcher = EventEmitterReadinessWatcher::new();
        let subscribers_loader = EventSubscribersLoader::new(
            event_emitter.clone(),
            readiness_watcher.clone(),
            options.clone(),
        );

        DynamicModule {
            global: options.global,
            providers: vec![
                Provider {
                    kind: ProviderKind::EventSubscribersLoader,
                },
                Provider {
                    kind: ProviderKind::EventsMetadataAccessor,
                },
                Provider {
                    kind: ProviderKind::EventEmitterReadinessWatcher,
                },
                Provider {
                    kind: ProviderKind::EventEmitterModuleOptions,
                },
                Provider {
                    kind: ProviderKind::EventEmitter2,
                },
            ],
            exports: vec![
                ProviderKind::EventEmitter2,
                ProviderKind::EventEmitterReadinessWatcher,
            ],
            event_emitter,
            readiness_watcher,
            subscribers_loader,
        }
    }
}
