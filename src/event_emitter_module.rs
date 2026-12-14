use crate::event_emitter_readiness_watcher::EventEmitterReadinessWatcher;
use crate::event_subscribers_loader::EventSubscribersLoader;
use crate::eventemitter2::EventEmitter2;
use crate::interfaces::EventEmitterModuleOptions;
use nest_core::{
    hooks::NativeLifecycle,
    injector::instance_wrapper::InjectionToken,
    interfaces::module_definition_interface::{
        IntoModuleDefinition, ModuleDefinition, ModuleMetadata, NativeProvider,
    },
};
use std::sync::Arc;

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

impl IntoModuleDefinition for DynamicModule {
    fn into_module_definition(self) -> Result<ModuleDefinition, String> {
        let mut module = ModuleMetadata::new::<EventEmitterModule>("EventEmitterModule");
        module.global = self.global;
        let emitter = InjectionToken::of::<EventEmitter2>();
        let readiness = InjectionToken::of::<EventEmitterReadinessWatcher>();
        let loader = InjectionToken::of::<EventSubscribersLoader>();
        module.exports = vec![emitter.clone(), readiness.clone()];
        module.providers = vec![
            NativeProvider::value(emitter, "EventEmitter2", Arc::new(self.event_emitter)),
            NativeProvider::value(
                readiness,
                "EventEmitterReadinessWatcher",
                Arc::new(self.readiness_watcher),
            ),
            NativeProvider::value(
                InjectionToken::named(crate::EVENT_EMITTER_MODULE_OPTIONS),
                "EventEmitterModuleOptions",
                Arc::new(self.subscribers_loader.options().clone()),
            ),
            NativeProvider::value(
                InjectionToken::of::<crate::EventsMetadataAccessor>(),
                "EventsMetadataAccessor",
                Arc::new(crate::EventsMetadataAccessor::new()),
            ),
            NativeProvider::value(
                loader,
                "EventSubscribersLoader",
                Arc::new(self.subscribers_loader),
            )
            .with_lifecycle(NativeLifecycle {
                onApplicationBootstrap: Some(Arc::new(|instance, _| {
                    Box::pin(async move {
                        let loader = instance
                            .downcast::<EventSubscribersLoader>()
                            .map_err(|_| "invalid event subscriber loader")?;
                        loader.onApplicationBootstrap();
                        Ok(())
                    })
                })),
                onApplicationShutdown: Some(Arc::new(|instance, _| {
                    Box::pin(async move {
                        let loader = instance
                            .downcast::<EventSubscribersLoader>()
                            .map_err(|_| "invalid event subscriber loader")?;
                        loader.onApplicationShutdown();
                        Ok(())
                    })
                })),
                ..Default::default()
            }),
        ];
        Ok(ModuleDefinition::dynamic_module(module))
    }
}

#[derive(Default)]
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
