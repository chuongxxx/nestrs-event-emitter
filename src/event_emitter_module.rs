use crate::event_emitter_readiness_watcher::EventEmitterReadinessWatcher;
use crate::event_subscribers_loader::EventSubscribersLoader;
use crate::eventemitter2::EventEmitter2;
use crate::interfaces::EventEmitterModuleOptions;
use nest_core::{
    discovery::DiscoveryModule,
    hooks::NativeLifecycle,
    injector::{
        instance_wrapper::{
            DependencySpec, InjectionToken, Instance, NativeConstructor, Provider as CoreProvider,
        },
        module::ProviderRegistration,
        modules_container::ModulesContainer,
    },
    interfaces::module_definition_interface::{
        IntoModuleDefinition, ModuleDefinition, ModuleMetadata, NativeProvider,
    },
};
use std::sync::{Arc, Weak};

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
        module.imports.push(DiscoveryModule::definition());
        let emitter = InjectionToken::of::<EventEmitter2>();
        let readiness = InjectionToken::of::<EventEmitterReadinessWatcher>();
        let loader = InjectionToken::of::<EventSubscribersLoader>();
        let discovery = InjectionToken::of::<Weak<ModulesContainer>>();
        let subscriber_options = self.subscribers_loader.options().clone();
        let subscribers_loader = self.subscribers_loader;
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
                Arc::new(subscriber_options),
            ),
            NativeProvider::value(
                InjectionToken::of::<crate::EventsMetadataAccessor>(),
                "EventsMetadataAccessor",
                Arc::new(crate::EventsMetadataAccessor::new()),
            ),
            NativeProvider::value(
                loader,
                "EventSubscribersLoader",
                Arc::new(subscribers_loader.clone()),
            ),
            NativeProvider::new(ProviderRegistration::custom(
                InjectionToken::of::<SubscriberLifecycle>(),
                "SubscriberLifecycle",
                CoreProvider::Factory {
                    inject: vec![discovery.clone()],
                },
            ))
            .with_constructor(NativeConstructor::sync(
                vec![DependencySpec::required(discovery)],
                move |args| {
                    let discovery = args
                        .into_iter()
                        .next()
                        .flatten()
                        .ok_or("missing event discovery service")?
                        .downcast::<Weak<ModulesContainer>>()
                        .map_err(|_| "invalid event discovery service")?;
                    Ok(Arc::new(SubscriberLifecycle {
                        loader: subscribers_loader.clone(),
                        discovery,
                    }) as Instance)
                },
            ))
            .with_lifecycle(NativeLifecycle {
                onApplicationBootstrap: Some(Arc::new(|instance, _| {
                    Box::pin(async move {
                        let instance = instance
                            .downcast::<SubscriberLifecycle>()
                            .map_err(|_| "invalid event subscriber loader")?;
                        let modules = instance
                            .discovery
                            .upgrade()
                            .ok_or("event module registry was closed")?;
                        instance.loader.discover(&modules)?;
                        instance.loader.onApplicationBootstrap();
                        Ok(())
                    })
                })),
                onApplicationShutdown: Some(Arc::new(|instance, _| {
                    Box::pin(async move {
                        let instance = instance
                            .downcast::<SubscriberLifecycle>()
                            .map_err(|_| "invalid event subscriber loader")?;
                        instance.loader.onApplicationShutdown();
                        Ok(())
                    })
                })),
                ..Default::default()
            }),
        ];
        Ok(ModuleDefinition::dynamic_module(module))
    }
}

struct SubscriberLifecycle {
    loader: EventSubscribersLoader,
    discovery: Arc<Weak<ModulesContainer>>,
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
