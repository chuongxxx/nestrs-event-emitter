# Port Map

Source baseline: `event-emitter-upstream/lib`, package `@nestjs/event-emitter`
3.1.0.

| Upstream | Rust |
| --- | --- |
| `index.ts` | `src/lib.rs` |
| `constants.ts` | `src/constants.rs` |
| `event-emitter.module.ts` | `src/event_emitter_module.rs` |
| `event-emitter-readiness.watcher.ts` | `src/event_emitter_readiness_watcher.rs` |
| `event-subscribers.loader.ts` | `src/event_subscribers_loader.rs` |
| `events-metadata.accessor.ts` | `src/events_metadata_accessor.rs` |
| `decorators/index.ts` | `src/decorators/mod.rs` |
| `decorators/on-event.decorator.ts` | `src/decorators/on_event_decorator.rs` |
| `interfaces/index.ts` | `src/interfaces/mod.rs` |
| `interfaces/event-emitter-options.interface.ts` | `src/interfaces/event_emitter_options_interface.rs` |
| `interfaces/event-payload-host.interface.ts` | `src/interfaces/event_payload_host_interface.rs` |
| `interfaces/on-event-options.interface.ts` | `src/interfaces/on_event_options_interface.rs` |
| `utils/promise-with-resolvers.ts` | `src/utils/promise_with_resolvers.rs` |
| npm `eventemitter2` dependency | `src/eventemitter2.rs` |
