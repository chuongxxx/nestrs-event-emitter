# nestrs-event-emitter

Rust port of `@nestjs/event-emitter` 3.1.0.

This crate keeps the upstream module/decorator/provider names traceable while
using Rust-native registration APIs instead of TypeScript decorators and
reflection metadata. The npm `eventemitter2` dependency is represented by the
local `EventEmitter2` implementation because the available Rust event-emitter
crates do not match the Nest/EventEmitter2 feature set closely enough.

## Standalone Cargo dependency

```toml
[dependencies]
nestrs-event-emitter = "0.1.5"
```

`EventEmitterModule::forRoot` supplies the emitter and subscribes discovered
providers/controllers when Nest bootstraps. With `nestrs-event-emitter-macros`
0.1.3 or newer, a listener can use a constant as its event name and opt in to
one owned, Serde-deserializable argument with `#[EventPayload]`:

```rust,ignore
const FILE_ATTACHED: &str = "file.attached";

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase")]
struct Attached { file_id: u64 }

#[event_emitter::EventSubscriber]
impl FileListener {
    #[OnEvent(FILE_ATTACHED, event_emitter::OnEventOptions::default())]
    async fn on_attached(&self, #[EventPayload] payload: Attached) {
        self.queue(payload.file_id).await;
    }
}
```

The caller emits exactly one JSON argument for an opted-in listener. Wrong
arity or shape is a listener error handled by `suppressErrors`; the error
does not include the original payload. Existing raw `&[serde_json::Value]`
listeners keep their behavior. Rust consumers upgrading an older lockfile
may need `cargo update -p nestrs-event-emitter-macros --precise 0.1.3`
once that macro version is available.
