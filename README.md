# nestrs-event-emitter

Rust port of `@nestjs/event-emitter` 3.1.0.

This crate keeps the upstream module/decorator/provider names traceable while
using Rust-native registration APIs instead of TypeScript decorators and
reflection metadata. The npm `eventemitter2` dependency is represented by the
local `EventEmitter2` implementation because the available Rust event-emitter
crates do not match the Nest/EventEmitter2 feature set closely enough.
