use crate::eventemitter2::ConstructorOptions;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EventEmitterModuleOptions {
    pub constructor: ConstructorOptions,
    pub global: bool,
    pub inherit_request_context_id: bool,
}

impl Default for EventEmitterModuleOptions {
    fn default() -> Self {
        Self {
            constructor: ConstructorOptions::default(),
            global: true,
            inherit_request_context_id: false,
        }
    }
}
