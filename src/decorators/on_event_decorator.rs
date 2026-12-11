use crate::eventemitter2::EventName;
use crate::interfaces::OnEventOptions;

pub type OnEventType = EventName;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OnEventMetadata {
    pub event: OnEventType,
    pub options: Option<OnEventOptions>,
}

pub fn OnEvent(event: impl Into<OnEventType>, options: Option<OnEventOptions>) -> OnEventMetadata {
    OnEventMetadata {
        event: event.into(),
        options,
    }
}
