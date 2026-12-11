#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EventPayloadHost<T> {
    pub payload: T,
}
