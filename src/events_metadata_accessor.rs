use crate::decorators::OnEventMetadata;

#[derive(Debug, Default, Clone)]
pub struct EventsMetadataAccessor;

impl EventsMetadataAccessor {
    pub fn new() -> Self {
        Self
    }

    pub fn getEventHandlerMetadata(
        &self,
        target: Option<&[OnEventMetadata]>,
    ) -> Option<Vec<OnEventMetadata>> {
        target.and_then(|metadata| {
            if metadata.is_empty() {
                None
            } else {
                Some(metadata.to_vec())
            }
        })
    }
}
