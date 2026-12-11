use crate::eventemitter2::OnOptions;

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct OnEventOptions {
    pub on_options: OnOptions,
    pub prependListener: bool,
    pub suppressErrors: Option<bool>,
}
