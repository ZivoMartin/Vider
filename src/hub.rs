use std::sync::Arc;

use notifier_hub::notifier::NotifierHub;

pub type Hub = NotifierHub<Arc<Vec<u8>>, &'static str>;

pub const FROM_BACKEND: &'static str = "backend";
pub const FROM_STREAMER: &'static str = "streamer";
