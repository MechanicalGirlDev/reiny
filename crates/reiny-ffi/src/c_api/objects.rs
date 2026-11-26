use crate::{LocalBus, Message, Publisher, Session, Subscription, handles};
use std::sync::Arc;

use super::Result;

pub(super) enum Object {
    Bus(Arc<LocalBus>),
    Session(Arc<Session>),
    Publisher(Arc<Publisher>),
    Subscription(Arc<Subscription>),
    Message(Arc<Message>),
    Buffer(Arc<Vec<u8>>),
}

pub(super) fn insert(object: Object) -> Result<u64> {
    handles::insert(Arc::new(object), false)
}
