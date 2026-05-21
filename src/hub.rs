use std::sync::Arc;

use notifier_hub::notifier::NotifierHub;

use crate::{backend::Backend, servers::ConnectionId};

#[derive(Clone, Debug, Copy, Hash, PartialEq, Eq)]
pub enum ChannelId {
    FromBackend,
    FromStreamer(Backend, ConnectionId),
    NewConnection(Backend),
    BackendReady(Backend),
}

#[derive(Debug, Clone)]
pub enum Notif {
    Packet(Vec<u8>, ConnectionId),
    SharedFrame {
        frame: Arc<Vec<u8>>,
        id: ConnectionId,
        dims: (usize, usize),
    },
    NewConnection(ConnectionId),
    BackendReady(Backend),
}

pub type Hub = NotifierHub<Notif, ChannelId>;
