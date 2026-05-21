use anyhow::{Context, Result};
use futures_util::future::select_all;
use std::{
    collections::{HashMap, VecDeque, hash_map::Entry},
    sync::Arc,
    time::Duration,
};
use tokio::{sync::Mutex, time::sleep};
use tracing::{debug, error, info, warn};

use crate::{
    backend::{
        Backend,
        utils::{decode_jpg, decode_packet},
    },
    hub::{ChannelId, Hub, Notif},
};

const FIRST_FRAME: usize = 1;
const FPS: u64 = 60;

struct Header {
    id: usize,
    n: usize,
}

const HEADER_LENGTH: usize = std::mem::size_of::<u32>() * 2;
impl From<[u8; HEADER_LENGTH]> for Header {
    fn from(value: [u8; HEADER_LENGTH]) -> Self {
        Self {
            id: u32::from_be_bytes(value[0..4].try_into().unwrap()) as usize,
            n: u32::from_be_bytes(value[4..8].try_into().unwrap()) as usize,
        }
    }
}

pub async fn frame_unifier(hub: Arc<Mutex<Hub>>) -> Result<u32> {
    let backend = Backend::Unifier;
    let mut completed = 0;
    let mut map = HashMap::<usize, Vec<_>>::new();
    let mut cursor = FIRST_FRAME;
    let mut receivers = vec![
        hub.lock()
            .await
            .subscribe(&ChannelId::NewConnection(backend), 100),
    ];
    let mut messages = VecDeque::new();

    backend
        .notif_ready(hub.clone())
        .await
        .context("Failed to notify backend readiness")?;

    loop {
        for receiver in receivers.iter_mut() {
            if let Ok(message) = receiver.try_recv() {
                messages.push_back(message);
            }
        }

        if messages.is_empty() {
            let futures = receivers
                .iter_mut()
                .map(|receiver| Box::pin(receiver.recv()))
                .collect::<Vec<_>>();

            let (message, _, _) = select_all(futures).await;

            match message {
                Some(message) => messages.push_back(message),
                None => break,
            }
        }

        match messages.pop_front() {
            Some(notif) => match notif {
                Notif::NewConnection(id) => {
                    info!("Registering new streamer connection {id} in frame unifier");

                    receivers.push(
                        hub.lock()
                            .await
                            .subscribe(&ChannelId::FromStreamer(backend, id), 100),
                    );
                }

                Notif::Packet(packet_bytes, cid) => {
                    let (header, frame) = match decode_packet::<Header, HEADER_LENGTH>(packet_bytes)
                    {
                        Ok(r) => r,
                        Err(e) => {
                            warn!("{e}");
                            continue;
                        }
                    };

                    let (frame, width, height) = decode_jpg(frame);

                    let frame = Arc::new(frame);
                    let n = header.n;

                    {
                        // Publishing for the solo video
                        let notif = Notif::SharedFrame {
                            frame: frame.clone(),
                            id: (cid + 1) as u64,
                            dims: (width, height),
                        };

                        let _ = hub.lock().await.clone_send(notif, &ChannelId::FromBackend);
                    }

                    match map.entry(header.id) {
                        Entry::Occupied(mut entry) => {
                            entry.get_mut().push((width, height, frame));
                        }

                        Entry::Vacant(entry) => {
                            entry.insert(vec![(width, height, frame)]);
                        }
                    }

                    let old_cursor = cursor;

                    // Frames are merged only once all expected fragments have been received.
                    while let Some(frames) = map.get_mut(&cursor)
                        && frames.len() == n
                    {
                        info!("Frame {cursor} is ready for unification");

                        cursor += 1;

                        let (width, height, first) = frames
                            .pop()
                            .context("Frame fragment buffer is unexpectedly empty")?;
                        let mut unified = first.as_ref().to_owned();

                        for (_, _, frame) in frames {
                            for i in 0..unified.len() {
                                if unified[i] != frame[i] && frame[i] == 0 {
                                    completed += 1;
                                }

                                unified[i] |= frame[i];
                            }
                        }

                        let notif = Notif::SharedFrame {
                            frame: Arc::new(unified),
                            id: 0,
                            dims: (width, height),
                        };

                        let _ = hub.lock().await.clone_send(notif, &ChannelId::FromBackend);

                        debug!("Published unified frame {}", cursor - 1);

                        sleep(Duration::from_millis(1000 / FPS)).await;
                    }

                    for finished in old_cursor..cursor {
                        map.remove(&finished);
                    }
                }

                _ => {
                    warn!("Received unexpected notification type in frame unifier");
                }
            },

            None => {
                error!("Internal message queue was unexpectedly empty");
                break;
            }
        }
    }

    Ok(completed)
}
