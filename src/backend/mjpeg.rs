use std::{collections::HashMap, sync::Arc};

use anyhow::{Context, Result};

use tokio::sync::Mutex;
use tracing::{error, warn};

use crate::{
    backend::{
        Backend,
        utils::{decode_jpg, decode_packet},
    },
    hub::{ChannelId, Hub, Notif},
    servers::ConnectionId,
};

const FIRST_FRAME: usize = 1;

struct Header {
    id: usize,
}

const HEADER_LENGTH: usize = std::mem::size_of::<u32>() * 1;

impl From<[u8; HEADER_LENGTH]> for Header {
    fn from(value: [u8; HEADER_LENGTH]) -> Self {
        Self {
            id: u32::from_be_bytes(value[0..4].try_into().unwrap()) as usize,
        }
    }
}

async fn connection_handler(hub: Arc<Mutex<Hub>>, id: ConnectionId) -> Result<()> {
    let backend = Backend::MJpeg;
    let cid = &ChannelId::FromStreamer(backend, id);
    let mut frame_receiver = hub.lock().await.subscribe(cid, 100);
    let mut frames_map = HashMap::new();
    let mut cursor = FIRST_FRAME;

    while let Some(frame) = frame_receiver.recv().await {
        match frame {
            Notif::Packet(packet_bytes, _) => {
                let (header, frame) = match decode_packet::<Header, HEADER_LENGTH>(packet_bytes) {
                    Ok(r) => r,
                    Err(e) => {
                        warn!("{e}");
                        continue;
                    }
                };

                let (pixels, width, height) = decode_jpg(frame);
                frames_map.insert(header.id, (header, pixels, width, height));

                // Frames may arrive out of order, so they are buffered until the
                // next expected frame becomes available.
                while let Some((_, frame, width, height)) = frames_map.remove(&cursor) {
                    let notif = Notif::SharedFrame {
                        frame: Arc::new(frame),
                        id,
                        dims: (width, height),
                    };

                    let _ = hub.lock().await.clone_send(notif, &ChannelId::FromBackend);

                    cursor += 1;
                }
            }

            _ => {
                warn!(
                    "Received unexpected notification type in connection handler for streamer {id}"
                );
            }
        }
    }

    Ok(())
}

pub async fn mjpeg_backend(hub: Arc<Mutex<Hub>>) -> Result<()> {
    let backend = Backend::MJpeg;
    let mut frame_receiver = hub
        .lock()
        .await
        .subscribe(&ChannelId::NewConnection(backend), 100);

    backend
        .notif_ready(hub.clone())
        .await
        .context("Failed to notify backend readiness")?;

    while let Some(frame) = frame_receiver.recv().await {
        match frame {
            Notif::NewConnection(id) => {
                let hub = hub.clone();

                tokio::spawn(async move {
                    if let Err(error) = connection_handler(hub, id).await {
                        error!(
                            "Connection handler for streamer connection {id} terminated with an error: {error}"
                        );
                    }
                });
            }

            _ => {
                warn!("Received unexpected notification type in backend dispatcher");
            }
        }
    }

    Ok(())
}
