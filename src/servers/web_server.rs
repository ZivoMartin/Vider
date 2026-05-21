use anyhow::Context;
use anyhow::Result;
use futures_util::SinkExt;
use futures_util::StreamExt;
use std::sync::Arc;
use tokio::net::TcpListener;
use tokio::sync::Mutex;
use tokio_tungstenite::accept_async;
use tokio_tungstenite::tungstenite::Bytes;
use tokio_tungstenite::tungstenite::Message as WebMessage;
use tracing::{error, info, warn};

use crate::Hub;
use crate::hub::ChannelId;
use crate::hub::Notif;

pub async fn web_server(hub: Arc<Mutex<Hub>>, host: String) -> Result<()> {
    let listener = TcpListener::bind(&host)
        .await
        .with_context(|| format!("Failed to bind WebSocket server to '{host}'"))?;

    info!("WebSocket server listening on {host}");

    loop {
        let connection = listener.accept().await;

        let (stream, addr) = match connection {
            Ok(connection) => connection,
            Err(error) => {
                error!("Failed to accept incoming WebSocket TCP connection: {error}");
                continue;
            }
        };

        info!("Accepted new WebSocket connection from {addr}");

        let mut frame_receiver = hub.lock().await.subscribe(&ChannelId::FromBackend, 10);

        tokio::spawn(async move {
            let ws_stream = match accept_async(stream).await {
                Ok(websocket) => websocket,
                Err(error) => {
                    warn!("WebSocket handshake failed for {addr}: {error}");
                    return;
                }
            };

            info!("WebSocket handshake completed for {addr}");

            let (mut write, _) = ws_stream.split();

            loop {
                match frame_receiver.recv().await {
                    Some(notif) => match notif {
                        Notif::SharedFrame { frame, id, dims } => {
                            let mut bytes = id.to_le_bytes().to_vec();

                            bytes.append(&mut dims.0.to_le_bytes().to_vec());
                            bytes.append(&mut dims.1.to_le_bytes().to_vec());
                            bytes.append(&mut frame.as_ref().to_owned());

                            if let Err(error) =
                                write.send(WebMessage::Binary(Bytes::from(bytes))).await
                            {
                                warn!("Failed to send frame to WebSocket client {addr}: {error}");
                            }
                        }

                        _ => {
                            warn!("Received unexpected notification type in WebSocket worker");
                        }
                    },

                    None => {
                        info!("WebSocket stream for {addr} has been closed");
                        break;
                    }
                }
            }
        });
    }
}
