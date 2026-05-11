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

use crate::Hub;
use crate::hub;

pub async fn web_server(hub: Arc<Mutex<Hub>>, host: String) -> Result<()> {
    let listener = TcpListener::bind(&host)
        .await
        .context(format!("Failed to bind to {host}"))?;

    println!("WebSocket server on {host}");

    loop {
        let connection = listener.accept().await;
        let (stream, addr) = match connection {
            Ok(c) => c,
            Err(e) => {
                eprintln!("Failed to receive new connection: {e}");
                continue;
            }
        };

        println!("New WS connection: {addr}");

        let mut frame_receiver = hub.lock().await.subscribe(&hub::FROM_BACKEND, 10);
        tokio::spawn(async move {
            let ws_stream = match accept_async(stream).await {
                Ok(ws) => ws,
                Err(e) => {
                    eprintln!("WebSocket handshake failed: {e}");
                    return;
                }
            };
            println!("WebSocket handshake done");

            let (mut write, _) = ws_stream.split();

            loop {
                match frame_receiver.recv().await {
                    Some(frame) => {
                        if let Err(e) = write
                            .send(WebMessage::Binary(Bytes::from(frame.as_ref().clone())))
                            .await
                        {
                            eprintln!("Failed to send frame on the web socket: {e}")
                        }
                    }
                    _ => {
                        println!("Web: Stoping the connection from the web server.");
                        break;
                    }
                }
            }
        });
    }
}
