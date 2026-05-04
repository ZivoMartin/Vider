use anyhow::Context;
use anyhow::Result;
use futures_util::SinkExt;
use futures_util::StreamExt;
use std::sync::Arc;
use tokio::net::TcpListener;
use tokio::select;
use tokio::sync::broadcast::Receiver;
use tokio_tungstenite::accept_async;
use tokio_tungstenite::tungstenite::Bytes;
use tokio_tungstenite::tungstenite::Message as WebMessage;

pub async fn web_server(mut frame_receiver: Receiver<Arc<Vec<u8>>>, host: String) -> Result<()> {
    let listener = TcpListener::bind(&host)
        .await
        .context(format!("Failed to bind to {host}"))?;

    println!("WebSocket server on {host}");

    loop {
        select! {
            frame = frame_receiver.recv() => { if frame.is_err() { break } }
            connection = listener.accept() => {
                let (stream, addr) = match connection {
                    Ok(c) => c,
                    Err(e) => {
                        eprintln!("Failed to receive new connection: {e}");
                        continue
                    }
                };

                println!("New WS connection: {addr}");

                let mut frame_receiver = frame_receiver.resubscribe();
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
                            Ok(frame) => {
                                if let Err(e) = write.send(WebMessage::Binary(Bytes::from(frame.as_ref().clone()))).await {
                                    eprintln!("Failed to send frame on the web socket: {e}")
                                }
                            },
                            Err(_) => {
                                println!("Web: Stoping the connection from the web server.");
                                break
                            }
                        }
                     }
                 });
            }
        }
    }

    Ok(())
}
