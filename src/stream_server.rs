use std::sync::Arc;

use anyhow::{Context, Result};
use tokio::{
    io::AsyncReadExt,
    net::{TcpListener, TcpStream},
    select,
    sync::Mutex,
    task::JoinSet,
};

use crate::hub::{self, Hub};

const FRAME_HEADER_LENGTH: usize = std::mem::size_of::<u64>();

async fn streaming_job(mut stream: TcpStream, hub: Arc<Mutex<Hub>>) -> Result<()> {
    loop {
        let mut header = [0; FRAME_HEADER_LENGTH];

        if stream.read_exact(&mut header).await.is_err() {
            break;
        }
        let length = u64::from_be_bytes(header);

        let mut frame = vec![0; length as usize];
        if let Err(e) = stream.read_exact(&mut frame).await {
            eprintln!("Failed to read full frame: {e}");
            continue;
        };

        if let Err(e) = hub
            .lock()
            .await
            .clone_send(Arc::new(frame), &hub::FROM_STREAMER)
        {
            eprintln!("Failed to publish a frame from the streamer: {e}.")
        };
    }

    Ok(())
}

pub async fn stream_server(hub: Arc<Mutex<Hub>>, stream_server_addr: String) -> Result<()> {
    println!("Starting the server..");

    let listener = TcpListener::bind(&stream_server_addr)
        .await
        .context(format!("Failed to bind the server on {stream_server_addr}"))?;

    println!("Listening on {stream_server_addr}");
    let mut jobs = JoinSet::new();

    loop {
        select! {
            connection = listener.accept() => {
                let Ok((stream, address)) = connection else {
                    break;
                };

                println!("Server: New connection from {address}");

                let hub = hub.clone();
                jobs.spawn(async move {
                    if let Err(e) = streaming_job(stream, hub).await {
                        eprintln!("{e}")
                    }
                });
            },
            Some(res) = jobs.join_next() => {
                if let Err(e) = res {
                    eprintln!("A job panicked: {e}");
                }
                println!("Server got a connection shutdown, {} remaining connections.", jobs.len());
                if jobs.is_empty() {
                    break;
                }
            }
        };
    }

    println!("Server is exiting.");
    Ok(())
}
