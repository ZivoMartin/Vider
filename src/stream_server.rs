use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};
use tokio::{
    io::AsyncReadExt,
    net::{TcpListener, TcpStream},
    select,
    sync::mpsc,
    task::JoinSet,
};

#[derive(Deserialize, Serialize)]
struct FrameHeader {
    length: u64,
}

impl FrameHeader {
    fn serialized_length() -> Result<usize> {
        Ok(serde_json::to_string(&FrameHeader { length: 0 })
            .context("Failed to measure header length, failed to serialize.")?
            .as_bytes()
            .len())
    }
}

async fn streaming_job(mut stream: TcpStream, frame_sender: mpsc::Sender<Vec<u8>>) -> Result<()> {
    let serialized_length = FrameHeader::serialized_length()?;

    loop {
        let mut header_payload = vec![0; serialized_length];

        if stream.read_exact(&mut header_payload).await.is_err() {
            break;
        }

        let header_s = String::from_utf8(header_payload)
            .context("Frame header payload contains non-UT8 characters")?;
        let header = serde_json::from_str::<FrameHeader>(&header_s)
            .with_context(|| format!("Failed to deserialize frame header from {header_s}"))?;

        let mut frame = vec![0; header.length as usize];
        if let Err(e) = stream.read_exact(&mut frame).await {
            eprintln!("Failed to read full frame: {e}");
            continue;
        };

        if let Err(e) = frame_sender.send(frame).await {
            eprintln!("Failed to send a frame to the frame_receiver: {e}.")
        };
    }

    Ok(())
}

pub async fn stream_server(
    frame_sender: mpsc::Sender<Vec<u8>>,
    stream_server_addr: String,
) -> Result<()> {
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

                let frame_sender = frame_sender.clone();
                jobs.spawn(async move {
                    if let Err(e) = streaming_job(stream, frame_sender).await {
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
