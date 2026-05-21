use std::{collections::HashSet, sync::Arc};

use anyhow::{Context, Result, bail};
use tokio::{
    io::AsyncReadExt,
    net::{TcpListener, TcpStream},
    select,
    sync::Mutex,
    task::JoinSet,
};
use tracing::{debug, error, info, warn};

use crate::{
    backend::Backend,
    hub::{ChannelId, Hub, Notif},
};

pub type ConnectionId = u64;

const HEADER_LENGTH: usize = std::mem::size_of::<u32>();

async fn publish_new_connection_and_wait(
    hub: Arc<Mutex<Hub>>,
    backend: Backend,
    id: ConnectionId,
) -> Result<()> {
    let mut waiter = {
        let mut hub = hub.lock().await;
        let waiter = hub.get_creation_waiter(&ChannelId::FromStreamer(backend, id));

        hub.clone_send(Notif::NewConnection(id), &ChannelId::NewConnection(backend))
            .context("Failed to broadcast new streamer connection notification")?;

        waiter
    };

    waiter
        .recv()
        .await
        .context("Failed while waiting for streamer channel creation")
}

async fn parse_backend(stream: &mut TcpStream) -> Result<Backend> {
    let mut backend_byte = [0];
    if let Err(e) = stream.read_exact(&mut backend_byte).await {
        bail!("Failed to read the first backend byte : {e}");
    };

    Backend::try_from(backend_byte[0])
}

async fn streaming_job(
    id: ConnectionId,
    mut stream: TcpStream,
    hub: Arc<Mutex<Hub>>,
) -> Result<()> {
    info!("Starting streaming job for connection {id}");

    let backend = parse_backend(&mut stream).await?;

    publish_new_connection_and_wait(hub.clone(), backend, id).await?;

    info!("Streamer connection {id} is now active");

    let cid = ChannelId::FromStreamer(backend, id);

    loop {
        let mut packet_length_bytes = [0; HEADER_LENGTH];

        if stream.read_exact(&mut packet_length_bytes).await.is_err() {
            info!("Streamer connection {id} closed");
            break;
        }

        let packet_length = u32::from_be_bytes(packet_length_bytes) as usize;

        let mut packet_bytes = vec![0; packet_length];

        if let Err(error) = stream.read_exact(&mut packet_bytes).await {
            warn!("Failed to read complete packet for connection {id}: {error}");
            continue;
        };

        if let Err(error) = hub
            .lock()
            .await
            .clone_send(Notif::Packet(packet_bytes, id), &cid)
        {
            warn!("Failed to publish frame for streamer connection {id}: {error}");
        };

        debug!("Published frame for streamer connection {id}");
    }

    Ok(())
}

async fn wait_for_backend(hub: Arc<Mutex<Hub>>) -> Result<()> {
    let channels = Backend::all()
        .into_iter()
        .map(|b| ChannelId::BackendReady(b))
        .collect::<Vec<_>>();
    let mut backends = HashSet::from(Backend::all());

    let mut receiver = hub.lock().await.subscribe_multiple(&channels, 10);
    while !backends.is_empty() {
        let Notif::BackendReady(b) = receiver
            .recv()
            .await
            .context("Failed while waiting for backend readiness notification")?
        else {
            warn!("Received invalid message type on backend-handshake channel.");
            continue;
        };
        if !backends.remove(&b) {
            warn!("Removed the backend {b:?} twice.");
        }
    }

    Ok(())
}

pub async fn stream_server(hub: Arc<Mutex<Hub>>, stream_server_addr: String) -> Result<()> {
    info!("Starting stream server");

    let listener = TcpListener::bind(&stream_server_addr)
        .await
        .with_context(|| format!("Failed to bind stream server to '{stream_server_addr}'"))?;

    info!("Stream server listening on {stream_server_addr}");

    let mut jobs = JoinSet::new();
    let mut connections_count = 0;

    wait_for_backend(hub.clone()).await?;

    info!("Backend reported readiness, accepting streamer connections");

    loop {
        select! {
            connection = listener.accept() => {
                let Ok((stream, address)) = connection else {
                    error!("Failed to accept incoming TCP connection");
                    break;
                };

                info!("Accepted new streamer connection from {address}");

                let hub = hub.clone();

                jobs.spawn(async move {
                    if let Err(error) = streaming_job(connections_count, stream, hub).await {
                        error!("Streaming job for connection {connections_count} terminated with an error: {error}");
                    }
                });

                connections_count += 1;
            },

            Some(res) = jobs.join_next() => {
                if let Err(error) = res {
                    error!("A streaming task panicked: {error}");
                }

                info!(
                    "A streamer connection terminated, {} active connection(s) remaining",
                    jobs.len()
                );

                if jobs.is_empty() {
                    break;
                }
            }
        };
    }

    info!("Stream server shutting down");

    Ok(())
}
