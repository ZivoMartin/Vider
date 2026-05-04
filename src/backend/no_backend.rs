use std::sync::Arc;

use anyhow::{Context, Result};
use tokio::sync::{broadcast, mpsc};

pub async fn no_backend(
    mut frame_receiver: mpsc::Receiver<Vec<u8>>,
    frame_forwarder: broadcast::Sender<Arc<Vec<u8>>>,
) -> Result<()> {
    while let Some(frame) = frame_receiver.recv().await {
        frame_forwarder
            .send(Arc::new(frame))
            .context("Failed to forward frame to the web server.")?;
    }

    Ok(())
}
