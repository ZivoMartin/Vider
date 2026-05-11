use std::sync::Arc;

use anyhow::{Context, Result};
use tokio::sync::Mutex;

use crate::hub::{self, Hub};

pub async fn no_backend(hub: Arc<Mutex<Hub>>) -> Result<()> {
    let mut frame_receiver = hub.lock().await.subscribe(&hub::FROM_STREAMER, 100);
    while let Some(frame) = frame_receiver.recv().await {
        hub.lock()
            .await
            .clone_send(frame, &hub::FROM_BACKEND)
            .context("Failed to forward frame to the web server.")?;
    }

    Ok(())
}
