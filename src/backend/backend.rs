use std::{str::FromStr, sync::Arc};

use anyhow::{Context, Result, bail};
use tokio::sync::Mutex;
use tracing::{debug, info, warn};

use crate::{
    backend::{mjpeg::mjpeg_backend, rgb::rgb_backend, unifier::frame_unifier},
    hub::{ChannelId, Hub, Notif},
};

#[derive(Clone, Copy, Hash, PartialEq, Eq, Debug)]
pub enum Backend {
    Rgb,
    Unifier,
    MJpeg,
}

impl TryFrom<u8> for Backend {
    type Error = anyhow::Error;

    fn try_from(value: u8) -> Result<Self, Self::Error> {
        Ok(match value {
            0 => Backend::MJpeg,
            1 => Backend::Rgb,
            2 => Backend::Unifier,
            _ => bail!("Backend can be casted from value from 0 to 1, received {value}"),
        })
    }
}

impl ToString for Backend {
    fn to_string(&self) -> String {
        String::from(match self {
            Backend::Rgb => "rgb",
            Backend::Unifier => "unifier",
            Backend::MJpeg => "mjpeg",
        })
    }
}

impl FromStr for Backend {
    type Err = anyhow::Error;
    fn from_str(s: &str) -> std::result::Result<Self, Self::Err> {
        Ok(match &s as &str {
            "rgb" => Backend::Rgb,
            "unifier" => Backend::Unifier,
            "mjpeg" => Backend::MJpeg,
            _ => bail!("Unrecognized backend: {s}"),
        })
    }
}

impl Backend {
    pub fn all() -> [Self; 3] {
        [Self::Rgb, Self::Unifier, Self::MJpeg]
    }

    pub async fn notif_ready(self, hub: Arc<Mutex<Hub>>) -> Result<()> {
        debug!("Waiting for streaming server..");
        let mut waiter = hub
            .lock()
            .await
            .get_creation_waiter(&ChannelId::BackendReady(self));
        waiter
            .recv()
            .await
            .context("Failed to wait for the streamer to start.")?;

        debug!("Notifying backend {self:?} is ready");
        hub.lock()
            .await
            .clone_send(Notif::BackendReady(self), &ChannelId::BackendReady(self))
            .context("Failed to broadcast backend ready notif")?;

        Ok(())
    }

    pub async fn start(self, hub: Arc<Mutex<Hub>>) -> Result<()> {
        match self {
            Self::Rgb => rgb_backend(hub).await?,
            Self::MJpeg => mjpeg_backend(hub).await?,
            Self::Unifier => {
                let result = frame_unifier(hub).await?;
                // In general if result == 0 it means nobody used this backend
                if result > 0 {
                    info!("Unifier backend ended, rendered a total of {result} frames.");
                }
            }
        };
        Ok(())
    }

    pub fn start_all(hub: &Arc<Mutex<Hub>>) {
        for backend in Backend::all() {
            let hub = hub.clone();
            tokio::spawn(async move {
                if let Err(e) = backend.start(hub).await {
                    warn!("One of the backend crashed: {e}");
                }
            });
        }
    }
}
