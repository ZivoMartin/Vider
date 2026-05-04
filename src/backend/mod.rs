use std::{str::FromStr, sync::Arc};

use anyhow::{Result, bail};
use tokio::sync::{
    broadcast,
    mpsc::{self},
};

use crate::backend::unifier::frame_unifier;

mod no_backend;
mod unifier;

use no_backend::no_backend;

#[derive(Clone)]
pub enum Backend {
    Unifier,
    NoBackend,
}

impl ToString for Backend {
    fn to_string(&self) -> String {
        String::from(match self {
            Backend::Unifier => "unifier",
            Backend::NoBackend => "no",
        })
    }
}

impl FromStr for Backend {
    type Err = anyhow::Error;
    fn from_str(s: &str) -> std::result::Result<Self, Self::Err> {
        Ok(match &s as &str {
            "unifier" => Backend::Unifier,
            "no" => Backend::NoBackend,
            _ => bail!("Unrecognized backend: {s}"),
        })
    }
}

impl Backend {
    pub async fn start(
        self,
        frame_forwarder: broadcast::Sender<Arc<Vec<u8>>>,
        frame_receiver: mpsc::Receiver<Vec<u8>>,
    ) -> Result<()> {
        match self {
            Self::Unifier => {
                frame_unifier(frame_receiver, frame_forwarder).await?;
            }
            Self::NoBackend => no_backend(frame_receiver, frame_forwarder).await?,
        };
        Ok(())
    }
}
