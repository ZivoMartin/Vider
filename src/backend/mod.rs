use std::{str::FromStr, sync::Arc};

use anyhow::{Result, bail};
use tokio::sync::Mutex;

use crate::{backend::unifier::frame_unifier, hub::Hub};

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
    pub async fn start(self, hub: Arc<Mutex<Hub>>) -> Result<()> {
        match self {
            Self::Unifier => {
                frame_unifier(hub).await?;
            }
            Self::NoBackend => no_backend(hub).await?,
        };
        Ok(())
    }
}
