use std::sync::Arc;

use anyhow::{Context, Result};
use clap::Parser;
use rumqttc::MqttOptions;
use tokio::sync::Mutex;
use tracing::{error, info};

use crate::{
    backend::Backend,
    hub::Hub,
    register::register_to_resolver,
    servers::{stream_server, web_server},
};

mod backend;
mod hub;
mod register;
mod servers;
mod topics;

#[derive(Parser)]
#[command(version)]
struct Args {
    #[arg(long, default_value_t = String::from("vider"))]
    stream_server_ip: String,
    #[arg(long, default_value_t = 1808)]
    stream_server_port: u16,

    #[arg(long, default_value_t = String::from("vider"))]
    web_server_ip: String,
    #[arg(long, default_value_t = 3333)]
    web_server_port: u16,

    #[arg(long, default_value_t = String::from("mosquitto"))]
    broker_host: String,
    #[arg(long, default_value_t = 1883)]
    broker_port: u16,

    #[arg(long, default_value_t = String::from("vider"))]
    name: String,
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt::init();

    info!("Starting Vider");

    let Args {
        stream_server_ip,
        stream_server_port,
        web_server_ip,
        web_server_port,
        broker_host,
        broker_port,
        name,
    } = Parser::parse();

    let mqttoptions = MqttOptions::new(name.clone(), broker_host, broker_port);
    let stream_server_addr = format!("{stream_server_ip}:{stream_server_port}");
    let web_server_addr = format!("{web_server_ip}:{web_server_port}");

    register_to_resolver(mqttoptions, name, stream_server_ip, stream_server_port)
        .await
        .context("Failed to register Vider instance to resolver")?;

    let hub = Arc::new(Mutex::new(Hub::new()));

    let cloned_hub = hub.clone();
    tokio::spawn(async move {
        if let Err(error) = web_server(cloned_hub, web_server_addr).await {
            error!("Web server terminated with an error: {error}");
        }
    });

    Backend::start_all(&hub);

    stream_server(hub, stream_server_addr)
        .await
        .context("Stream server terminated unexpectedly")?;

    Ok(())
}
