use anyhow::Result;
use rumqttc::MqttOptions;
use tokio::sync::{broadcast, mpsc};

use crate::{
    backend::Backend, register::register_to_resolver, stream_server::stream_server,
    web_server::web_server,
};
use clap::Parser;

mod backend;
mod register;
mod stream_server;
mod topics;
mod web_server;

#[derive(Parser)]
#[command(version)]
struct Args {
    #[arg(short, long, default_value_t = Backend::NoBackend)]
    backend: Backend,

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
    println!("Starting");

    let Args {
        stream_server_ip,
        stream_server_port,
        web_server_ip,
        web_server_port,
        broker_host,
        broker_port,
        name,
        backend,
    } = Parser::parse();
    let mqttoptions = MqttOptions::new(name.clone(), broker_host, broker_port);
    let stream_server_addr = format!("{stream_server_ip}:{stream_server_port}");
    let web_server_addr = format!("{web_server_ip}:{web_server_port}");

    register_to_resolver(mqttoptions, name, stream_server_ip, stream_server_port).await?;

    let (web_sender, web_receiver) = broadcast::channel(100);
    tokio::spawn(async move {
        if let Err(e) = web_server(web_receiver, web_server_addr).await {
            eprintln!("{e}")
        }
    });

    let (backend_sender, backend_receiver) = mpsc::channel(100);
    tokio::spawn(async move {
        if let Err(e) = backend.start(web_sender, backend_receiver).await {
            eprintln!("{e} ")
        }
    });

    stream_server(backend_sender, stream_server_addr).await?;
    Ok(())
}
