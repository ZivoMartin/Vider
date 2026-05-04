use tokio::time::{Duration, sleep};

use anyhow::{Context, Result};
use rumqttc::{AsyncClient, MqttOptions, QoS};
use serde::Serialize;
use serde_json::{Value, json};

use crate::topics;

#[derive(Serialize)]
pub struct Informations {
    pub service: String,
    pub host: String,
    pub port: u16,
    pub ttl_ms: Option<u64>,
    pub metadatas: Value,
}

#[derive(Serialize)]
pub struct Heartbeat {
    pub service: String,
}

const TTL_MS: u64 = 3000;
const HEARTBEAT_REFRESH: u64 = (TTL_MS as f32 * 0.7) as u64;

async fn heartbeat_loop(name: String, client: AsyncClient, heartbeat_refresh: u64) -> Result<()> {
    let heartbeat = Heartbeat { service: name };
    let payload =
        serde_json::to_string(&heartbeat).context("Failed to serialize heartbeat message.")?;

    loop {
        sleep(Duration::from_millis(heartbeat_refresh)).await;
        println!("Sending heartbeat..");
        client
            .publish(
                topics::HEARTBEAT,
                QoS::AtLeastOnce,
                false,
                payload.as_bytes(),
            )
            .await
            .context("Failed to publish heartbeat.")?
    }
}

pub async fn register_to_resolver(
    mqttoptions: MqttOptions,
    name: String,
    host: String,
    port: u16,
) -> Result<()> {
    let topic = topics::REGISTER;
    println!("Registering to the resolver on {topic}.");

    let (client, mut eventloop) = AsyncClient::new(mqttoptions, 5);

    tokio::spawn(async move {
        loop {
            if let Err(e) = eventloop.poll().await {
                eprintln!("MQTT error: {:?}", e);
                break;
            }
        }
    });

    let infos = Informations {
        service: name.clone(),
        host,
        port,
        metadatas: json!(""),
        ttl_ms: Some(TTL_MS),
    };

    let s = serde_json::to_string(&infos).context("Failed to serialize informations.")?;

    client
        .publish(topic, QoS::AtLeastOnce, true, s.as_bytes())
        .await
        .context("Failed to publish informations to the resolver.")?;

    tokio::spawn(async move {
        if let Err(e) = heartbeat_loop(name, client, HEARTBEAT_REFRESH).await {
            eprintln!("{e}")
        }
    });

    println!("Registered successfully.");
    Ok(())
}
