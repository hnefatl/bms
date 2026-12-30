use log::{error, info, warn};
use rumqttc::{AsyncClient, ConnectionError, Event, EventLoop, MqttOptions, Packet, QoS};
use std::{sync::Arc, time::Duration};
use tokio::task::JoinSet;

mod args;
mod ha_types;
mod handler;
mod homeassistant;
mod mqtt_types;
mod ticker;
use crate::args::ARGS;
use crate::handler::{Handler, HandlerArgs};

mod handlers {
    pub mod boiler;
    pub mod medication;
}

const HANDLERS: [&'static dyn Handler; 2] = [
    &crate::handlers::medication::MEDICATION_REMINDER,
    &crate::handlers::boiler::BOILER_BOOSTER,
];

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    env_logger::init();
    std::sync::LazyLock::force(&args::ARGS);

    let mut mqttoptions = MqttOptions::new("bms", &ARGS.mqtt_host, ARGS.mqtt_port);
    mqttoptions.set_keep_alive(Duration::from_secs(5));
    mqttoptions.set_credentials(&ARGS.mqtt_username, &ARGS.mqtt_password);
    mqttoptions.set_max_packet_size(1_000_000, 1_000_000);

    info!(
        "Connecting to MQTT on {}:{}",
        ARGS.mqtt_host, ARGS.mqtt_port
    );
    let (mqtt_client, mut eventloop) = AsyncClient::new(mqttoptions, 256);

    if let Some(regex) = &ARGS.sniff_topics {
        mqtt_client.subscribe(".*", QoS::AtLeastOnce).await?;
        sniffer(regex, eventloop).await;
        return Ok(());
    }

    let ha_client = homeassistant::HAClient::new(ARGS.ha_sockaddr.clone(), ARGS.ha_token.clone());

    let mut joinset = JoinSet::new();
    for handler in HANDLERS {
        // TODO: better failure mode here? fallible initial setup step?
        for entity in handler.mqtt_entities() {
            info!("Subscribing to MQTT topic: {}", entity.topic());
            mqtt_client
                .subscribe(entity.topic(), QoS::AtLeastOnce)
                .await
                .unwrap();
        }
        for subscription in handler.ha_subscriptions() {
            info!("Subscribing to ha entity: {}", subscription.id);
            ha_client.subscribe(subscription).await;
        }
    }

    let ha_client_arc = Arc::new(ha_client);
    for handler in HANDLERS {
        for entity in handler.ha_entities() {
            info!("Initialising ha entity: {}", entity.id());
            if let Err(e) = entity.init_client(ha_client_arc.clone()) {
                error!("Failed to initialise: {e}")
            }
        }
    }

    let (sender, receiver) = async_channel::bounded(256);
    let handler_args = HandlerArgs::new(mqtt_client.clone(), receiver, ha_client_arc.clone());

    for handler in HANDLERS {
        handler.start(&mut joinset, handler_args.clone());
    }
    // Clean up unused references to ha_client_arc for shutdown later.
    drop(handler_args);

    loop {
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {
                sender.close();
                break;
            }
            x = eventloop.poll() => match x {
                Ok(event) => {
                    sender.send(event).await.expect("ungraceful sender closure");
                }
                Err(ConnectionError::MqttState(e)) => {
                    // This is usually a transient error.
                    error!("MQTT state error: {}", e);
                }
                Err(e) => {
                    // This is usually a permanent error.
                    error!("MQTT error: {}", e);
                    tokio::time::sleep(Duration::from_secs(5)).await;
                }
            }
        }
    }
    let _ = mqtt_client.disconnect().await;
    joinset.abort_all();
    info!("Waiting for handlers to terminate...");
    while let Some(Err(_)) = joinset.join_next().await {}
    info!("Waiting for HA client to terminate...");
    let arc_count = Arc::strong_count(&ha_client_arc);
    if let Ok(client) = Arc::try_unwrap(ha_client_arc) {
        client.close().await;
    } else {
        warn!("Dangling references to HA client (approx {arc_count}), not cleaning up properly.",);
    }
    Ok(())
}

async fn sniffer(regex: &regex::Regex, mut eventloop: EventLoop) {
    loop {
        match eventloop.poll().await {
            Ok(Event::Incoming(Packet::Publish(p))) => {
                if !regex.is_match(&p.topic) {
                    continue;
                }

                println!("topic '{}'", p.topic);
                match serde_json::from_slice::<serde_json::Value>(&p.payload) {
                    Ok(s) => println!("  payload: {}", s),
                    Err(e) => println!("  decoding error in '{:?}': {}", p.payload, e),
                }
                println!();
            }
            Ok(Event::Outgoing(_)) => {}
            Ok(e) => println!("{:?}", e),
            Err(e) => {
                println!("error: {}", e);
            }
        }
    }
}
