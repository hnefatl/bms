use async_channel::{Receiver, RecvError};
use log::{error, warn};
use rumqttc::{AsyncClient, Event, Packet, Publish};
use std::{sync::Arc, time::Duration};
use tokio::task::JoinSet;

use crate::{
    homeassistant::{EntitySubscription, HAClient, LazyClientInit},
    mqtt_types::Entity,
};

#[derive(Clone)]
pub struct HandlerArgs {
    pub mqtt_client: AsyncClient,
    mqtt_events: Receiver<Event>,
    pub ha_client: Arc<HAClient>,
}
impl HandlerArgs {
    pub fn new(
        mqtt_client: AsyncClient,
        mqtt_events: Receiver<Event>,
        ha_client: Arc<HAClient>,
    ) -> Self {
        HandlerArgs {
            mqtt_client,
            mqtt_events,
            ha_client,
        }
    }

    /// Receive a publish from the queue, handling queue shutdown.
    pub async fn recv(&self) -> Publish {
        loop {
            match self.mqtt_events.recv().await {
                Ok(Event::Incoming(Packet::Publish(p))) => {
                    return p;
                }
                Ok(_) => {}
                // If the channel is closed, we're terminating.
                // Wait ~indefinitely for this future to get aborted.
                Err(RecvError) => std::future::pending().await,
            }
        }
    }
}

pub trait Handler {
    fn mqtt_entities(&self) -> Vec<&dyn Entity> {
        vec![]
    }
    fn ha_entities(&self) -> Vec<&dyn LazyClientInit> {
        vec![]
    }
    fn ha_subscriptions(&self) -> Vec<&EntitySubscription> {
        vec![]
    }

    fn start(&'static self, tasks: &mut JoinSet<!>, args: HandlerArgs);
}

/// Run the given function until cancelled, printing errors and restarting.
pub async fn loopable<T: Clone, F: AsyncFn(T) -> anyhow::Result<()>>(t: T, f: F) -> ! {
    loop {
        if let Err(e) = f(t.clone()).await {
            error!("{}", e)
        }
    }
}

#[derive(Debug, thiserror::Error)]
#[error("RetryError: {errs:#?}")]
pub struct RetryError {
    errs: Vec<anyhow::Error>,
}
pub async fn retry<T, F: AsyncFn() -> anyhow::Result<T>>(
    times: usize,
    delay: Duration,
    f: F,
) -> Result<T, RetryError> {
    let mut errs = vec![];
    for i in 1..=times {
        match f().await {
            Ok(v) => return Ok(v),
            Err(e) => {
                warn!("Failed in retry loop with error: {e}");
                errs.push(e);
                if i != times {
                    tokio::time::sleep(delay).await;
                }
            }
        }
    }
    Err(RetryError { errs })
}
