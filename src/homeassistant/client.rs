use std::{collections::HashMap, fmt::Display, sync::Arc, time::Duration};

use hass_rs::{self, HassClient, HassError, HassEvent, WSEvent};
use log::{debug, error, info, trace, warn};
use serde::Deserialize;
use tokio::{
    sync::{Mutex, RwLock, mpsc},
    task::JoinHandle,
    time::{interval, timeout},
};
use tokio_util::{sync::CancellationToken, task::TaskTracker};

use crate::homeassistant::entities::Entity;

const STATE_CHANGED_EVENT: &str = "state_changed";

type Subscriptions = Arc<RwLock<HashMap<String, Vec<mpsc::Sender<HassEvent>>>>>;

/// A reconnecting client that presents an "always-connected-or-blocking" interface.
pub struct HAClient {
    state: Arc<ClientState>,
    subscriptions: Subscriptions,
    keepalive_handle: JoinHandle<!>,
    event_reader_handle: JoinHandle<()>,
}
impl HAClient {
    pub fn new(sockaddr: String, token: String) -> Self {
        let (state_sender, state_receiver) = mpsc::channel(256);
        let state = Arc::new(ClientState {
            sockaddr,
            token,
            client: Mutex::new(None),
            event_sender: state_sender,
            tasks: TaskTracker::new(),
            cancel: CancellationToken::new(),
        });
        let subscriptions = Arc::new(RwLock::new(HashMap::new()));
        Self {
            state: state.clone(),
            subscriptions: subscriptions.clone(),
            keepalive_handle: tokio::spawn(ClientState::keepalive(state)),
            event_reader_handle: tokio::spawn(Self::handle_subscriptions(
                subscriptions,
                state_receiver,
            )),
        }
    }

    /// Subscribe to state-changed events for a given entity.
    pub async fn subscribe<E: Entity + ?Sized>(&self, entity: &E) {
        let (s, r) = mpsc::channel(256);
        let mut subscriptions = self.subscriptions.write().await;
        subscriptions.entry(entity.id().into()).or_default().push(s);
        if entity.set_receiver(r).is_err() {
            error!("Receiver already set for {}", entity.id());
        }
    }
    async fn handle_subscriptions(
        subscriptions: Subscriptions,
        mut receiver: mpsc::Receiver<WSEvent>,
    ) {
        while let Some(e) = receiver.recv().await {
            trace!("Received WSEvent: {:?}", e);
            let subscriptions = subscriptions.read().await;
            if let Some(entity_id) = &e.event.data.entity_id
                && let Some(senders) = subscriptions.get(entity_id)
            {
                for sender in senders {
                    let _ = sender.send(e.event.clone()).await;
                }
            };
        }
        error!("Subscription handler exited rather than being aborted");
    }

    pub async fn call_service<S: Into<String>>(
        &self,
        domain: S,
        service: S,
        service_data: Option<serde_json::Value>,
    ) {
        let domain = domain.into();
        let service = service.into();
        self.with_client(async move |client| {
            client
                .call_service(domain.clone(), service.clone(), service_data.clone())
                .await
        })
        .await
    }

    /// Perform a function on the client, retrying indefinitely until it succeeds.
    async fn with_client<T, E: Display, F: AsyncFn(&mut HassClient) -> Result<T, E>>(
        &self,
        f: F,
    ) -> T {
        loop {
            let mut guard = self.state.client.lock().await;
            if let Some(client) = guard.as_mut() {
                match f(client).await {
                    Ok(x) => return x,
                    Err(e) => error!("{}", e),
                }
            };
            // TODO: something smarter here, maybe a tokio::sync::Watch instead of a mutex?
            warn!("Sleeping for 10s to retry HA error...");
            tokio::time::sleep(Duration::from_secs(10)).await;
        }
    }

    pub async fn get(&self, entity_id: &str) -> GetResponse {
        async fn g(url: &str, token: &str) -> reqwest::Result<GetResponse> {
            let client = reqwest::Client::new();
            client
                .get(url)
                .bearer_auth(token)
                .send()
                .await?
                .error_for_status()?
                .json()
                .await
        }

        let url = format!("http://{}/api/states/{}", self.state.sockaddr, entity_id);
        loop {
            match g(&url, &self.state.token).await {
                Ok(v) => return v,
                Err(e) => warn!("Error on HA get: {e}"),
            };
            tokio::time::sleep(Duration::from_secs(5)).await;
        }
    }

    pub async fn send_phone_notification(&self, title: Option<String>, message: Option<String>) {
        let mut payload = HashMap::<&str, String>::new();
        if let Some(title) = title {
            payload.insert("title", title);
        }
        if let Some(message) = message {
            payload.insert("message", message);
        }
        let Ok(payload) = serde_json::to_value(&payload) else {
            error!("Failed to parse notification payload: {payload:?}");
            return;
        };
        self.call_service("notify", "mobile_app_keith_phone", Some(payload))
            .await;
    }

    pub async fn close(self) {
        self.event_reader_handle.abort();
        self.keepalive_handle.abort();
        self.state.close().await;

        let _ = self.keepalive_handle.await;
        let _ = self.event_reader_handle.await;
    }
}

struct ClientState {
    sockaddr: String,
    token: String,
    tasks: TaskTracker,
    client: Mutex<Option<HassClient>>,
    event_sender: mpsc::Sender<WSEvent>,
    cancel: CancellationToken,
}
impl ClientState {
    /// Must be left running to allow the client to handle reconnects.
    async fn keepalive(state: Arc<ClientState>) -> ! {
        let mut ticker = interval(Duration::from_secs(10));
        loop {
            state.ensure_connected().await;
            ticker.tick().await;
        }
    }

    /// Connect if we're disconnected, and wire up the event listener.
    async fn ensure_connected(&self) {
        let mut guard = self.client.lock().await;
        if let Some(c) = guard.as_mut()
            && try_ping(c).await
        {
            // We have a client and pinging works, we're connected.
            return;
        };

        info!("Connecting to HA on {}...", self.sockaddr);
        match self.try_connect().await {
            Ok((client, receiver)) => {
                info!("Connected to HA");
                // Start a listener for this client.
                self.tasks.spawn(Self::forward_events(
                    receiver,
                    self.event_sender.clone(),
                    self.cancel.clone(),
                ));
                *guard = Some(client);
            }
            Err(e) => {
                *guard = None;
                error!("Disconnected from  to HA: {}", e);
            }
        }
    }

    async fn try_connect(&self) -> Result<(HassClient, mpsc::Receiver<WSEvent>), HassError> {
        let url = format!("ws://{}/api/websocket", self.sockaddr);
        let client = HassClient::new(&url).await?;
        client.auth_with_longlivedtoken(&self.token).await?;
        let receiver = client.subscribe_event(STATE_CHANGED_EVENT).await?;
        Ok((client, receiver))
    }

    /// Consume events from a client and forward them to a channel.
    /// This is designed to be fired up for a client then aborted when the client disconnects:
    /// the channel stays alive for when the next client is connected.
    async fn forward_events(
        mut receiver: mpsc::Receiver<WSEvent>,
        sender: mpsc::Sender<WSEvent>,
        cancel: CancellationToken,
    ) {
        debug!("Forwarding events started");
        cancel
            .run_until_cancelled(async move {
                // Keep forwarding until either channel closes: if the receiver closes,
                // the client disconnected so a new listener will be spawned. If the
                // sender closed, the `HAClient` is getting dropped.
                while let Some(e) = receiver.recv().await
                    && let Ok(()) = sender.send(e).await
                {}
            })
            .await;
        debug!("Forwarding events finished");
    }

    async fn close(&self) {
        self.tasks.close();
        self.cancel.cancel();
        self.tasks.wait().await;
    }
}

async fn try_ping(c: &mut HassClient) -> bool {
    matches!(timeout(Duration::from_secs(30), c.ping()).await, Ok(Ok(())))
}

#[derive(Deserialize)]
pub(crate) struct GetResponse {
    entity_id: String,
    pub(crate) state: String,
}
