use std::{
    collections::HashMap,
    fmt::{Debug, Display},
    marker::PhantomData,
    str::FromStr,
    sync::Arc,
    time::Duration,
};

use anyhow::bail;
use hass_rs::{self, HassClient, HassError, HassEvent, WSEvent};
use log::{debug, error, info, trace, warn};
use serde::Deserialize;
use serde_json::json;
use tokio::{
    sync::{Mutex, RwLock, SetOnce, mpsc},
    task::JoinHandle,
    time::{interval, timeout},
};
use tokio_util::{sync::CancellationToken, task::TaskTracker};

use crate::ha_types::{OnOff, State, TypedEvent};

const STATE_CHANGED_EVENT: &str = "state_changed";

/// User-facing construction of an entity state subscription.
pub struct EntitySubscription {
    pub id: &'static str,
    /// A channel to receive events on the relevant entity ID from.
    /// SetOnce to allow waiting for initialisation, Mutex to allow mutating access to the inner channel.
    pub receiver: SetOnce<Mutex<mpsc::Receiver<HassEvent>>>,
}
impl EntitySubscription {
    pub const fn new(entity_id: &'static str) -> Self {
        Self {
            id: entity_id,
            receiver: SetOnce::const_new(),
        }
    }
    /// Receive the next state change and parse the HA payload into a type.
    /// If the message can't be parsed, a warning is logged and `None` is returned.
    pub async fn recv<T: FromStr<Err = E>, E: Display>(&self) -> Option<TypedEvent<T>> {
        let event = self.receiver.wait().await.lock().await.recv().await?;

        Some(TypedEvent {
            old: event.data.old_state.into(),
            new: event.data.new_state.into(),
        })
    }
    /// Return the next new state from the channel, warning but ignoring invalid values.
    pub async fn recv_new_value<T: Debug + FromStr<Err = E>, E: Display>(&self) -> Option<T> {
        match self.recv().await?.new {
            State::Value(v) => Some(v),
            v => {
                warn!("Bad value for {}: {:?}", self.id, v);
                None
            }
        }
    }
}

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

    /// Subscribe to state-changed events for a given entity ID.
    pub async fn subscribe(&self, subscription: &EntitySubscription) {
        let (s, r) = mpsc::channel(256);
        let mut subscriptions = self.subscriptions.write().await;
        subscriptions
            .entry(subscription.id.into())
            .or_default()
            .push(s);
        if subscription.receiver.set(Mutex::new(r)).is_err() {
            error!("Receiver already set for {}", subscription.id);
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

    async fn get(&self, entity_id: &str) -> GetResponse {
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
struct GetResponse {
    entity_id: String,
    state: String,
}

/// Generic trait for all HA entities.
pub trait Entity {
    fn id(&self) -> &str;
}
/// Objects that require being provided with a HAClient after initialisation.
/// Intent is to initialise something like `InputBoolean::new("my-switch")` in
/// the const global handler to make an easy handle for methods to refer to, then to
/// init the actual client object using this interface later.
pub trait LazyClientInit: Entity {
    fn init_client(&self, ha_client: Arc<HAClient>) -> anyhow::Result<()>;
}

pub trait SwitchLike {
    const DOMAIN: &'static str;
}
pub struct SwitchLikeImpl<S: SwitchLike> {
    id: &'static str,
    client: SetOnce<Arc<HAClient>>,
    p: PhantomData<S>,
}
impl<S: SwitchLike> SwitchLikeImpl<S> {
    pub const fn new(id: &'static str) -> Self {
        Self {
            id,
            client: SetOnce::const_new(),
            p: PhantomData,
        }
    }
    async fn call(&self, action: &str) {
        self.client
            .wait()
            .await
            .call_service(S::DOMAIN, action, Some(json!({"entity_id": self.id})))
            .await
    }
    pub async fn turn_on(&self) {
        self.call("turn_on").await
    }
    pub async fn turn_off(&self) {
        self.call("turn_off").await
    }
    pub async fn toggle(&self) {
        self.call("toggle").await
    }
    pub async fn set(&self, v: OnOff) {
        self.call(if v == OnOff::On {
            "turn_on"
        } else {
            "turn_off"
        })
        .await
    }
    pub async fn get(&self) -> State<OnOff> {
        self.client.wait().await.get(self.id).await.state.into()
    }
}
impl<S: SwitchLike> Entity for SwitchLikeImpl<S> {
    fn id(&self) -> &str {
        self.id
    }
}
impl<S: SwitchLike> LazyClientInit for SwitchLikeImpl<S> {
    fn init_client(&self, ha_client: Arc<HAClient>) -> anyhow::Result<()> {
        if self.client.set(ha_client).is_err() {
            bail!("SetOnce already set");
        }
        Ok(())
    }
}

pub struct InputBooleanSwitch;
impl SwitchLike for InputBooleanSwitch {
    const DOMAIN: &'static str = "input_boolean";
}
pub type InputBoolean = SwitchLikeImpl<InputBooleanSwitch>;

pub struct SwitchSwitch;
impl SwitchLike for SwitchSwitch {
    const DOMAIN: &'static str = "switch";
}
pub type Switch = SwitchLikeImpl<SwitchSwitch>;

pub struct Button {
    id: &'static str,
    client: SetOnce<Arc<HAClient>>,
}
impl Button {
    pub const fn new(id: &'static str) -> Self {
        Self {
            id,
            client: SetOnce::const_new(),
        }
    }
    async fn call(&self, action: &str) {
        debug!("Pressing {}", self.id);
        self.client
            .wait()
            .await
            .call_service("button", action, Some(json!({"entity_id": self.id})))
            .await
    }
    pub async fn press(&self) {
        self.call("press").await
    }
}
impl Entity for Button {
    fn id(&self) -> &str {
        self.id
    }
}
impl LazyClientInit for Button {
    fn init_client(&self, ha_client: Arc<HAClient>) -> anyhow::Result<()> {
        if self.client.set(ha_client).is_err() {
            bail!("SetOnce already set");
        }
        Ok(())
    }
}
