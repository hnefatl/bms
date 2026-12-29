use std::{
    fmt::{Debug, Display},
    marker::PhantomData,
    str::FromStr,
    sync::Arc,
};

use anyhow::bail;
use async_trait::async_trait;
use hass_rs::{self, HassEvent};
use log::{debug, warn};
use serde_json::json;
use tokio::sync::{Mutex, SetOnce, mpsc};

use crate::homeassistant::{
    client::HAClient,
    types::{OnOff, State, TypedEvent},
};

pub trait HasID {
    /// The HA entity ID (e.g. `input_boolean.keith_awake`).
    fn id(&self) -> &str;
}

/// Generic trait for all HA entities.
/// This is a trait representing required functionality for concrete types like `InputBoolean` and `Switch`.
#[async_trait]
pub trait Entity: HasID {
    /// Initialise the entity with a reference to a HA client. This should only be called once.
    fn init_client(&self, ha_client: Arc<HAClient>) -> anyhow::Result<()>;
    async fn get_client(&self) -> &HAClient;

    /// Set the receiver to be used for receiving state-changed events. This should only be called once.
    fn set_receiver(&self, receiver: mpsc::Receiver<HassEvent>) -> anyhow::Result<()>;
    /// Receive a single state-changed event from the receiver.
    async fn recv_raw(&self) -> Option<HassEvent>;
}

// Split out from `Entity` because the `async_trait` crate doesn't allow for `&dyn Trait`
// where any methods on `Trait` are generic, which these are.
pub trait Subscribable: Entity {
    /// Receive the next state change and parse the HA payload into a type.
    /// If the message can't be parsed, a warning is logged and `None` is returned.
    async fn recv<T: FromStr<Err = Err>, Err: Display>(&self) -> Option<TypedEvent<T>> {
        let event = self.recv_raw().await?;

        Some(TypedEvent {
            old: event.data.old_state.into(),
            new: event.data.new_state.into(),
        })
    }
    /// Return the next new state from the channel, warning but ignoring invalid values.
    async fn recv_new_value<T: Debug + FromStr<Err = Err>, Err: Display>(&self) -> Option<T> {
        loop {
            match self.recv().await?.new {
                State::Value(v) => return Some(v),
                v => warn!("Bad value for {}: {:?}", self.id(), v),
            }
        }
    }
}
impl<S: Entity> Subscribable for S {}

/// Helper wrapper providing a standard impl for `Entity`.
/// Intended to be used as:
/// ```
/// struct DummyType;
/// // This type is an Entity "for free".
/// type Dummy = StandardEntity<DummyType>;
/// impl Dummy {
///   // Implement any type-specific features here.
/// }
/// ```
pub struct StandardEntity<T> {
    id: &'static str,
    p: PhantomData<T>,
    /// A channel to receive events on the relevant entity ID from.
    /// SetOnce to allow waiting for initialisation, Mutex to allow mutating access to the inner channel.
    receiver: SetOnce<Mutex<mpsc::Receiver<HassEvent>>>,
    client: SetOnce<Arc<HAClient>>,
}
impl<T> StandardEntity<T> {
    pub const fn new(id: &'static str) -> Self {
        Self {
            id,
            p: PhantomData,
            receiver: SetOnce::const_new(),
            client: SetOnce::const_new(),
        }
    }
}
impl<T> HasID for StandardEntity<T> {
    fn id(&self) -> &str {
        self.id
    }
}
#[async_trait]
impl<T: Sync + Send> Entity for StandardEntity<T> {
    fn init_client(&self, ha_client: Arc<HAClient>) -> anyhow::Result<()> {
        if self.client.set(ha_client).is_err() {
            bail!("SetOnce already set");
        }
        Ok(())
    }
    async fn get_client(&self) -> &HAClient {
        self.client.wait().await.as_ref()
    }
    fn set_receiver(&self, receiver: mpsc::Receiver<HassEvent>) -> anyhow::Result<()> {
        Ok(self.receiver.set(Mutex::new(receiver))?)
    }
    async fn recv_raw(&self) -> Option<HassEvent> {
        self.receiver.wait().await.lock().await.recv().await
    }
}

/// Entities which behave like switches.
pub trait SwitchLike: Entity {
    const DOMAIN: &'static str;

    async fn call(&self, action: &str) {
        self.get_client()
            .await
            .call_service(Self::DOMAIN, action, Some(json!({"entity_id": self.id()})))
            .await
    }
    async fn turn_on(&self) {
        self.call("turn_on").await
    }
    async fn turn_off(&self) {
        self.call("turn_off").await
    }
    async fn toggle(&self) {
        self.call("toggle").await
    }
    async fn set(&self, v: OnOff) {
        self.call(if v == OnOff::On {
            "turn_on"
        } else {
            "turn_off"
        })
        .await
    }
    async fn get(&self) -> State<OnOff> {
        self.get_client().await.get(self.id()).await.state.into()
    }
}

pub struct InputBooleanType;
pub type InputBoolean = StandardEntity<InputBooleanType>;
impl SwitchLike for InputBoolean {
    const DOMAIN: &'static str = "input_boolean";
}

pub struct SwitchType;
pub type Switch = StandardEntity<SwitchType>;
impl SwitchLike for Switch {
    const DOMAIN: &'static str = "switch";
}

pub struct ButtonType;
pub type Button = StandardEntity<ButtonType>;
impl Button {
    async fn call(&self, action: &str) {
        debug!("Pressing {}", self.id());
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
