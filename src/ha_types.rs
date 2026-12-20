use std::{fmt::Display, str::FromStr};

use hass_rs::{HassEntity, HassEvent};
use log::error;
use tokio::sync::mpsc;

pub struct TypedEvent<T> {
    pub old: State<T>,
    pub new: State<T>,
}
/// Receive from a channel and parse the HA payload into a type.
/// If the message can't be parsed, a warning is logged and `None` is returned.
pub async fn recv_typed<E: Display, T: FromStr<Err = E>>(
    receiver: &mut mpsc::Receiver<HassEvent>,
) -> Option<TypedEvent<T>> {
    let event = receiver.recv().await?;

    Some(TypedEvent {
        old: event.data.old_state.into(),
        new: event.data.new_state.into(),
    })
}

#[derive(Debug, PartialEq, Eq)]
pub enum State<T> {
    Unknown,
    Unavailable,
    Value(T),
}
impl<E: Display, T: FromStr<Err = E>> From<Option<HassEntity>> for State<T> {
    fn from(value: Option<HassEntity>) -> Self {
        match value {
            None => Self::Unknown,
            Some(entity) if entity.state.to_lowercase() == "unavailable" => Self::Unavailable,
            Some(entity) => match T::from_str(&entity.state) {
                Ok(v) => Self::Value(v),
                Err(e) => {
                    error!("Unexpected state format ({}): {}", e, entity.state);
                    Self::Unknown
                }
            },
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
pub enum InputBooleanState {
    On,
    Off,
}
impl FromStr for InputBooleanState {
    type Err = String;
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.to_lowercase().as_str() {
            "on" => Ok(InputBooleanState::On),
            "off" => Ok(InputBooleanState::Off),
            s => Err(format!("unknown value for InputBooleanState: {}", s)),
        }
    }
}
