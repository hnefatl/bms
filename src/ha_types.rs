use std::{fmt::Display, str::FromStr};

use hass_rs::HassEntity;
use log::error;

pub struct TypedEvent<T> {
    pub old: State<T>,
    pub new: State<T>,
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
            Some(entity) => entity.into(),
        }
    }
}
impl<E: Display, T: FromStr<Err = E>> From<HassEntity> for State<T> {
    fn from(value: HassEntity) -> Self {
        if value.state.to_lowercase() == "unavailable" {
            Self::Unavailable
        } else {
            match T::from_str(&value.state) {
                Ok(v) => Self::Value(v),
                Err(e) => {
                    error!("Unexpected state format ({}): {}", e, value.state);
                    Self::Unknown
                }
            }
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
