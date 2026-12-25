use std::{fmt::Display, str::FromStr};

use hass_rs::HassEntity;
use log::error;

pub struct TypedEvent<T> {
    #[allow(dead_code)]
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
        Self::from(value.state)
    }
}
impl<E: Display, T: FromStr<Err = E>> From<String> for State<T> {
    fn from(value: String) -> Self {
        Self::from(value.as_str())
    }
}
impl<E: Display, T: FromStr<Err = E>> From<&str> for State<T> {
    fn from(value: &str) -> Self {
        match value {
            "unknown" => Self::Unknown,
            "unavailable" => Self::Unavailable,
            _ => match T::from_str(value) {
                Ok(v) => Self::Value(v),
                Err(e) => {
                    error!("Unexpected state format ({}): {}", e, value);
                    Self::Unknown
                }
            },
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
pub enum OnOff {
    On,
    Off,
}
impl FromStr for OnOff {
    type Err = String;
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.to_lowercase().as_str() {
            "on" => Ok(OnOff::On),
            "off" => Ok(OnOff::Off),
            s => Err(format!("unknown value for InputBooleanState: {}", s)),
        }
    }
}
