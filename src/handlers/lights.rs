use tokio::task::JoinSet;

use crate::{handler::HandlerArgs, mqtt_types::Entity};

pub const HANDLER: Handler = Handler {};

pub struct Handler {}
impl crate::handler::Handler for Handler {
    fn mqtt_entities(&self) -> Vec<&dyn Entity> {
        vec![]
    }
    fn ha_entities(&self) -> Vec<&dyn crate::homeassistant::LazyClientInit> {
        vec![]
    }
    fn ha_subscriptions(&self) -> Vec<&crate::homeassistant::EntitySubscription> {
        vec![]
    }
    fn start(&'static self, tasks: &mut JoinSet<!>, args: HandlerArgs) {}
}
