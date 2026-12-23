use log::{debug, info, warn};
use serde_json::json;
use tokio::{sync::Mutex, task::JoinSet};

use crate::{
    ha_types::{InputBooleanState, recv_typed},
    handler::{HandlerArgs, loopable},
    homeassistant::EntitySubscription,
    mqtt_types::{AqaraTemperatureSensor, Entity, IKEAShortcutButton, IKEAShortcutButtonAction},
};

const RESET_TIME: jiff::civil::Time = jiff::civil::Time::constant(2, 0, 0, 0);

pub static MEDICATION_REMINDER: MedicationReminder = MedicationReminder {
    state: Mutex::const_new(State {
        medication_taken: false,
    }),
    button: IKEAShortcutButton::new("zigbee2mqtt/medication_switch"),
    bathroom_sensor: AqaraTemperatureSensor::new("zigbee2mqtt/bathroom"),
    shower_active: EntitySubscription::new("input_boolean.shower_active"),
};

pub struct MedicationReminder {
    state: Mutex<State>,
    button: IKEAShortcutButton,
    bathroom_sensor: AqaraTemperatureSensor,
    shower_active: EntitySubscription,
}
#[derive(Debug)]
pub struct State {
    medication_taken: bool,
}

impl crate::handler::Handler for MedicationReminder {
    fn mqtt_entities(&self) -> Vec<&dyn Entity> {
        vec![&self.button, &self.bathroom_sensor]
    }
    fn ha_entities(&self) -> Vec<&EntitySubscription> {
        vec![&self.shower_active]
    }

    fn start(&'static self, tasks: &mut JoinSet<!>, args: HandlerArgs) {
        tasks.spawn(self.handle_daily_reset());
        tasks.spawn(loopable(args.clone(), |a| self.handle_button_press(a)));
        tasks.spawn(self.handle_shower_state(args));
    }
}
impl MedicationReminder {
    async fn handle_daily_reset(&self) -> ! {
        let ticker = crate::ticker::DailyTicker::new(RESET_TIME);
        loop {
            ticker.next().await;
            info!("Medication state reset");
            self.state.lock().await.medication_taken = false;
        }
    }

    async fn handle_button_press(&self, args: HandlerArgs) -> anyhow::Result<()> {
        let p = args.recv().await;
        match self.button.get_payload(&p).map(|p| p.action) {
            Some(IKEAShortcutButtonAction::On) => {
                info!("Medication taken");
                self.state.lock().await.medication_taken = true;
            }
            Some(IKEAShortcutButtonAction::BrightnessMoveUp) => {
                info!("Medication reminder unimplemented");
            }
            _ => {}
        };
        match self.bathroom_sensor.get_payload(&p) {
            Some(s) => info!("Bathroom sensor: {:?}", s),
            _ => {}
        }
        Ok(())
    }

    async fn handle_shower_state(&self, args: HandlerArgs) -> ! {
        let mut shower_active = self.shower_active.receiver.wait().await.lock().await;
        while let Some(e) = recv_typed::<_, InputBooleanState>(&mut shower_active).await {
            debug!("shower state new: {:?}", &e.new);
            let crate::ha_types::State::Value(v) = e.new else {
                warn!("Bad value for shower state: {:?}", &e.new);
                continue;
            };
            let operation = if v == InputBooleanState::On {
                "turn_on"
            } else {
                "turn_off"
            };
            let payload = json!({"entity_id": "input_boolean.medication_take"});
            // TODO: struct representing a switch w/ an Arc to a client.
            args.ha_client
                .call_service("input_boolean".into(), operation.into(), Some(payload))
                .await;
        }
        std::future::pending().await
    }
}
