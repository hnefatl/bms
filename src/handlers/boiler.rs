//! Boost the boiler depending on how many people are in the apartment.
//!
//! The boiler's programmed to run overnight (when electricity is cheap) for a
//! baseline duration, to cover washing up and a shower.
//!
//! But if guests are staying over, it's not enough hot water. So if there's >1 person
//! present (identified by phone MAC recognition) run the boiler more times.
//!
//! TODO: detect off-peak window and alert if boosting outside.

use std::collections::HashSet;
use std::sync::Arc;
use std::{collections::HashMap, sync::LazyLock, time::Duration};

use anyhow::{Context, bail};
use log::{debug, error, info};
use macaddr::MacAddr6;
use serde::{Deserialize, de::DeserializeOwned};
use serde_json::json;
use serde_with::{DisplayFromStr, DurationSeconds, serde_as};
use tokio::task::JoinSet;

use crate::handler::retry;
use crate::homeassistant::{Button, Entity, HAClient};
use crate::{args::ARGS, handler::HandlerArgs};

const UBUS_API: &str = "http://10.20.10.1/ubus";
/// How long a DHCP lease must be valid for to be considered "present". Devices with shorter
/// leases than this probably aren't actually connected, so ignore them.
const DHCP_STALE_THRESHOLD: Duration = Duration::from_hours(4);

/// Time at which the boiler boosting should start.
/// This is essentially the time after which my daily hardcoded boiler boost ends.
const BOOST_TIME: jiff::civil::Time = jiff::civil::Time::constant(3, 0, 0, 0);
/// How long boosting the boiler lasts for (i.e. after how long the boost button times out).
const BOOST_DURATION: Duration = Duration::from_mins(20);

const MACS_RAW: &[(&str, &[&str])] = &[
    ("Keith", &["e0:1a:df:25:77:3a"]),
    ("Mary", &["14:d1:9e:53:53:0c"]),
];
static MAC_TO_PERSON: LazyLock<HashMap<MacAddr6, &str>> = LazyLock::new(|| {
    // Ugly parsing code to turn the above strings into parsed sets.
    let mut r = HashMap::new();
    for (name, macs) in MACS_RAW {
        for mac in *macs {
            match mac.parse() {
                Ok(mac) => {
                    if r.insert(mac, *name).is_some() {
                        panic!("Duplicate key '{name}' in mac list");
                    };
                }
                Err(e) => panic!("Failed to parse MAC '{mac}': {e}"),
            }
        }
    }
    r
});

pub static BOILER_BOOSTER: BoilerBooster = BoilerBooster {
    boiler_boost: Button::new("button.boiler_boost"),
};

pub struct BoilerBooster {
    boiler_boost: Button,
}
impl crate::handler::Handler for BoilerBooster {
    fn ha_entities(&self) -> Vec<&dyn Entity> {
        vec![&self.boiler_boost]
    }

    fn start(&'static self, tasks: &mut JoinSet<!>, args: HandlerArgs) {
        tasks.spawn(self.task_wait_for_boiler_boosts(args.ha_client));
    }
}
impl BoilerBooster {
    async fn task_wait_for_boiler_boosts(&self, client: Arc<HAClient>) -> ! {
        loop {
            if let Err(e) = Self::sleep_until_boost_time().await {
                error!("{e}");
                tokio::time::sleep(Duration::from_mins(1)).await;
            }
            let people = match retry(3, Duration::from_secs(1), Self::get_people).await {
                Ok(people) => people,
                Err(e) => {
                    error!("{e}");
                    continue;
                }
            };
            let num_boosts = people.len() - 1;
            let people_string = people.iter().copied().collect::<Vec<_>>().join(",");
            info!("Boosting boiler {num_boosts} times for people: {people_string}");
            for _ in 0..num_boosts {
                self.boiler_boost.press().await;
                debug!("Boosted boiler");
                tokio::time::sleep(BOOST_DURATION).await;
            }

            if num_boosts > 0 {
                let notification_text = format!("Boosted {num_boosts} times for {people_string}");
                client
                    .send_phone_notification(None, Some(notification_text))
                    .await
            }
        }
    }

    async fn sleep_until_boost_time() -> Result<(), jiff::Error> {
        let now = jiff::ZonedDateTime::now();
        let target = {
            let t = now.with().time(BOOST_TIME).build()?;
            if t <= now { t.tomorrow()? } else { t }
        };
        let dur = target.timestamp().duration_since(now.timestamp());
        let dur = Duration::from_secs(dur.as_secs().max(0) as u64);
        debug!("Sleeping until {target} in {dur:?}");
        tokio::time::sleep(dur).await;
        Ok(())
    }

    async fn get_people() -> anyhow::Result<HashSet<&'static str>> {
        let leases = Self::get_router_macs().await?;

        let mut people = HashSet::new();
        for lease in leases.dhcp_leases {
            if let Some(person) = MAC_TO_PERSON.get(&lease.macaddr) {
                debug!(
                    "Saw DHCP lease: {person} mac {} expires {:#?}",
                    lease.macaddr, lease.expires
                );
                if lease.expires > DHCP_STALE_THRESHOLD {
                    people.insert(*person);
                }
            }
        }

        Ok(people)
    }

    /// Get the current set of DHCPv4 MACs present on the router.
    async fn get_router_macs() -> anyhow::Result<GetLeasesResult> {
        // https://openwrt.org/docs/techref/ubus#access_to_ubus_over_http

        /// POST to the ubus API, return the "result" field inside if the status is 0==OK.
        async fn post<T: DeserializeOwned>(
            client: &reqwest::Client,
            body: &serde_json::Value,
        ) -> anyhow::Result<T> {
            let resp: serde_json::Value = client
                .post(UBUS_API)
                .header("Content-Type", "application/json")
                .json(body)
                .send()
                .await?
                .json()
                .await?;
            let Some(serde_json::Value::Array(results)) = resp.get("result") else {
                bail!("Missing 'result': {resp}")
            };
            let [status, payload] = &results[..] else {
                bail!("Invalid 'result': {resp}")
            };
            if status != 0 {
                bail!("Bad response status: {status}");
            }
            serde_json::from_value(payload.clone()).with_context(|| payload.clone())
        }

        let client = reqwest::Client::new();
        let authenticate_result = post::<serde_json::Value>(
            &client,
            &json!({
                "jsonrpc": "2.0",
                "id": 1,
                "method": "call",
                "params": [
                    // Special "unauthenticated" session ID only used for login.
                    "00000000000000000000000000000000",
                    "session",
                    "login",
                    {
                        "username": "bms",
                        "password": &ARGS.luci_password,
                    }
                ]
            }),
        )
        .await
        .context("on session login")?;

        let Some(serde_json::Value::String(session_key)) =
            authenticate_result.get("ubus_rpc_session")
        else {
            bail!("Missing 'ubus_rpc_session': {authenticate_result}");
        };

        let leases_response = post::<GetLeasesResult>(
            &client,
            &json!({
                    "jsonrpc": "2.0",
                    "id": 2,
                    "method": "call",
                    "params": [
                        session_key,
                        "luci-rpc",
                        "getDHCPLeases",
                        {}
                    ]

            }),
        )
        .await
        .context("on getDHCPLeases")?;

        Ok(leases_response)
    }
}

#[derive(Deserialize, Debug)]
struct GetLeasesResult {
    // IPv6 uses SLAAC on network atm, so no central DHCP registry. Might break if things move off IPv4 in future.
    dhcp_leases: Vec<DHCPLease>,
}
#[serde_as]
#[derive(Deserialize, Debug)]
struct DHCPLease {
    #[serde_as(as = "DisplayFromStr")]
    macaddr: MacAddr6,
    #[serde_as(as = "DurationSeconds<u64>")]
    /// Seconds until DHCP expiry.
    expires: Duration,
}
