use std::sync::LazyLock;

use clap::Parser;

pub static ARGS: LazyLock<Args> = LazyLock::new(Args::parse);

#[derive(Parser, Debug)]
#[command(version)]
pub struct Args {
    #[arg(long, env, default_value = "localhost")]
    pub mqtt_host: String,
    #[arg(long, env, default_value = "1883")]
    pub mqtt_port: u16,
    #[arg(long, env, default_value = "bms")]
    /// Username to authenticate to the MQTT broker with.
    pub mqtt_username: String,
    #[arg(long="mqtt-password-file", env, value_parser=parse_file_contents)]
    /// Path to a file containing the MQTT broker password for the username.
    pub mqtt_password: String,
    #[arg(long, env, default_value = "bms")]
    /// Client ID to send to the broker. Useful for disambiguating prod/dev clients.
    pub mqtt_id: String,

    #[arg(long, env)]
    /// The socket address (host + port, no protocol prefix) of HomeAssistant.
    /// This gets prefixed with https etc for websocket/https interaction.
    pub ha_sockaddr: String,
    #[arg(long="ha-token-file", env, value_parser=parse_file_contents)]
    pub ha_token: String,

    #[arg(long="luci-password-file", env, value_parser=parse_file_contents)]
    /// The password for the BMS account in OpenWRT RPCD.
    pub luci_password: String,

    #[arg(long, env)]
    /// Print the payloads received from the broker, don't run normal operations.
    pub sniff_topics: Option<regex::Regex>,
}

fn parse_file_contents(value: &str) -> Result<String, clap::Error> {
    match std::fs::read_to_string(value) {
        Ok(c) => Ok(c.trim().to_string()),
        Err(e) => Err(e.into()),
    }
}
