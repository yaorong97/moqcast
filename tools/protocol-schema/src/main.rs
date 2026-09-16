use moqcast_core::{
    protocol::{
        ClientSignalingMessage, RelayStatsResponse, ServerSignalingMessage, SessionRequest,
        SessionResponse,
    },
    MediaCongestionPolicy, PROTOCOL_SCHEMA_VERSION,
};
use schemars::{schema_for, JsonSchema};
use serde::Serialize;
use std::{env, fs, path::Path};

fn write_schema<T: JsonSchema>(output: &Path, file_name: &str) {
    let mut schema = serde_json::to_value(schema_for!(T)).expect("schema must convert to JSON");
    let version = schema
        .pointer_mut("/properties/schema_version")
        .expect("versioned protocol schema must contain schema_version");
    *version = serde_json::json!({
        "type": "integer",
        "const": PROTOCOL_SCHEMA_VERSION,
    });
    let json = serde_json::to_string_pretty(&schema).expect("schema must serialize");
    fs::write(output.join(file_name), format!("{json}\n")).expect("schema must be written");
}

fn write_json<T: Serialize>(output: &Path, file_name: &str, value: &T) {
    let json = serde_json::to_string_pretty(value).expect("value must serialize");
    fs::write(output.join(file_name), format!("{json}\n")).expect("value must be written");
}

fn main() {
    let output = env::args()
        .nth(1)
        .unwrap_or_else(|| "schemas/protocol/v1".to_string());
    let output = Path::new(&output);
    fs::create_dir_all(output).expect("schema output directory must be created");

    write_json(
        output,
        "protocol-metadata.json",
        &serde_json::json!({ "schema_version": PROTOCOL_SCHEMA_VERSION }),
    );

    write_schema::<SessionRequest>(output, "create-session-request.schema.json");
    write_schema::<SessionResponse>(output, "create-session-response.schema.json");
    write_schema::<ClientSignalingMessage>(output, "client-signaling-message.schema.json");
    write_schema::<ServerSignalingMessage>(output, "server-signaling-message.schema.json");
    write_schema::<RelayStatsResponse>(output, "relay-stats-response.schema.json");
    write_json(
        output,
        "congestion-policy.default.json",
        &MediaCongestionPolicy::default(),
    );
}
