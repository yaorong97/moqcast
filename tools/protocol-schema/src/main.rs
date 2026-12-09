use moqcast_core::{
    protocol::{
        ClientSignalingMessage, RelayStatsResponse, ServerSignalingMessage, SessionRequest,
        SessionResponse,
    },
    MediaCongestionPolicy, PROTOCOL_SCHEMA_VERSION,
};
use schemars::{schema_for, JsonSchema};
use serde::Serialize;
use std::{env, error::Error, fs, io, path::Path};

mod moqt_constants;

fn write_schema<T: JsonSchema>(output: &Path, file_name: &str) -> Result<(), Box<dyn Error>> {
    let mut schema = serde_json::to_value(schema_for!(T))?;
    let version = schema
        .pointer_mut("/properties/schema_version")
        .ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                format!("{file_name}: missing schema_version"),
            )
        })?;
    *version = serde_json::json!({
        "type": "integer",
        "const": PROTOCOL_SCHEMA_VERSION,
    });
    write_json(output, file_name, &schema)
}

fn write_json<T: Serialize>(
    output: &Path,
    file_name: &str,
    value: &T,
) -> Result<(), Box<dyn Error>> {
    let json = serde_json::to_string_pretty(value)?;
    let path = output.join(file_name);
    fs::write(&path, format!("{json}\n")).map_err(|error| path_error("write", &path, error))?;
    Ok(())
}

fn path_error(action: &str, path: &Path, error: io::Error) -> io::Error {
    io::Error::new(
        error.kind(),
        format!("{action} {}: {error}", path.display()),
    )
}

fn main() -> Result<(), Box<dyn Error>> {
    let output = env::args()
        .nth(1)
        .unwrap_or_else(|| "schemas/protocol/v1".to_string());
    let output = Path::new(&output);
    fs::create_dir_all(output).map_err(|error| path_error("create directory", output, error))?;

    write_json(
        output,
        "protocol-metadata.json",
        &serde_json::json!({ "schema_version": PROTOCOL_SCHEMA_VERSION }),
    )?;

    write_schema::<SessionRequest>(output, "create-session-request.schema.json")?;
    write_schema::<SessionResponse>(output, "create-session-response.schema.json")?;
    write_schema::<ClientSignalingMessage>(output, "client-signaling-message.schema.json")?;
    write_schema::<ServerSignalingMessage>(output, "server-signaling-message.schema.json")?;
    write_schema::<RelayStatsResponse>(output, "relay-stats-response.schema.json")?;
    write_json(
        output,
        "congestion-policy.default.json",
        &MediaCongestionPolicy::default(),
    )?;
    write_json(output, "moqt-constants.json", &moqt_constants::export())?;
    Ok(())
}
