use moqcast_core::{verify_media_token, Namespace, SessionRole};
use std::collections::HashMap;

#[derive(Debug)]
pub(super) struct SessionParams {
    pub(super) token: VerifiedMediaToken,
}

#[derive(Debug, Clone)]
pub(super) struct VerifiedMediaToken {
    pub(super) role: SessionRole,
    pub(super) namespace: Namespace,
}

impl SessionParams {
    pub(super) fn parse(path: &str, token_secret: Option<&str>) -> anyhow::Result<Self> {
        let query = path.split_once('?').map(|(_, query)| query).unwrap_or("");
        let params = query_params(query);
        let token = params
            .get("token")
            .ok_or_else(|| anyhow::anyhow!("missing media token"))?;
        let claims = verify_media_token(token, token_secret)
            .map_err(|error| anyhow::anyhow!("media token rejected: {error}"))?;
        let token = VerifiedMediaToken {
            role: claims.role,
            namespace: claims.namespace(),
        };

        if params.get("role").map(String::as_str) == Some("subscriber") {
            if !matches!(token.role, SessionRole::Subscriber) {
                return Err(anyhow::anyhow!(
                    "subscriber connection requires subscriber token"
                ));
            }
        } else if !matches!(token.role, SessionRole::Publisher) {
            return Err(anyhow::anyhow!(
                "publisher connection requires publisher token"
            ));
        }

        Ok(Self { token })
    }
}

fn query_params(query: &str) -> HashMap<String, String> {
    query
        .split('&')
        .filter(|part| !part.is_empty())
        .map(|part| {
            let (key, value) = part.split_once('=').unwrap_or((part, ""));
            (percent_decode(key), percent_decode(value))
        })
        .collect()
}

fn percent_decode(input: &str) -> String {
    let bytes = input.as_bytes();
    let mut output = Vec::with_capacity(bytes.len());
    let mut index = 0;
    while index < bytes.len() {
        if bytes[index] == b'%' && index + 2 < bytes.len() {
            if let Ok(value) = u8::from_str_radix(&input[index + 1..index + 3], 16) {
                output.push(value);
                index += 3;
                continue;
            }
        }
        output.push(if bytes[index] == b'+' {
            b' '
        } else {
            bytes[index]
        });
        index += 1;
    }
    String::from_utf8_lossy(&output).into_owned()
}
