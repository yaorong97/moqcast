use moqcast_core::{verify_media_token, Namespace, SessionRole};
use std::collections::HashMap;

#[derive(Debug)]
pub(super) struct AuthenticatedSession {
    pub(super) token: VerifiedMediaToken,
}

#[derive(Debug, Clone)]
pub(super) struct VerifiedMediaToken {
    pub(super) role: SessionRole,
    pub(super) namespace: Namespace,
}

impl AuthenticatedSession {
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

#[cfg(test)]
mod tests {
    use super::*;
    use moqcast_core::{
        dev_media_token, sign_media_token, MediaTokenClaims, Namespace, SessionRole,
    };
    use uuid::Uuid;

    #[test]
    fn parses_dev_media_token_fields() {
        let namespace = Namespace {
            tenant_id: "demo".to_string(),
            room_id: moqcast_core::RoomId("live_123".to_string()),
            publisher_id: moqcast_core::UserId("web_pub".to_string()),
        };
        let raw_token = dev_media_token(Uuid::new_v4(), SessionRole::Publisher, &namespace);
        let token = AuthenticatedSession::parse(&format!("/moq?token={raw_token}"), None)
            .expect("parse token")
            .token;

        assert!(matches!(token.role, SessionRole::Publisher));
        assert_eq!(token.namespace.tenant_id, "demo");
        assert_eq!(token.namespace.room_id.0, "live_123");
        assert_eq!(token.namespace.publisher_id.0, "web_pub");
    }

    #[test]
    fn rejects_role_mismatch_between_url_and_token() {
        let error = AuthenticatedSession::parse(
            "/moq?role=subscriber&token=mcdev.role=publisher;tenant=demo;room=live_123;publisher=web_pub;session=00000000-0000-0000-0000-000000000000",
            None,
        )
        .expect_err("reject role mismatch");

        assert!(error.to_string().contains("subscriber token"));
    }

    #[test]
    fn signed_token_requires_matching_relay_secret() {
        let raw_token = sign_media_token(
            &MediaTokenClaims {
                session_id: Uuid::new_v4(),
                role: SessionRole::Publisher,
                tenant_id: "demo".to_string(),
                room_id: "live_123".to_string(),
                publisher_id: "web_pub".to_string(),
                exp: u64::MAX,
            },
            "shared-secret",
        )
        .expect("sign token");

        assert!(AuthenticatedSession::parse(
            &format!("/moq?token={raw_token}"),
            Some("shared-secret"),
        )
        .is_ok());
        assert!(AuthenticatedSession::parse(
            &format!("/moq?token={raw_token}"),
            Some("wrong-secret"),
        )
        .is_err());
    }
}
