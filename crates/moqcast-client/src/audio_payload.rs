//! MCA1 audio payload configuration and wire helpers.

use anyhow::{Context, Result};

pub const MCA1_AUDIO_PAYLOAD_HEADER_LEN: usize = 8;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct AudioPayloadConfig {
    pub sample_rate: u32,
    pub channels: u8,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct DecodedAudioPayload<'a> {
    pub config: AudioPayloadConfig,
    pub packet: &'a [u8],
}

pub fn encode_mca1_audio_payload(packet: &[u8], config: AudioPayloadConfig) -> Result<Vec<u8>> {
    let sample_rate =
        u16::try_from(config.sample_rate).context("audio sample_rate must fit into MCA1 header")?;
    if config.channels == 0 {
        anyhow::bail!("audio channels must be greater than zero");
    }
    let mut payload = Vec::with_capacity(MCA1_AUDIO_PAYLOAD_HEADER_LEN + packet.len());
    payload.extend_from_slice(b"MCA1");
    payload.extend_from_slice(&sample_rate.to_be_bytes());
    payload.push(config.channels);
    payload.push(0);
    payload.extend_from_slice(packet);
    Ok(payload)
}

pub fn decode_mca1_audio_payload(payload: &[u8]) -> Result<DecodedAudioPayload<'_>> {
    if payload.len() < MCA1_AUDIO_PAYLOAD_HEADER_LEN {
        anyhow::bail!("audio payload is shorter than its MCA1 header");
    }
    if payload[0..4] != *b"MCA1" {
        anyhow::bail!("unsupported audio payload magic");
    }
    let sample_rate = u16::from_be_bytes([payload[4], payload[5]]) as u32;
    let channels = payload[6];
    if sample_rate == 0 || channels == 0 || payload[7] != 0 {
        anyhow::bail!("invalid MCA1 audio configuration");
    }
    Ok(DecodedAudioPayload {
        config: AudioPayloadConfig {
            sample_rate,
            channels,
        },
        packet: &payload[MCA1_AUDIO_PAYLOAD_HEADER_LEN..],
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn mca1_audio_payload_round_trips() {
        let payload = encode_mca1_audio_payload(
            &[1, 2, 3],
            AudioPayloadConfig {
                sample_rate: 48_000,
                channels: 2,
            },
        )
        .expect("valid MCA1 payload");

        assert_eq!(
            payload,
            vec![b'M', b'C', b'A', b'1', 0xbb, 0x80, 2, 0, 1, 2, 3]
        );
        let decoded = decode_mca1_audio_payload(&payload).expect("decode MCA1");
        assert_eq!(
            decoded.config,
            AudioPayloadConfig {
                sample_rate: 48_000,
                channels: 2
            }
        );
        assert_eq!(decoded.packet, &[1, 2, 3]);
    }
}
