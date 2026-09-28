//! Relay certificate SHA-256 hash parsing and startup loading.

use rustls_pemfile::Item;
use sha2::{Digest, Sha256};
use std::{fs, io::Cursor, path::Path};

fn parse_certificate_hash(input: &str) -> anyhow::Result<Vec<u8>> {
    let trimmed = input.trim();

    if trimmed.starts_with('[') || trimmed.contains(',') {
        let bytes = trimmed
            .trim_matches(|value| value == '[' || value == ']')
            .split(',')
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .map(|value| {
                value
                    .parse::<u8>()
                    .map_err(|error| anyhow::anyhow!("invalid certificate hash byte: {error}"))
            })
            .collect::<anyhow::Result<Vec<_>>>()?;
        ensure_sha256_hash(&bytes)?;
        return Ok(bytes);
    }

    let hex = trimmed
        .chars()
        .filter(|value| value.is_ascii_hexdigit())
        .collect::<String>();
    if hex.len() != 64 {
        anyhow::bail!("certificate hash must be 32 bytes or 64 hex characters");
    }

    let mut bytes = Vec::with_capacity(32);
    for index in (0..hex.len()).step_by(2) {
        bytes.push(u8::from_str_radix(&hex[index..index + 2], 16)?);
    }
    ensure_sha256_hash(&bytes)?;
    Ok(bytes)
}

fn ensure_sha256_hash(bytes: &[u8]) -> anyhow::Result<()> {
    if bytes.len() != 32 {
        anyhow::bail!("certificate hash must be 32 bytes");
    }
    Ok(())
}

pub(super) fn load_media_certificate_hash(
    configured_hash: Option<&str>,
    cert_pem: &Path,
) -> anyhow::Result<Option<Vec<u8>>> {
    if let Some(value) = configured_hash.filter(|value| !value.trim().is_empty()) {
        return Ok(Some(parse_certificate_hash(value)?));
    }
    if !cert_pem.exists() {
        return Ok(None);
    }

    let bytes = fs::read(cert_pem)?;
    let mut reader = Cursor::new(bytes);
    let cert = loop {
        match rustls_pemfile::read_one(&mut reader)? {
            Some(Item::X509Certificate(cert)) => break cert,
            Some(_) => continue,
            None => anyhow::bail!("no certificate found in {}", cert_pem.display()),
        }
    };
    Ok(Some(Sha256::digest(cert.as_ref()).to_vec()))
}
