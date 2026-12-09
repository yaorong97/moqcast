//! WebTransport draft-23 protocol offer admission. No legacy wire fallback.
pub const STANDARD_PROTOCOL: &str = "moqt-23";
pub const AVAILABLE_PROTOCOLS_HEADER: &str = "wt-available-protocols";
pub const SELECTED_PROTOCOL_HEADER: &str = "wt-protocol";

pub fn validate_protocol_offer(offer: Option<&str>) -> Result<(), &'static str> {
    let protocols = parse_protocols(offer.ok_or("WebTransport protocol offer required")?)?;
    if protocols.iter().any(|value| value == STANDARD_PROTOCOL) {
        Ok(())
    } else {
        Err("no supported WebTransport protocol offered")
    }
}

pub fn validate_selected_protocol(selected: Option<&str>) -> Result<(), &'static str> {
    if parse_single_protocol(selected.ok_or("missing WebTransport protocol selection")?)?
        == STANDARD_PROTOCOL
    {
        Ok(())
    } else {
        Err("unsupported WebTransport protocol selection")
    }
}

fn parse_protocols(header: &str) -> Result<Vec<String>, &'static str> {
    let bytes = bounded_header(header)?;
    let mut cursor = 0;
    let mut result = Vec::new();
    loop {
        skip_spaces(bytes, &mut cursor);
        if result.len() >= 64 {
            return Err("too many WebTransport protocols");
        }
        result.push(read_string(bytes, &mut cursor)?);
        read_parameters(bytes, &mut cursor)?;
        skip_ows(bytes, &mut cursor);
        match bytes.get(cursor) {
            None => return Ok(result),
            Some(b',') => {
                cursor += 1;
                skip_ows(bytes, &mut cursor);
            }
            _ => return Err("invalid WebTransport protocol list"),
        }
    }
}

fn parse_single_protocol(header: &str) -> Result<String, &'static str> {
    let bytes = bounded_header(header)?;
    let mut cursor = 0;
    skip_spaces(bytes, &mut cursor);
    let value = read_string(bytes, &mut cursor)?;
    read_parameters(bytes, &mut cursor)?;
    skip_spaces(bytes, &mut cursor);
    if cursor != bytes.len() {
        return Err("WebTransport protocol selection must be one Item");
    }
    Ok(value)
}

fn bounded_header(header: &str) -> Result<&[u8], &'static str> {
    if header.len() > 4096 {
        Err("WebTransport protocol header too large")
    } else {
        Ok(header.as_bytes())
    }
}

fn skip_ows(bytes: &[u8], cursor: &mut usize) {
    while matches!(bytes.get(*cursor), Some(b' ' | b'\t')) {
        *cursor += 1;
    }
}

fn skip_spaces(bytes: &[u8], cursor: &mut usize) {
    while bytes.get(*cursor) == Some(&b' ') {
        *cursor += 1;
    }
}

fn read_string(bytes: &[u8], cursor: &mut usize) -> Result<String, &'static str> {
    if bytes.get(*cursor) != Some(&b'"') {
        return Err("WebTransport protocol must be a Structured Fields string");
    }
    *cursor += 1;
    let mut value = String::new();
    while let Some(&byte) = bytes.get(*cursor) {
        *cursor += 1;
        match byte {
            b'"' => return Ok(value),
            b'\\' => match bytes.get(*cursor) {
                Some(&escaped @ (b'"' | b'\\')) => {
                    value.push(escaped as char);
                    *cursor += 1;
                }
                _ => return Err("invalid Structured Fields escape"),
            },
            0x20..=0x7e => value.push(byte as char),
            _ => return Err("invalid Structured Fields string"),
        }
    }
    Err("unterminated Structured Fields string")
}

fn read_parameters(bytes: &[u8], cursor: &mut usize) -> Result<(), &'static str> {
    while bytes.get(*cursor) == Some(&b';') {
        *cursor += 1;
        skip_spaces(bytes, cursor);
        read_key(bytes, cursor)?;
        if bytes.get(*cursor) == Some(&b'=') {
            *cursor += 1;
            read_bare_item(bytes, cursor)?;
        }
    }
    Ok(())
}

fn read_key(bytes: &[u8], cursor: &mut usize) -> Result<(), &'static str> {
    if !matches!(bytes.get(*cursor), Some(b'a'..=b'z' | b'*')) {
        return Err("invalid Structured Fields parameter key");
    }
    *cursor += 1;
    while matches!(
        bytes.get(*cursor),
        Some(b'a'..=b'z' | b'0'..=b'9' | b'_' | b'-' | b'.' | b'*')
    ) {
        *cursor += 1;
    }
    Ok(())
}

fn read_bare_item(bytes: &[u8], cursor: &mut usize) -> Result<(), &'static str> {
    match bytes.get(*cursor) {
        Some(b'"') => {
            read_string(bytes, cursor)?;
        }
        Some(b'?') => {
            *cursor += 1;
            if !matches!(bytes.get(*cursor), Some(b'0' | b'1')) {
                return Err("invalid Structured Fields boolean");
            }
            *cursor += 1;
        }
        Some(b':') => read_byte_sequence(bytes, cursor)?,
        Some(b'%') => read_display_string(bytes, cursor)?,
        Some(b'@') => {
            *cursor += 1;
            read_number(bytes, cursor, false)?;
        }
        Some(b'-' | b'0'..=b'9') => {
            read_number(bytes, cursor, true)?;
        }
        Some(b'a'..=b'z' | b'A'..=b'Z' | b'*') => read_token(bytes, cursor)?,
        _ => return Err("invalid Structured Fields parameter value"),
    }
    if !matches!(bytes.get(*cursor), None | Some(b';' | b',' | b' ' | b'\t')) {
        return Err("invalid Structured Fields parameter value");
    }
    Ok(())
}

fn read_number(bytes: &[u8], cursor: &mut usize, decimal: bool) -> Result<(), &'static str> {
    if bytes.get(*cursor) == Some(&b'-') {
        *cursor += 1;
    }
    let start = *cursor;
    while matches!(bytes.get(*cursor), Some(b'0'..=b'9')) {
        *cursor += 1;
    }
    let integer_digits = *cursor - start;
    if integer_digits == 0 || integer_digits > 15 {
        return Err("invalid Structured Fields number");
    }
    if bytes.get(*cursor) == Some(&b'.') {
        if !decimal {
            return Err("invalid Structured Fields date");
        }
        *cursor += 1;
        let fraction_start = *cursor;
        while matches!(bytes.get(*cursor), Some(b'0'..=b'9')) {
            *cursor += 1;
        }
        let fraction_digits = *cursor - fraction_start;
        if integer_digits > 12
            || !(1..=3).contains(&fraction_digits)
            || integer_digits + fraction_digits + 1 > 16
        {
            return Err("invalid Structured Fields decimal");
        }
    }
    Ok(())
}

fn read_token(bytes: &[u8], cursor: &mut usize) -> Result<(), &'static str> {
    *cursor += 1;
    while matches!(
        bytes.get(*cursor),
        Some(
            b'a'..=b'z'
            | b'A'..=b'Z'
            | b'0'..=b'9'
            | b'!'
            | b'#'..=b'\''
            | b'*'
            | b'+'
            | b'-'
            | b'.'
            | b'^'
            | b'_'
            | b'`'
            | b'|'
            | b'~'
            | b':'
            | b'/',
        )
    ) {
        *cursor += 1;
    }
    Ok(())
}

fn read_byte_sequence(bytes: &[u8], cursor: &mut usize) -> Result<(), &'static str> {
    *cursor += 1;
    let start = *cursor;
    while !matches!(bytes.get(*cursor), Some(b':') | None) {
        if !matches!(
            bytes.get(*cursor),
            Some(b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'+' | b'/' | b'=')
        ) {
            return Err("invalid Structured Fields byte sequence");
        }
        *cursor += 1;
    }
    if bytes.get(*cursor) != Some(&b':') {
        return Err("invalid Structured Fields byte sequence");
    }
    let content = &bytes[start..*cursor];
    let unpadded = content
        .iter()
        .position(|&b| b == b'=')
        .unwrap_or(content.len());
    let padding = content.len() - unpadded;
    if content[unpadded..].iter().any(|&b| b != b'=')
        || unpadded % 4 == 1
        || padding > 2
        || (padding != 0 && (!content.len().is_multiple_of(4) || padding != (4 - unpadded % 4) % 4))
    {
        return Err("invalid Structured Fields byte sequence");
    }
    // Missing padding and non-zero pad bits are accepted as RFC 9651 recommends.
    *cursor += 1;
    Ok(())
}

fn read_display_string(bytes: &[u8], cursor: &mut usize) -> Result<(), &'static str> {
    if bytes.get(*cursor + 1) != Some(&b'"') {
        return Err("invalid Structured Fields display string");
    }
    *cursor += 2;
    let mut decoded = Vec::new();
    while let Some(&byte) = bytes.get(*cursor) {
        *cursor += 1;
        match byte {
            b'"' => {
                return std::str::from_utf8(&decoded)
                    .map(|_| ())
                    .map_err(|_| "invalid display string UTF-8")
            }
            b'%' => {
                let mut octet = 0;
                for _ in 0..2 {
                    let digit = match bytes.get(*cursor) {
                        Some(b @ b'0'..=b'9') => b - b'0',
                        Some(b @ b'a'..=b'f') => b - b'a' + 10,
                        _ => return Err("invalid display string percent escape"),
                    };
                    *cursor += 1;
                    octet = octet * 16 + digit;
                }
                decoded.push(octet);
            }
            0x20..=0x7e => decoded.push(byte),
            _ => return Err("invalid Structured Fields display string"),
        }
    }
    Err("unterminated Structured Fields display string")
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn standard_offer_is_required_without_downgrade() {
        for offer in [
            None,
            Some("moqt-23"),
            Some("\"moqt-18\""),
            Some("\"other\""),
            Some(""),
        ] {
            assert!(validate_protocol_offer(offer).is_err(), "{offer:?}");
        }
        assert!(validate_protocol_offer(Some("\"other\", \"moqt-23\";test=?1")).is_ok());
    }

    #[test]
    fn selection_must_be_single_standard_protocol() {
        assert!(validate_selected_protocol(Some("\"moqt-23\";test=?1")).is_ok());
        for selected in [
            None,
            Some("moqt-23"),
            Some("\"other\""),
            Some("\"moqt-23\", \"other\""),
        ] {
            assert!(validate_selected_protocol(selected).is_err());
        }
    }
}
