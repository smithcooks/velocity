use crate::error::{VResult, VelocityError};
use std::collections::HashMap;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct YencPart {
    pub name: String,
    pub file_size: u64,
    pub offset: u64,
    pub data: Vec<u8>,
}

fn fields(line: &str) -> HashMap<String, String> {
    let mut found = HashMap::new();
    let name_pos = line
        .find(" name=")
        .map(|i| i + 1)
        .or_else(|| line.starts_with("name=").then_some(0));
    let head = match name_pos {
        Some(pos) => {
            found.insert("name".into(), line[pos + 5..].trim().to_string());
            &line[..pos]
        }
        None => line,
    };
    for token in head.split_whitespace() {
        if let Some((k, v)) = token.split_once('=')
            && !k.is_empty()
        {
            found.insert(k.to_string(), v.to_string());
        }
    }
    found
}

fn count(val: Option<&String>, what: &str) -> VResult<u64> {
    let Some(s) = val else {
        return Err(VelocityError::Message(format!(
            "This article's yEnc header has no valid {what}"
        )));
    };
    s.parse::<u64>().map_err(|_| {
        VelocityError::Message(format!("This article's yEnc header has no valid {what}"))
    })
}

fn checksum(val: Option<&String>) -> Option<u32> {
    let s = val?;
    if s.is_empty() || s.len() > 8 || !s.chars().all(|c| c.is_ascii_hexdigit()) {
        return None;
    }
    u32::from_str_radix(s, 16).ok()
}

fn take_line<'a>(body: &'a [u8], pos: &mut usize) -> Option<&'a [u8]> {
    if *pos >= body.len() {
        return None;
    }
    let start = *pos;
    let end = body[start..]
        .iter()
        .position(|&b| b == b'\n')
        .map_or(body.len(), |i| start + i);
    let line_end = if end > start && body[end - 1] == b'\r' {
        end - 1
    } else {
        end
    };
    *pos = end + 1;
    Some(&body[start..line_end])
}

pub fn decode_yenc(body: &[u8]) -> VResult<YencPart> {
    let mut pos = 0usize;

    let begin_line = loop {
        match take_line(body, &mut pos) {
            Some(line) if line.starts_with(b"=ybegin ") => break line,
            Some(_) => continue,
            None => {
                return Err(VelocityError::Message(
                    "This article isn’t yEnc-encoded".into(),
                ));
            }
        }
    };

    let begin_str = String::from_utf8_lossy(begin_line);
    let begin = fields(&begin_str);
    let file_size = count(begin.get("size"), "file size")?;
    let name = begin.get("name").cloned().unwrap_or_default();

    let (offset, expected) = if begin.contains_key("part") {
        let part_line = take_line(body, &mut pos).ok_or_else(|| {
            VelocityError::Message("This article’s yEnc part header is missing".into())
        })?;
        if !part_line.starts_with(b"=ypart ") {
            return Err(VelocityError::Message(
                "This article’s yEnc part header is missing".into(),
            ));
        }
        let part_str: String = part_line.iter().map(|&b| b as char).collect();
        let part = fields(&part_str);
        let first = count(part.get("begin"), "part start")?;
        let last = count(part.get("end"), "part end")?;
        if first < 1 || last < first || last > file_size {
            return Err(VelocityError::Message(
                "This article’s yEnc part lies outside its file".into(),
            ));
        }
        (first - 1, last - first + 1)
    } else {
        (0, file_size)
    };

    let cap = (expected as usize).min(body.len().saturating_sub(pos));
    let mut decoded = Vec::with_capacity(cap);
    let mut trailer: Option<HashMap<String, String>> = None;

    while let Some(line) = take_line(body, &mut pos) {
        if line.starts_with(b"=yend") {
            let t_str: String = line.iter().map(|&b| b as char).collect();
            trailer = Some(fields(&t_str));
            break;
        }
        let mut i = 0;
        while i < line.len() {
            let mut b = line[i];
            if b == b'=' {
                i += 1;
                if i >= line.len() {
                    break;
                }
                b = line[i].wrapping_sub(64);
            }
            if decoded.len() as u64 >= expected {
                return Err(VelocityError::Message(
                    "This article holds more data than it says".into(),
                ));
            }
            decoded.push(b.wrapping_sub(42));
            i += 1;
        }
    }

    let trailer = trailer.ok_or_else(|| {
        VelocityError::Message("This article ends before its yEnc trailer".into())
    })?;
    if decoded.len() as u64 != expected
        || (trailer.contains_key("size") && count(trailer.get("size"), "size")? != decoded.len() as u64)
    {
        return Err(VelocityError::Message(
            "This article’s data is shorter or longer than it says".into(),
        ));
    }

    let crc_key = if begin.contains_key("part") {
        "pcrc32"
    } else {
        "crc32"
    };
    if let Some(expected_crc) = checksum(trailer.get(crc_key)) {
        let mut hasher = crc32fast::Hasher::new();
        hasher.update(&decoded);
        if hasher.finalize() != expected_crc {
            return Err(VelocityError::Message(
                "This article’s data doesn’t match its checksum".into(),
            ));
        }
    }

    Ok(YencPart {
        name,
        file_size,
        offset,
        data: decoded,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn decodes_and_verifies_yenc_part() {
        let raw_payload = b"Hello, Velocity!";
        let mut hasher = crc32fast::Hasher::new();
        hasher.update(raw_payload);
        let crc = hasher.finalize();

        let mut encoded = Vec::new();
        for &b in raw_payload {
            let enc = b.wrapping_add(42);
            if matches!(enc, 0x00 | 0x0a | 0x0d | b'=') {
                encoded.push(b'=');
                encoded.push(enc.wrapping_add(64));
            } else {
                encoded.push(enc);
            }
        }
        let mut body = format!("=ybegin line=128 size={} name=test.bin\r\n", raw_payload.len()).into_bytes();
        body.extend_from_slice(&encoded);
        body.extend_from_slice(
            format!("\r\n=yend size={} crc32={crc:08x}\r\n", raw_payload.len()).as_bytes(),
        );

        let part = decode_yenc(&body).unwrap();
        assert_eq!(part.name, "test.bin");
        assert_eq!(part.file_size, raw_payload.len() as u64);
        assert_eq!(part.data, raw_payload);
    }
}
