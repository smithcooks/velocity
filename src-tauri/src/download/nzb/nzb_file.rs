use crate::download::paths::truncate_to_bytes;
use crate::error::{VResult, VelocityError};
use crate::types::{NzbInfo, NzbInfoFile, NzbSegmentState, NzbSegmentStatus};
use quick_xml::Reader;
use quick_xml::events::Event;
use regex::Regex;
use sha2::{Digest, Sha256};
use std::collections::{HashMap, HashSet};
use std::fs::File;
use std::io::Read;
use std::path::Path;
use std::sync::{Mutex, OnceLock};

pub const MAX_NZB_FILE_BYTES: u64 = 64 * 1024 * 1024;
const TOO_LARGE: &str = "Velocity supports NZB files up to 64 MB.";
const NOT_NZB: &str = "This isn’t an NZB file Velocity can read";
const MAX_NAME_BYTES: usize = 255;

#[derive(Debug, Clone)]
pub struct NzbSegment {
    pub number: u64,
    pub bytes: u64,
    pub message_id: String,
}

#[derive(Debug, Clone)]
pub struct NzbFileEntry {
    pub name: String,
    pub segments: Vec<NzbSegment>,
}

#[derive(Debug, Clone)]
pub struct ParsedNzb {
    pub files: Vec<NzbFileEntry>,
    pub password: Option<String>,
}

#[derive(Debug, Clone)]
pub struct Article {
    pub file: usize,
    pub segment: NzbSegment,
}

pub fn name_from_subject(subject: &str) -> String {
    static QUOTED: OnceLock<Regex> = OnceLock::new();
    static WITH_EXT: OnceLock<Regex> = OnceLock::new();
    static COUNT_END: OnceLock<Regex> = OnceLock::new();
    static YENC_TAIL: OnceLock<Regex> = OnceLock::new();

    if let Some(caps) = QUOTED
        .get_or_init(|| Regex::new(r#""([^"]+)""#).unwrap())
        .captures(subject)
    {
        return caps[1].trim().to_string();
    }
    if let Some(caps) = WITH_EXT
        .get_or_init(|| {
            Regex::new(r#"(?i)(?:^|\s)([^\s"]+\.[a-z0-9]{2,5})(?:\s+yEnc\b|\s*\(\d+/\d+\)|$)"#)
                .unwrap()
        })
        .captures(subject)
    {
        return caps[1].to_string();
    }

    let without_yenc = YENC_TAIL
        .get_or_init(|| Regex::new(r"(?i)\s*\byEnc\b.*$").unwrap())
        .replace(subject, "");
    let without_count = COUNT_END
        .get_or_init(|| Regex::new(r"\s*\(\d+/\d+\)\s*$").unwrap())
        .replace(without_yenc.trim_end(), "");
    without_count.trim().to_string()
}

pub fn safe_name(raw: &str, fallback: &str) -> String {
    let mut name: String = raw
        .chars()
        .map(|c| {
            if matches!(c, '<' | '>' | ':' | '"' | '/' | '\\' | '|' | '?' | '*')
                || c.is_control()
                || c == '\u{007f}'
            {
                '_'
            } else {
                c
            }
        })
        .collect();
    name = name.trim_end_matches(['.', ' ']).trim().to_string();
    if name.is_empty() || name == "." || name == ".." {
        name = fallback.to_string();
    }
    let lower = name.to_ascii_lowercase();
    let head = lower.split('.').next().unwrap_or("");
    if matches!(
        head,
        "con" | "prn" | "aux" | "nul"
            | "com0" | "com1" | "com2" | "com3" | "com4" | "com5" | "com6" | "com7" | "com8" | "com9"
            | "lpt0" | "lpt1" | "lpt2" | "lpt3" | "lpt4" | "lpt5" | "lpt6" | "lpt7" | "lpt8" | "lpt9"
    ) {
        name = format!("_{name}");
    }
    if name.len() > MAX_NAME_BYTES {
        let ext = name
            .rfind('.')
            .filter(|&dot| dot > 0 && name.len() - dot <= 16)
            .map(|dot| &name[dot..])
            .unwrap_or("");
        let stem = &name[..name.len() - ext.len()];
        let room = MAX_NAME_BYTES.saturating_sub(ext.len());
        name = format!("{}{}", truncate_to_bytes(stem, room), ext);
    }
    name
}

fn unique_names(names: Vec<String>) -> Vec<String> {
    let mut taken: HashSet<String> = HashSet::new();
    let mut next_idx: HashMap<String, usize> = HashMap::new();
    names
        .into_iter()
        .map(|name| {
            let key = name.to_ascii_lowercase();
            let mut candidate = name.clone();
            let mut index = *next_idx.get(&key).unwrap_or(&2);
            while taken.contains(&candidate.to_ascii_lowercase()) {
                candidate = match name.rfind('.') {
                    Some(dot) if dot > 0 => format!("{} ({index}){}", &name[..dot], &name[dot..]),
                    _ => format!("{name} ({index})"),
                };
                index += 1;
            }
            next_idx.insert(key, index);
            taken.insert(candidate.to_ascii_lowercase());
            candidate
        })
        .collect()
}

fn natural_cmp(a: &str, b: &str) -> std::cmp::Ordering {
    let mut ia = a.bytes().peekable();
    let mut ib = b.bytes().peekable();
    while let (Some(&ca), Some(&cb)) = (ia.peek(), ib.peek()) {
        if ca.is_ascii_digit() && cb.is_ascii_digit() {
            let mut na = 0u64;
            while let Some(&d) = ia.peek() {
                if !d.is_ascii_digit() {
                    break;
                }
                na = na.saturating_mul(10).saturating_add((d - b'0') as u64);
                ia.next();
            }
            let mut nb = 0u64;
            while let Some(&d) = ib.peek() {
                if !d.is_ascii_digit() {
                    break;
                }
                nb = nb.saturating_mul(10).saturating_add((d - b'0') as u64);
                ib.next();
            }
            match na.cmp(&nb) {
                std::cmp::Ordering::Equal => continue,
                ord => return ord,
            }
        }
        let la = ca.to_ascii_lowercase();
        let lb = cb.to_ascii_lowercase();
        if la != lb {
            return la.cmp(&lb);
        }
        ia.next();
        ib.next();
    }
    a.len().cmp(&b.len())
}

fn par2_rank(name: &str) -> u8 {
    let lower = name.to_ascii_lowercase();
    if !lower.ends_with(".par2") {
        0
    } else if lower.contains(".vol") {
        2
    } else {
        1
    }
}

pub fn parse_nzb(source: &[u8]) -> VResult<ParsedNzb> {
    let mut reader = Reader::from_reader(source);
    reader.config_mut().trim_text(false);

    let mut saw_nzb = false;
    let mut password: Option<String> = None;
    let mut in_meta_password = false;
    let mut meta_buf = String::new();

    let mut current_subject: Option<String> = None;
    let mut current_segments: Vec<NzbSegment> = Vec::new();
    let mut current_seen: HashSet<u64> = HashSet::new();

    let mut in_segment = false;
    let mut seg_number: Option<u64> = None;
    let mut seg_bytes: u64 = 1;
    let mut seg_text = String::new();

    let mut raw_files: Vec<NzbFileEntry> = Vec::new();
    let mut file_index = 0usize;

    let local_name = |name: &[u8]| -> String {
        let s = String::from_utf8_lossy(name);
        s.rsplit(':').next().unwrap_or(&s).to_ascii_lowercase()
    };

    loop {
        match reader.read_event() {
            Ok(Event::Start(e)) => {
                let tag = local_name(e.name().as_ref());
                match tag.as_str() {
                    "nzb" => saw_nzb = true,
                    "meta" => {
                        for attr in e.attributes().flatten() {
                            if attr.key.as_ref().eq_ignore_ascii_case(b"type")
                                && attr
                                    .unescape_value()
                                    .is_ok_and(|v| v.eq_ignore_ascii_case("password"))
                            {
                                in_meta_password = true;
                                meta_buf.clear();
                            }
                        }
                    }
                    "file" => {
                        file_index += 1;
                        let mut subj = String::new();
                        for attr in e.attributes().flatten() {
                            if attr.key.as_ref().eq_ignore_ascii_case(b"subject")
                                && let Ok(v) = attr.unescape_value()
                            {
                                subj = v.into_owned();
                            }
                        }
                        current_subject = Some(subj);
                        current_segments.clear();
                        current_seen.clear();
                    }
                    "segment" => {
                        in_segment = true;
                        seg_number = None;
                        seg_bytes = 1;
                        seg_text.clear();
                        for attr in e.attributes().flatten() {
                            if attr.key.as_ref().eq_ignore_ascii_case(b"number")
                                && let Ok(v) = attr.unescape_value()
                            {
                                seg_number = v.trim().parse::<u64>().ok();
                            } else if attr.key.as_ref().eq_ignore_ascii_case(b"bytes")
                                && let Ok(v) = attr.unescape_value()
                                && let Ok(b) = v.trim().parse::<u64>()
                                && b > 0
                            {
                                seg_bytes = b;
                            }
                        }
                    }
                    _ => {}
                }
            }
            Ok(Event::Empty(e)) => {
                let tag = local_name(e.name().as_ref());
                if tag == "nzb" {
                    saw_nzb = true;
                }
            }
            Ok(Event::Text(e)) => {
                if in_meta_password {
                    if let Ok(t) = e.unescape() {
                        meta_buf.push_str(&t);
                    }
                } else if in_segment
                    && let Ok(t) = e.unescape()
                {
                    seg_text.push_str(&t);
                }
            }
            Ok(Event::CData(e)) => {
                let t = String::from_utf8_lossy(e.as_ref());
                if in_meta_password {
                    meta_buf.push_str(&t);
                } else if in_segment {
                    seg_text.push_str(&t);
                }
            }
            Ok(Event::End(e)) => {
                let tag = local_name(e.name().as_ref());
                match tag.as_str() {
                    "meta" if in_meta_password => {
                        in_meta_password = false;
                        let trimmed = meta_buf.trim();
                        if !trimmed.is_empty() {
                            password = Some(trimmed.to_string());
                        }
                    }
                    "segment" if in_segment => {
                        in_segment = false;
                        if let Some(num) = seg_number
                            && num >= 1
                            && !current_seen.contains(&num)
                        {
                            let msg_id = seg_text
                                .trim()
                                .trim_start_matches('<')
                                .trim_end_matches('>')
                                .to_string();
                            if !msg_id.is_empty()
                                && !msg_id.chars().any(|c| c.is_whitespace() || c == '<' || c == '>')
                            {
                                current_seen.insert(num);
                                current_segments.push(NzbSegment {
                                    number: num,
                                    bytes: seg_bytes,
                                    message_id: msg_id,
                                });
                            }
                        }
                    }
                    "file" => {
                        if let Some(subj) = current_subject.take()
                            && !current_segments.is_empty()
                        {
                            current_segments.sort_by_key(|s| s.number);
                            let name =
                                safe_name(&name_from_subject(&subj), &format!("file-{file_index}"));
                            raw_files.push(NzbFileEntry {
                                name,
                                segments: std::mem::take(&mut current_segments),
                            });
                        }
                    }
                    _ => {}
                }
            }
            Ok(Event::Eof) => break,
            Err(_) => {
                if !saw_nzb {
                    return Err(VelocityError::Message(NOT_NZB.into()));
                }
                break;
            }
            _ => {}
        }
    }

    if !saw_nzb {
        return Err(VelocityError::Message(NOT_NZB.into()));
    }
    if raw_files.is_empty() {
        return Err(VelocityError::Message(
            "This NZB lists no files to download".into(),
        ));
    }

    raw_files.sort_by(|a, b| {
        par2_rank(&a.name)
            .cmp(&par2_rank(&b.name))
            .then_with(|| natural_cmp(&a.name, &b.name))
    });
    let names = unique_names(raw_files.iter().map(|f| f.name.clone()).collect());
    for (file, name) in raw_files.iter_mut().zip(names) {
        file.name = name;
    }

    Ok(ParsedNzb {
        files: raw_files,
        password,
    })
}

pub fn plan_segments(nzb: &ParsedNzb) -> Vec<NzbSegmentState> {
    let mut segments = Vec::new();
    let mut range_start = 0u64;
    for file in &nzb.files {
        for seg in &file.segments {
            segments.push(NzbSegmentState {
                index: segments.len(),
                range_start,
                range_end: Some(range_start + seg.bytes - 1),
                interface_id: None,
                bytes_downloaded: 0,
                bytes_by_interface: HashMap::new(),
                status: NzbSegmentStatus::Pending,
            });
            range_start += seg.bytes;
        }
    }
    segments
}

pub fn segment_articles(nzb: &ParsedNzb) -> Vec<Article> {
    nzb.files
        .iter()
        .enumerate()
        .flat_map(|(idx, f)| {
            f.segments.iter().map(move |s| Article {
                file: idx,
                segment: s.clone(),
            })
        })
        .collect()
}

type NzbCache = OnceLock<Mutex<Vec<(String, Vec<u8>)>>>;

fn recent_nzbs() -> &'static Mutex<Vec<(String, Vec<u8>)>> {
    static RECENT: NzbCache = OnceLock::new();
    RECENT.get_or_init(|| Mutex::new(Vec::new()))
}

pub fn probed_nzb_file(hash: &str) -> Option<Vec<u8>> {
    let guard = recent_nzbs().lock().ok()?;
    guard
        .iter()
        .find(|(h, _)| h == hash)
        .map(|(_, data)| data.clone())
}

pub fn describe_nzb(nzb_file: &[u8], link: &str, name: &str) -> VResult<crate::types::ProbeResult> {
    let nzb = parse_nzb(nzb_file)?;
    let hash = hex::encode(Sha256::digest(nzb_file))[..32].to_string();
    {
        if let Ok(mut guard) = recent_nzbs().lock() {
            guard.retain(|(h, _)| h != &hash);
            guard.push((hash.clone(), nzb_file.to_vec()));
            if guard.len() > 8 {
                guard.remove(0);
            }
        }
    }
    let files: Vec<NzbInfoFile> = nzb
        .files
        .iter()
        .map(|f| NzbInfoFile {
            name: f.name.clone(),
            bytes: f.segments.iter().map(|s| s.bytes).sum(),
            segments: f.segments.len(),
        })
        .collect();
    let total_bytes: u64 = files.iter().map(|f| f.bytes).sum();
    let clean_name = name
        .strip_suffix(".nzb")
        .or_else(|| name.strip_suffix(".NZB"))
        .unwrap_or(name);

    Ok(crate::types::ProbeResult::Nzb {
        requested_url: link.to_string(),
        final_url: link.to_string(),
        supports_ranges: true,
        total_bytes: Some(total_bytes),
        suggested_file_name: safe_name(clean_name, "Usenet download"),
        content_type: Some("application/x-nzb".into()),
        etag: None,
        last_modified: None,
        nzb: NzbInfo { hash, files },
    })
}

pub fn read_nzb_file(path: &Path) -> VResult<Vec<u8>> {
    let mut file = File::open(path)?;
    if file.metadata()?.len() > MAX_NZB_FILE_BYTES {
        return Err(VelocityError::Message(TOO_LARGE.into()));
    }
    let mut buf = Vec::new();
    file.read_to_end(&mut buf)?;
    Ok(buf)
}

pub fn indexer_error(xml: &str) -> Option<String> {
    static ERROR_TAG: OnceLock<Regex> = OnceLock::new();
    static NZB_TAG: OnceLock<Regex> = OnceLock::new();
    if NZB_TAG
        .get_or_init(|| Regex::new(r"(?i)<(?:[\w-]+:)?nzb\b").unwrap())
        .is_match(xml)
    {
        return None;
    }
    let m = ERROR_TAG
        .get_or_init(|| Regex::new(r"(?is)<error\b([^>]*)>").unwrap())
        .captures(xml)?;
    let attrs = &m[1];
    let attr = |key: &str| -> Option<String> {
        let pat = format!(r#"(?i)\b{key}\s*=\s*(?:"([^"]*)"|'([^']*)')"#);
        let re = Regex::new(&pat).ok()?;
        let caps = re.captures(attrs)?;
        Some(
            caps.get(1)
                .or_else(|| caps.get(2))
                .map(|v| v.as_str().trim().to_string())
                .unwrap_or_default(),
        )
    };
    let description = attr("description").filter(|s| !s.is_empty());
    let code = attr("code").filter(|s| !s.is_empty());
    Some(format!(
        "The indexer refused this link: {}{}",
        description.as_deref().unwrap_or("no reason given"),
        code.map(|c| format!(" (error {c})")).unwrap_or_default()
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_nzb_and_sorts_par2_last() {
        let xml = br#"<?xml version="1.0" encoding="utf-8"?>
<nzb xmlns="http://www.newzbin.com/DTD/2003/nzb">
  <head><meta type="password">s3cr3t</meta></head>
  <file subject='[01/02] - "archive.vol01+02.par2" yEnc (1/1)'>
    <segments><segment bytes="100" number="1">p1@example</segment></segments>
  </file>
  <file subject='[02/02] - "movie.mkv" yEnc (1/2)'>
    <segments>
      <segment bytes="500" number="2">m2@example</segment>
      <segment bytes="500" number="1">m1@example</segment>
    </segments>
  </file>
</nzb>"#;
        let parsed = parse_nzb(xml).unwrap();
        assert_eq!(parsed.password.as_deref(), Some("s3cr3t"));
        assert_eq!(parsed.files[0].name, "movie.mkv");
        assert_eq!(parsed.files[0].segments[0].number, 1);
        assert_eq!(parsed.files[1].name, "archive.vol01+02.par2");
    }
}
