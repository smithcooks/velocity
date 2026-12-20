use regex::Regex;
use std::sync::OnceLock;
use thiserror::Error;

#[derive(Debug, Error)]
pub enum VelocityError {
    #[error("{0}")]
    Message(String),
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),
    #[error("Serialization error: {0}")]
    Serde(#[from] serde_json::Error),
    #[error("Invalid URL: {0}")]
    Url(#[from] url::ParseError),
}

impl From<String> for VelocityError {
    fn from(value: String) -> Self {
        Self::Message(value)
    }
}

impl From<&str> for VelocityError {
    fn from(value: &str) -> Self {
        Self::Message(value.to_string())
    }
}

impl serde::Serialize for VelocityError {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        serializer.serialize_str(&describe_error(&self.to_string()))
    }
}

pub type VResult<T> = Result<T, VelocityError>;

pub fn link_refused(error: Option<&str>) -> bool {
    static RE: OnceLock<Regex> = OnceLock::new();
    let Some(err) = error else { return false };
    RE.get_or_init(|| Regex::new(r"status (401|403|404|410|416) for range request").unwrap())
        .is_match(err)
}

struct Hint {
    re: Regex,
    msg: &'static str,
}

fn hints() -> &'static [Hint] {
    static HINTS: OnceLock<Vec<Hint>> = OnceLock::new();
    HINTS.get_or_init(|| {
        let defs: &[(&str, &str)] = &[
            (
                r"ENOSPC|EDQUOT|There is not enough space on the disk|disk full",
                "There isn’t enough space to save this download. Free up space or choose another folder.",
            ),
            (
                r"EACCES|EPERM|Permission denied|Access is denied",
                "Velocity doesn’t have permission to access this file or folder. Check its permissions or choose another folder.",
            ),
            (
                r"ENOENT|cannot find the path|cannot find the file|No such file or directory",
                "The file or folder is missing. Check the download location and try again.",
            ),
            (
                r"EROFS|read-only",
                "This drive is read-only. Choose another download folder.",
            ),
            (
                r"\bEIO\b|I/O error",
                "Velocity couldn’t read or write the download. Check the drive and try again.",
            ),
            (
                r"(?i)Invalid torrent metadata|Invalid torrent|Invalid info hash|Invalid infoHash|Invalid magnet",
                "Velocity couldn’t read this torrent. Try another magnet link or .torrent file.",
            ),
            (
                r"status (401|403|404|410|416) for range request",
                "This link no longer works. Paste a new link to continue.",
            ),
            (
                r"Download is incomplete",
                "Velocity couldn’t download every part of the file. Try downloading again.",
            ),
            (
                r"Download file size does not match",
                "The downloaded file has an unexpected size. Velocity couldn’t save the completed file. Try downloading again.",
            ),
            (
                r"(?i)Proxy authentication required|HTTP 407",
                "Proxy authentication failed — check your proxy username and password.",
            ),
            (
                r"(?i)SOCKS5 authentication failed",
                "SOCKS5 proxy authentication failed — check your username and password.",
            ),
            (
                r"(?i)Connecting to proxy .* timed out",
                "Connecting to proxy timed out — check the proxy host, port, and your network.",
            ),
            (
                r"(?i)Proxy CONNECT failed",
                "The HTTP proxy rejected the connection request.",
            ),
            (
                r"(?i)SOCKS[45] connection (?:rejected|failed)",
                "The SOCKS proxy rejected the connection — check your proxy settings.",
            ),
            (
                r"ENOTFOUND|EAI_AGAIN|failed to lookup address|No such host is known|dns error",
                "Velocity couldn’t find the server. Check the link and your connection.",
            ),
            (
                r"ECONNREFUSED|connection refused|actively refused",
                "The server refused the connection. Try again later.",
            ),
            (
                r"ECONNRESET|socket hang up|connection reset|unexpected EOF|early eof",
                "The connection was interrupted. Try again in a moment.",
            ),
            (
                r"ETIMEDOUT|ESOCKETTIMEDOUT|timed out|deadline has elapsed",
                "The connection timed out. Check your network and try again.",
            ),
            (
                r"certificate|SSL routines|secure TLS connection|invalid peer certificate|UnknownIssuer",
                "The server’s security certificate couldn’t be verified. Check the link or try again later.",
            ),
            (
                r"Invalid URL|ERR_INVALID_URL|relative URL without a base",
                "That doesn’t look like a valid link.",
            ),
            (
                r"(?:Server responded with|Unexpected) status 401\b",
                "This link requires authentication. Try a direct download link.",
            ),
            (
                r"(?:Server responded with|Unexpected) status 403\b",
                "The server denied access to this file. Check the link or try a new one.",
            ),
            (
                r"(?:Server responded with|Unexpected) status 404\b",
                "The file couldn’t be found. Check the link and try again.",
            ),
            (
                r"(?:Server responded with|Unexpected) status 4\d\d\b",
                "The server rejected the download. Check the link and try again.",
            ),
            (
                r"(?:Server responded with|Unexpected) status 5\d\d\b",
                "The server is having trouble. Try again later.",
            ),
        ];
        defs.iter()
            .map(|(pat, msg)| Hint {
                re: Regex::new(pat).expect("valid hint regex"),
                msg,
            })
            .collect()
    })
}

pub fn describe_error(raw: &str) -> String {
    let stripped = raw.strip_prefix("Error: ").unwrap_or(raw).trim();
    for hint in hints() {
        if hint.re.is_match(stripped) {
            return hint.msg.to_string();
        }
    }
    stripped.to_string()
}
