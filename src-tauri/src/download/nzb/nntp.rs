use crate::download::nzb::usenet_server::ResolvedServer;
use crate::error::{VResult, VelocityError};
use crate::network::proxy_tunnel::BoxStream;
use crate::network::routes::connect_through;
use crate::types::{NetworkInterfaceInfo, ProxyConfig};
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum NntpErrorKind {
    Auth(String),
    Refused(String),
    MissingArticle(String),
    Protocol(String),
}

#[derive(Debug, Clone)]
pub struct NntpError {
    pub kind: NntpErrorKind,
}

impl NntpError {
    pub fn auth(msg: impl Into<String>) -> Self {
        Self {
            kind: NntpErrorKind::Auth(msg.into()),
        }
    }
    pub fn refused(msg: impl Into<String>) -> Self {
        Self {
            kind: NntpErrorKind::Refused(msg.into()),
        }
    }
    pub fn missing(msg: impl Into<String>) -> Self {
        Self {
            kind: NntpErrorKind::MissingArticle(msg.into()),
        }
    }
    pub fn protocol(msg: impl Into<String>) -> Self {
        Self {
            kind: NntpErrorKind::Protocol(msg.into()),
        }
    }
    pub fn message(&self) -> &str {
        match &self.kind {
            NntpErrorKind::Auth(s)
            | NntpErrorKind::Refused(s)
            | NntpErrorKind::MissingArticle(s)
            | NntpErrorKind::Protocol(s) => s,
        }
    }
}

impl From<NntpError> for VelocityError {
    fn from(value: NntpError) -> Self {
        VelocityError::Message(value.message().to_string())
    }
}

pub struct NntpConnection {
    reader: BufReader<BoxStream>,
    timeout: Duration,
}

impl NntpConnection {
    pub async fn connect(
        iface: &NetworkInterfaceInfo,
        server: &ResolvedServer,
        proxy: Option<&ProxyConfig>,
        timeout_ms: u64,
    ) -> Result<Self, NntpError> {
        let stream = connect_through(
            iface,
            &server.host,
            server.port,
            server.tls,
            timeout_ms.min(10_000),
            proxy,
        )
        .await
        .map_err(|e| NntpError::protocol(e.to_string()))?;

        Self::open(stream, &server.username, &server.password, timeout_ms).await
    }

    pub async fn open(
        stream: BoxStream,
        username: &str,
        password: &str,
        timeout_ms: u64,
    ) -> Result<Self, NntpError> {
        let mut conn = Self {
            reader: BufReader::new(stream),
            timeout: Duration::from_millis(timeout_ms),
        };
        let (code, line) = conn.read_status_line().await?;
        match code {
            200 | 201 => {}
            400 | 502 => return Err(NntpError::refused(line)),
            _ => return Err(NntpError::protocol(format!("Unexpected NNTP greeting: {line}"))),
        }

        if !username.is_empty() {
            conn.authenticate(username, password).await?;
        }
        Ok(conn)
    }

    async fn read_line_bytes(&mut self) -> Result<Vec<u8>, NntpError> {
        let mut buf = Vec::with_capacity(256);
        let n = tokio::time::timeout(self.timeout, self.reader.read_until(b'\n', &mut buf))
            .await
            .map_err(|_| NntpError::protocol("Connection stalled: NNTP timed out"))?
            .map_err(|e| NntpError::protocol(format!("NNTP read error: {e}")))?;
        if n == 0 {
            return Err(NntpError::protocol("NNTP server closed connection"));
        }
        Ok(buf)
    }

    async fn read_status_line(&mut self) -> Result<(u16, String), NntpError> {
        let raw = self.read_line_bytes().await?;
        let text = String::from_utf8_lossy(&raw).trim_end_matches(['\r', '\n']).to_string();
        let code_str = text.get(..3).unwrap_or("");
        let code = code_str.parse::<u16>().map_err(|_| {
            NntpError::protocol(format!("Malformed NNTP status line: {text}"))
        })?;
        Ok((code, text))
    }

    async fn write_cmd(&mut self, cmd: &str) -> Result<(), NntpError> {
        let wire = format!("{cmd}\r\n");
        tokio::time::timeout(self.timeout, self.reader.get_mut().write_all(wire.as_bytes()))
            .await
            .map_err(|_| NntpError::protocol("Connection stalled: NNTP write timed out"))?
            .map_err(|e| NntpError::protocol(format!("NNTP write error: {e}")))?;
        tokio::time::timeout(self.timeout, self.reader.get_mut().flush())
            .await
            .map_err(|_| NntpError::protocol("Connection stalled: NNTP flush timed out"))?
            .map_err(|e| NntpError::protocol(format!("NNTP flush error: {e}")))?;
        Ok(())
    }

    async fn authenticate(&mut self, username: &str, password: &str) -> Result<(), NntpError> {
        let safe_user = username.replace(['\r', '\n'], "");
        let safe_pass = password.replace(['\r', '\n'], "");
        self.write_cmd(&format!("AUTHINFO USER {safe_user}")).await?;
        let (code, line) = self.read_status_line().await?;
        match code {
            281 => return Ok(()),
            381 => {}
            481 | 482 => return Err(NntpError::auth(line)),
            400 | 502 => {
                if line.to_ascii_lowercase().contains("limit")
                    || line.to_ascii_lowercase().contains("too many")
                {
                    return Err(NntpError::refused(line));
                }
                return Err(NntpError::auth(line));
            }
            _ => return Err(NntpError::auth(line)),
        }

        self.write_cmd(&format!("AUTHINFO PASS {safe_pass}")).await?;
        let (code2, line2) = self.read_status_line().await?;
        match code2 {
            281 => Ok(()),
            481 | 482 => Err(NntpError::auth(line2)),
            400 | 502 => Err(NntpError::refused(line2)),
            _ => Err(NntpError::auth(line2)),
        }
    }

    pub async fn fetch_body(
        &mut self,
        message_id: &str,
        mut on_bytes: impl FnMut(u64) -> u64,
    ) -> Result<Vec<u8>, NntpError> {
        let clean_id = message_id.trim().trim_start_matches('<').trim_end_matches('>');
        let safe_id = clean_id.replace(['\r', '\n'], "");
        self.write_cmd(&format!("BODY <{safe_id}>")).await?;
        let (code, line) = self.read_status_line().await?;
        match code {
            222 => {}
            430 => return Err(NntpError::missing(line)),
            480..=482 => return Err(NntpError::auth(line)),
            400 | 502 => return Err(NntpError::refused(line)),
            _ => return Err(NntpError::protocol(line)),
        }

        let mut body = Vec::with_capacity(64 * 1024);
        loop {
            let line = self.read_line_bytes().await?;
            let line_len = line.len() as u64;
            if is_terminator(&line) {
                break;
            }
            if line.starts_with(b"..") {
                body.extend_from_slice(&line[1..]);
            } else {
                body.extend_from_slice(&line);
            }
            let wait = on_bytes(line_len);
            if wait > 0 {
                tokio::time::sleep(Duration::from_millis(wait)).await;
            }
        }
        Ok(body)
    }

    pub async fn close(mut self) {
        let _ = self.write_cmd("QUIT").await;
    }
}

pub async fn test_usenet_connection(
    ifaces: &[NetworkInterfaceInfo],
    server: &ResolvedServer,
    proxy: Option<&ProxyConfig>,
) -> VResult<()> {
    let Some(iface) = ifaces.first() else {
        return Err(VelocityError::Message("No network is available".into()));
    };
    let conn = NntpConnection::connect(iface, server, proxy, 15_000)
        .await
        .map_err(|e| VelocityError::Message(e.message().to_string()))?;
    conn.close().await;
    Ok(())
}

fn is_terminator(line: &[u8]) -> bool {
    line == b".\r\n" || line == b".\n"
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn recognizes_nntp_terminator() {
        assert!(is_terminator(b".\r\n"));
        assert!(is_terminator(b".\n"));
        assert!(!is_terminator(b"..\r\n"));
        assert!(!is_terminator(b"abc\r\n"));
    }
}
