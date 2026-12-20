use crate::error::{VResult, VelocityError};
use crate::network::device_bind::connect_bound_tcp;
use crate::types::{ProxyConfig, ProxyType};
use base64::{Engine as _, engine::general_purpose::STANDARD};
use std::net::{IpAddr, SocketAddr};
use std::sync::Arc;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio_rustls::TlsConnector;
use tokio_rustls::rustls::pki_types::ServerName;
use tokio_rustls::rustls::{ClientConfig, RootCertStore};

pub trait AsyncStream: AsyncRead + AsyncWrite + Unpin + Send {}
impl<T: AsyncRead + AsyncWrite + Unpin + Send> AsyncStream for T {}
pub type BoxStream = Box<dyn AsyncStream>;

#[allow(deprecated)] // Intentionally using ring crypto provider to avoid C/NASM build deps (aws-lc-sys) on Windows GNU
pub fn tls_config() -> Arc<ClientConfig> {
    static CFG: std::sync::OnceLock<Arc<ClientConfig>> = std::sync::OnceLock::new();
    CFG.get_or_init(|| {
        let mut root_store = RootCertStore::empty();
        root_store.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
        let config = ClientConfig::builder_with_provider(Arc::new(
            tokio_rustls::rustls::crypto::ring::default_provider(),
        ))
        .with_safe_default_protocol_versions()
        .expect("valid tls versions")
        .with_root_certificates(root_store)
        .with_no_client_auth();
        Arc::new(config)
    })
    .clone()
}

pub async fn wrap_tls(stream: BoxStream, host: &str) -> VResult<BoxStream> {
    let connector = TlsConnector::from(tls_config());
    let server_name = if let Ok(ip) = host.parse::<IpAddr>() {
        ServerName::IpAddress(ip.into())
    } else {
        ServerName::try_from(host.to_string())
            .map_err(|_| VelocityError::Message(format!("Invalid TLS hostname: {host}")))?
    };
    let tls = connector
        .connect(server_name, stream)
        .await
        .map_err(|e| VelocityError::Message(format!("TLS handshake failed: {e}")))?;
    Ok(Box::new(tls))
}

async fn resolve_proxy_addr(host: &str, port: u16, prefer_v6: bool) -> VResult<SocketAddr> {
    let clean = host.trim_start_matches('[').trim_end_matches(']');
    if let Ok(ip) = clean.parse::<IpAddr>() {
        return Ok(SocketAddr::new(ip, port));
    }
    let addrs: Vec<SocketAddr> = tokio::net::lookup_host((clean, port))
        .await
        .map_err(|e| VelocityError::Message(format!("Could not resolve proxy {host}: {e}")))?
        .collect();
    addrs
        .iter()
        .copied()
        .find(|a| a.is_ipv6() == prefer_v6)
        .or_else(|| addrs.into_iter().next())
        .ok_or_else(|| VelocityError::Message(format!("Could not resolve proxy {host}")))
}

async fn connect_proxy_tcp(
    device: Option<&str>,
    local_ip: Option<IpAddr>,
    proxy: &ProxyConfig,
) -> VResult<TcpStream> {
    let prefer_v6 = local_ip.is_some_and(|ip| ip.is_ipv6());
    let proxy_addr = resolve_proxy_addr(&proxy.host, proxy.port, prefer_v6).await?;
    let bind_ip = local_ip.filter(|ip| ip.is_ipv4() == proxy_addr.is_ipv4());
    connect_bound_tcp(device, bind_ip, proxy_addr).await
}

async fn connect_http_tunnel(
    device: Option<&str>,
    local_ip: Option<IpAddr>,
    target_host: &str,
    target_port: u16,
    proxy: &ProxyConfig,
) -> VResult<BoxStream> {
    let raw = connect_proxy_tcp(device, local_ip, proxy).await?;
    let mut stream: BoxStream = if proxy.proxy_type == ProxyType::Https {
        wrap_tls(Box::new(raw), &proxy.host).await?
    } else {
        Box::new(raw)
    };

    let mut req = format!(
        "CONNECT {target_host}:{target_port} HTTP/1.1\r\nHost: {target_host}:{target_port}\r\n"
    );
    if let Some(user) = &proxy.username
        && !user.is_empty()
    {
        let creds = format!("{user}:{}", proxy.password.as_deref().unwrap_or(""));
        req.push_str(&format!(
            "Proxy-Authorization: Basic {}\r\n",
            STANDARD.encode(creds.as_bytes())
        ));
    }
    req.push_str("User-Agent: Velocity/1.0\r\nProxy-Connection: Keep-Alive\r\n\r\n");
    stream.write_all(req.as_bytes()).await?;

    let mut buf = Vec::with_capacity(1024);
    let mut byte = [0u8; 1];
    loop {
        let n = stream.read(&mut byte).await?;
        if n == 0 {
            return Err(VelocityError::Message(
                "Proxy connection closed while reading response headers".into(),
            ));
        }
        buf.push(byte[0]);
        if buf.ends_with(b"\r\n\r\n") {
            break;
        }
        if buf.len() > 16_384 {
            return Err(VelocityError::Message(
                "Proxy CONNECT response headers too large".into(),
            ));
        }
    }

    let header_text = String::from_utf8_lossy(&buf);
    let first_line = header_text.lines().next().unwrap_or("");
    let status: u16 = first_line
        .split_whitespace()
        .nth(1)
        .and_then(|s| s.parse().ok())
        .unwrap_or(0);
    if !(200..300).contains(&status) {
        if status == 407 {
            return Err(VelocityError::Message(format!(
                "Proxy authentication required (HTTP 407) on {}:{}",
                proxy.host, proxy.port
            )));
        }
        return Err(VelocityError::Message(format!(
            "Proxy CONNECT failed: {first_line}"
        )));
    }
    Ok(stream)
}

async fn connect_socks5_tunnel(
    device: Option<&str>,
    local_ip: Option<IpAddr>,
    target_host: &str,
    target_port: u16,
    proxy: &ProxyConfig,
) -> VResult<BoxStream> {
    let mut stream = connect_proxy_tcp(device, local_ip, proxy).await?;
    let has_auth = proxy.username.as_deref().is_some_and(|u| !u.is_empty());
    if has_auth {
        stream.write_all(&[0x05, 0x02, 0x00, 0x02]).await?;
    } else {
        stream.write_all(&[0x05, 0x01, 0x00]).await?;
    }

    let mut method_resp = [0u8; 2];
    stream.read_exact(&mut method_resp).await?;
    if method_resp[0] != 0x05 {
        return Err(VelocityError::Message(format!(
            "Invalid SOCKS5 version response ({})",
            method_resp[0]
        )));
    }
    if method_resp[1] == 0xff {
        return Err(VelocityError::Message(
            "SOCKS5 proxy rejected authentication methods".into(),
        ));
    }
    if method_resp[1] == 0x02 {
        let user = proxy.username.as_deref().unwrap_or("").as_bytes();
        let pass = proxy.password.as_deref().unwrap_or("").as_bytes();
        let mut auth_req = Vec::with_capacity(3 + user.len() + pass.len());
        auth_req.push(0x01);
        auth_req.push(user.len().min(255) as u8);
        auth_req.extend_from_slice(&user[..user.len().min(255)]);
        auth_req.push(pass.len().min(255) as u8);
        auth_req.extend_from_slice(&pass[..pass.len().min(255)]);
        stream.write_all(&auth_req).await?;

        let mut auth_resp = [0u8; 2];
        stream.read_exact(&mut auth_resp).await?;
        if auth_resp[1] != 0x00 {
            return Err(VelocityError::Message(format!(
                "SOCKS5 authentication failed on {}:{}",
                proxy.host, proxy.port
            )));
        }
    }

    let mut req = vec![0x05, 0x01, 0x00];
    match target_host.parse::<IpAddr>() {
        Ok(IpAddr::V4(v4)) => {
            req.push(0x01);
            req.extend_from_slice(&v4.octets());
        }
        Ok(IpAddr::V6(v6)) => {
            req.push(0x04);
            req.extend_from_slice(&v6.octets());
        }
        Err(_) => {
            let hb = target_host.as_bytes();
            if hb.len() > 255 {
                return Err(VelocityError::Message("Target hostname too long".into()));
            }
            req.push(0x03);
            req.push(hb.len() as u8);
            req.extend_from_slice(hb);
        }
    }
    req.extend_from_slice(&target_port.to_be_bytes());
    stream.write_all(&req).await?;

    let mut hdr = [0u8; 4];
    stream.read_exact(&mut hdr).await?;
    if hdr[1] != 0x00 {
        let msg = match hdr[1] {
            0x01 => "General SOCKS server failure",
            0x02 => "Connection not allowed by ruleset",
            0x03 => "Network unreachable",
            0x04 => "Host unreachable",
            0x05 => "Connection refused",
            0x06 => "TTL expired",
            0x07 => "Command not supported",
            0x08 => "Address type not supported",
            _ => "Unknown error",
        };
        return Err(VelocityError::Message(format!(
            "SOCKS5 connection to {target_host}:{target_port} failed: {msg}"
        )));
    }
    match hdr[3] {
        0x01 => {
            let mut skip = [0u8; 6];
            stream.read_exact(&mut skip).await?;
        }
        0x03 => {
            let mut len = [0u8; 1];
            stream.read_exact(&mut len).await?;
            let mut skip = vec![0u8; len[0] as usize + 2];
            stream.read_exact(&mut skip).await?;
        }
        0x04 => {
            let mut skip = [0u8; 18];
            stream.read_exact(&mut skip).await?;
        }
        _ => {}
    }

    Ok(Box::new(stream))
}

async fn connect_socks4_tunnel(
    device: Option<&str>,
    local_ip: Option<IpAddr>,
    target_host: &str,
    target_port: u16,
    proxy: &ProxyConfig,
) -> VResult<BoxStream> {
    let mut stream = connect_proxy_tcp(device, local_ip, proxy).await?;
    let user = proxy.username.as_deref().unwrap_or("").as_bytes();
    let mut req = vec![0x04, 0x01];
    req.extend_from_slice(&target_port.to_be_bytes());
    match target_host.parse::<std::net::Ipv4Addr>() {
        Ok(v4) => {
            req.extend_from_slice(&v4.octets());
            req.extend_from_slice(user);
            req.push(0x00);
        }
        Err(_) => {
            req.extend_from_slice(&[0x00, 0x00, 0x00, 0x01]);
            req.extend_from_slice(user);
            req.push(0x00);
            req.extend_from_slice(target_host.as_bytes());
            req.push(0x00);
        }
    }
    stream.write_all(&req).await?;

    let mut resp = [0u8; 8];
    stream.read_exact(&mut resp).await?;
    if resp[1] != 0x5a {
        return Err(VelocityError::Message(format!(
            "SOCKS4 connection to {target_host}:{target_port} failed: status 0x{:02x}",
            resp[1]
        )));
    }
    Ok(Box::new(stream))
}

pub async fn create_proxy_connection(
    device: Option<&str>,
    local_ip: Option<IpAddr>,
    target_host: &str,
    target_port: u16,
    secure: bool,
    proxy: &ProxyConfig,
) -> VResult<BoxStream> {
    let tunnel = match proxy.proxy_type {
        ProxyType::Http | ProxyType::Https => {
            connect_http_tunnel(device, local_ip, target_host, target_port, proxy).await?
        }
        ProxyType::Socks5 => {
            connect_socks5_tunnel(device, local_ip, target_host, target_port, proxy).await?
        }
        ProxyType::Socks4 => {
            connect_socks4_tunnel(device, local_ip, target_host, target_port, proxy).await?
        }
    };
    if secure {
        wrap_tls(tunnel, target_host).await
    } else {
        Ok(tunnel)
    }
}
