use crate::error::{VResult, VelocityError};
use crate::network::device_bind::connect_route;
use crate::network::proxy_tunnel::{BoxStream, create_proxy_connection, wrap_tls};
use crate::types::{IpFamily, NetworkInterfaceInfo, ProxyConfig};
use bytes::Bytes;
use futures::stream::{FuturesUnordered, StreamExt};
use http_body_util::Empty;
use hyper::body::Incoming;
use hyper::client::conn::http1;
use hyper::{Request, Response};
use hyper_util::rt::TokioIo;
use std::collections::HashMap;
use std::net::IpAddr;
use std::sync::{Mutex, OnceLock};
use std::time::Duration;
use tokio::sync::Mutex as AsyncMutex;
use url::Url;

const ATTEMPT_DELAY_MS: u64 = 250;

#[derive(Debug, Clone)]
pub struct NetworkRoute {
    pub device: String,
    pub local_address: IpAddr,
    pub remote_address: IpAddr,
    pub family: IpFamily,
}

#[derive(Debug, Clone, Copy)]
pub struct RemoteAddress {
    pub address: IpAddr,
    pub family: IpFamily,
}

pub fn target_host(url: &Url) -> String {
    url.host_str()
        .unwrap_or("")
        .trim_start_matches('[')
        .trim_end_matches(']')
        .to_string()
}

pub async fn resolve_target(host: &str, timeout_ms: u64) -> VResult<Vec<RemoteAddress>> {
    if let Ok(ip) = host.parse::<IpAddr>() {
        let family = if ip.is_ipv6() {
            IpFamily::V6
        } else {
            IpFamily::V4
        };
        return Ok(vec![RemoteAddress {
            address: ip,
            family,
        }]);
    }
    let res = tokio::time::timeout(
        Duration::from_millis(timeout_ms),
        tokio::net::lookup_host((host, 0)),
    )
    .await
    .map_err(|_| VelocityError::Message("Could not resolve the download host in time".into()))?
    .map_err(|e| VelocityError::Message(format!("ENOTFOUND: {e}")))?;

    Ok(res
        .map(|sa| {
            let ip = sa.ip();
            RemoteAddress {
                address: ip,
                family: if ip.is_ipv6() {
                    IpFamily::V6
                } else {
                    IpFamily::V4
                },
            }
        })
        .collect())
}

pub fn routes_for(iface: &NetworkInterfaceInfo, remote_addrs: &[RemoteAddress]) -> Vec<NetworkRoute> {
    let mut out = Vec::new();
    for remote in remote_addrs {
        for local in &iface.addresses {
            if local.family == remote.family
                && let Ok(local_ip) = local.address.parse::<IpAddr>()
            {
                out.push(NetworkRoute {
                    device: iface.device.clone(),
                    local_address: local_ip,
                    remote_address: remote.address,
                    family: remote.family,
                });
            }
        }
    }
    out
}

pub fn compatible_interfaces(
    interfaces: &[NetworkInterfaceInfo],
    remote_addrs: &[RemoteAddress],
) -> Vec<NetworkInterfaceInfo> {
    interfaces
        .iter()
        .filter(|iface| !routes_for(iface, remote_addrs).is_empty())
        .cloned()
        .collect()
}

fn last_good_route_map() -> &'static Mutex<HashMap<String, String>> {
    static MAP: OnceLock<Mutex<HashMap<String, String>>> = OnceLock::new();
    MAP.get_or_init(|| Mutex::new(HashMap::new()))
}

fn route_key(route: &NetworkRoute) -> String {
    format!("{} {}", route.local_address, route.remote_address)
}

fn attempt_order(routes: Vec<NetworkRoute>, preferred: Option<&str>) -> Vec<NetworkRoute> {
    let mut first = None;
    let mut rest = Vec::with_capacity(routes.len());
    for r in routes {
        if first.is_none() && preferred.is_some_and(|p| route_key(&r) == p) {
            first = Some(r);
        } else {
            rest.push(r);
        }
    }
    let v4: Vec<_> = rest
        .iter()
        .filter(|r| r.family == IpFamily::V4)
        .cloned()
        .collect();
    let v6: Vec<_> = rest
        .iter()
        .filter(|r| r.family == IpFamily::V6)
        .cloned()
        .collect();
    let mut ordered = Vec::new();
    if let Some(f) = first {
        ordered.push(f);
    }
    let max_len = v4.len().max(v6.len());
    for i in 0..max_len {
        if let Some(r) = v4.get(i) {
            ordered.push(r.clone());
        }
        if let Some(r) = v6.get(i) {
            ordered.push(r.clone());
        }
    }
    ordered
}

pub async fn connect_through(
    iface: &NetworkInterfaceInfo,
    host: &str,
    port: u16,
    tls: bool,
    timeout_ms: u64,
    proxy: Option<&ProxyConfig>,
) -> VResult<BoxStream> {
    if let Some(px) = proxy
        && px.enabled
    {
        if px.host.trim().is_empty() {
            return Err(VelocityError::Message(
                "Proxy is enabled but no proxy host is configured".into(),
            ));
        }
        if px.port == 0 {
            return Err(VelocityError::Message(format!(
                "Invalid proxy port: {}",
                px.port
            )));
        }
        let prefer_v6 = px.host.contains(':');
        let local_ip = iface
            .addresses
            .iter()
            .find(|a| (a.family == IpFamily::V6) == prefer_v6)
            .or_else(|| iface.addresses.first())
            .and_then(|a| a.address.parse::<IpAddr>().ok());
        return tokio::time::timeout(
            Duration::from_millis(timeout_ms),
            create_proxy_connection(Some(&iface.device), local_ip, host, port, tls, px),
        )
        .await
        .map_err(|_| {
            VelocityError::Message("Connection stalled: proxy connection timed out".into())
        })?;
    }

    let remote_addrs = resolve_target(host, timeout_ms).await?;
    let found = routes_for(iface, &remote_addrs);
    if found.is_empty() {
        return Err(VelocityError::Message(format!(
            "No selected network has an address compatible with {host}"
        )));
    }
    let memory = format!("{} {host}:{port}", iface.id);
    let preferred = last_good_route_map().lock().ok().and_then(|m| m.get(&memory).cloned());
    let routes = attempt_order(found, preferred.as_deref());

    let connect_fut = async {
        type RouteFut = std::pin::Pin<
            Box<dyn std::future::Future<Output = VResult<(usize, String, BoxStream)>> + Send>,
        >;
        let spawn_attempt = |idx: usize, route: NetworkRoute| -> RouteFut {
            let host_owned = host.to_string();
            Box::pin(async move {
                let key = route_key(&route);
                let tcp = connect_route(&route, port).await?;
                let stream: BoxStream = if tls {
                    wrap_tls(Box::new(tcp), &host_owned).await?
                } else {
                    Box::new(tcp)
                };
                Ok((idx, key, stream))
            })
        };

        let mut futs: FuturesUnordered<RouteFut> = FuturesUnordered::new();
        let mut iter = routes.into_iter().enumerate();
        if let Some((idx, route)) = iter.next() {
            futs.push(spawn_attempt(idx, route));
        }

        let mut last_err = VelocityError::Message("Connection failed".into());
        loop {
            tokio::select! {
                res = futs.next(), if !futs.is_empty() => {
                    match res {
                        Some(Ok((_, key, stream))) => {
                            if let Ok(mut map) = last_good_route_map().lock() {
                                map.insert(memory, key);
                            }
                            return Ok(stream);
                        }
                        Some(Err(e)) => {
                            last_err = e;
                            if let Some((idx, route)) = iter.next() {
                                futs.push(spawn_attempt(idx, route));
                            } else if futs.is_empty() {
                                return Err(last_err);
                            }
                        }
                        None => return Err(last_err),
                    }
                }
                _ = tokio::time::sleep(Duration::from_millis(ATTEMPT_DELAY_MS)), if iter.len() > 0 => {
                    if let Some((idx, route)) = iter.next() {
                        futs.push(spawn_attempt(idx, route));
                    }
                }
            }
        }
    };

    tokio::time::timeout(Duration::from_millis(timeout_ms), connect_fut)
        .await
        .map_err(|_| VelocityError::Message("Connection stalled: could not connect".into()))?
}

struct PooledSender {
    origin: String,
    sender: http1::SendRequest<Empty<Bytes>>,
}

pub struct StreamConnection {
    network_id: String,
    timeout_ms: u64,
    connect_timeout_ms: u64,
    pooled: AsyncMutex<Option<PooledSender>>,
}

impl StreamConnection {
    pub fn new(network_id: String, timeout_ms: u64, connect_timeout_ms: u64) -> Self {
        Self {
            network_id,
            timeout_ms,
            connect_timeout_ms,
            pooled: AsyncMutex::new(None),
        }
    }

    pub async fn reconnect(&self) {
        *self.pooled.lock().await = None;
    }

    pub async fn request(
        &self,
        iface: Option<&NetworkInterfaceInfo>,
        proxy: Option<&ProxyConfig>,
        url: &Url,
        headers: &HashMap<String, String>,
    ) -> VResult<(Response<Incoming>, bool)> {
        let Some(iface) = iface else {
            return Err(VelocityError::Message("The network is not connected".into()));
        };
        let tls = url.scheme().eq_ignore_ascii_case("https");
        let host = target_host(url);
        let port = url.port_or_known_default().unwrap_or(if tls { 443 } else { 80 });
        let origin = format!("{}://{host}:{port}", url.scheme());
        let path_and_query = match url.query() {
            Some(q) => format!("{}?{q}", url.path()),
            None => url.path().to_string(),
        };

        let mut reused = false;
        let mut sender = {
            let mut guard = self.pooled.lock().await;
            if let Some(p) = guard.take()
                && p.origin == origin
                && p.sender.is_ready()
            {
                reused = true;
                Some(p.sender)
            } else {
                None
            }
        };

        if sender.is_none() {
            let stream = connect_through(
                iface,
                &host,
                port,
                tls,
                self.connect_timeout_ms.min(self.timeout_ms),
                proxy,
            )
            .await?;
            let (s, conn) = http1::handshake(TokioIo::new(stream))
                .await
                .map_err(|e| VelocityError::Message(format!("HTTP handshake failed: {e}")))?;
            crate::runtime::spawn(async move {
                let _ = conn.await;
            });
            sender = Some(s);
        }

        let mut s = sender.unwrap();
        let host_header = if (tls && port == 443) || (!tls && port == 80) {
            url.host_str().unwrap_or(&host).to_string()
        } else {
            format!("{}:{port}", url.host_str().unwrap_or(&host))
        };

        let mut builder = Request::builder()
            .method("GET")
            .uri(if path_and_query.is_empty() { "/" } else { &path_and_query })
            .header("Host", host_header);
        for (k, v) in headers {
            builder = builder.header(k.as_str(), v.as_str());
        }
        let req = builder
            .body(Empty::<Bytes>::new())
            .map_err(|e| VelocityError::Message(format!("Failed to build request: {e}")))?;

        let resp_res = tokio::time::timeout(
            Duration::from_millis(self.timeout_ms),
            s.send_request(req),
        )
        .await;

        let resp = match resp_res {
            Ok(Ok(r)) => r,
            Ok(Err(_)) if reused => {
                // Retry once on a fresh socket if the kept-alive socket was closed by server.
                let stream = connect_through(
                    iface,
                    &host,
                    port,
                    tls,
                    self.connect_timeout_ms.min(self.timeout_ms),
                    proxy,
                )
                .await?;
                let (mut s2, conn) = http1::handshake(TokioIo::new(stream))
                    .await
                    .map_err(|e| VelocityError::Message(format!("HTTP handshake failed: {e}")))?;
                crate::runtime::spawn(async move {
                    let _ = conn.await;
                });
                let mut builder2 = Request::builder()
                    .method("GET")
                    .uri(if path_and_query.is_empty() { "/" } else { &path_and_query })
                    .header("Host", url.host_str().unwrap_or(&host));
                for (k, v) in headers {
                    builder2 = builder2.header(k.as_str(), v.as_str());
                }
                let req2 = builder2
                    .body(Empty::<Bytes>::new())
                    .map_err(|e| VelocityError::Message(format!("Failed to build request: {e}")))?;
                let r2 = tokio::time::timeout(
                    Duration::from_millis(self.timeout_ms),
                    s2.send_request(req2),
                )
                .await
                .map_err(|_| {
                    VelocityError::Message("Connection stalled: no response from server".into())
                })?
                .map_err(|e| VelocityError::Message(format!("HTTP request failed: {e}")))?;
                s = s2;
                reused = false;
                r2
            }
            Ok(Err(e)) => {
                return Err(VelocityError::Message(format!("HTTP request failed: {e}")));
            }
            Err(_) => {
                return Err(VelocityError::Message(
                    "Connection stalled: no response from server".into(),
                ));
            }
        };

        if s.is_ready() {
            *self.pooled.lock().await = Some(PooledSender { origin, sender: s });
        }
        Ok((resp, reused))
    }

    pub fn network_id(&self) -> &str {
        &self.network_id
    }
}
