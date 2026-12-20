use crate::network::classify::classify_interface;
use crate::types::{IpFamily, NetworkAddress, NetworkInterfaceInfo};
use if_addrs::{IfAddr, IfOperStatus};
use std::collections::BTreeMap;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};
use std::sync::{Arc, Mutex};
use tokio::sync::watch;
use tokio::task::JoinHandle;

fn is_link_local(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => {
            let octets = v4.octets();
            octets[0] == 169 && octets[1] == 254
        }
        IpAddr::V6(v6) => (v6.segments()[0] & 0xffc0) == 0xfe80,
    }
}

fn is_usable_ip(ip: IpAddr) -> bool {
    !ip.is_loopback() && !ip.is_unspecified() && !is_link_local(ip)
}

fn v4_subnet(ip: Ipv4Addr, mask: Ipv4Addr) -> String {
    let masked = u32::from(ip) & u32::from(mask);
    let prefix = u32::from(mask).count_ones();
    format!("{}/{prefix}", Ipv4Addr::from(masked))
}

fn v6_subnet(ip: Ipv6Addr, mask: Ipv6Addr) -> String {
    let masked = u128::from(ip) & u128::from(mask);
    let prefix = u128::from(mask).count_ones();
    format!("{}/{prefix}", Ipv6Addr::from(masked))
}

fn format_mac(mac: [u8; 6]) -> Option<String> {
    if mac == [0; 6] {
        return None;
    }
    Some(format!(
        "{:02x}:{:02x}:{:02x}:{:02x}:{:02x}:{:02x}",
        mac[0], mac[1], mac[2], mac[3], mac[4], mac[5]
    ))
}

fn oper_status_usable(status: &IfOperStatus) -> bool {
    if cfg!(windows) {
        matches!(status, IfOperStatus::Up)
    } else {
        !matches!(
            status,
            IfOperStatus::Down | IfOperStatus::NotPresent | IfOperStatus::LowerLayerDown
        )
    }
}

pub fn list_network_interfaces() -> Vec<NetworkInterfaceInfo> {
    let Ok(ifaces) = if_addrs::get_if_addrs() else {
        return Vec::new();
    };

    struct Accum {
        addresses: Vec<NetworkAddress>,
        mac: Option<String>,
    }

    let mut grouped: BTreeMap<String, Accum> = BTreeMap::new();

    for iface in ifaces {
        if iface.is_loopback() || !oper_status_usable(&iface.oper_status) {
            continue;
        }
        let ip = iface.ip();
        if !is_usable_ip(ip) {
            continue;
        }
        let net_addr = match &iface.addr {
            IfAddr::V4(v4) => NetworkAddress {
                address: v4.ip.to_string(),
                family: IpFamily::V4,
                netmask: Some(v4.netmask.to_string()),
                subnet: Some(v4_subnet(v4.ip, v4.netmask)),
            },
            IfAddr::V6(v6) => NetworkAddress {
                address: v6.ip.to_string(),
                family: IpFamily::V6,
                netmask: Some(v6.netmask.to_string()),
                subnet: Some(v6_subnet(v6.ip, v6.netmask)),
            },
        };

        let mac = iface.mac_addr.and_then(|m| format_mac(m.octets()));
        let entry = grouped.entry(iface.name.clone()).or_insert_with(|| Accum {
            addresses: Vec::new(),
            mac: None,
        });
        if entry.mac.is_none() {
            entry.mac = mac;
        }
        if !entry
            .addresses
            .iter()
            .any(|a| a.address == net_addr.address)
        {
            entry.addresses.push(net_addr);
        }
    }

    let mut list: Vec<NetworkInterfaceInfo> = grouped
        .into_iter()
        .filter_map(|(name, mut acc)| {
            if acc.addresses.is_empty() {
                return None;
            }
            acc.addresses.sort_by_key(|a| match a.family {
                IpFamily::V4 => 0,
                IpFamily::V6 => 1,
            });
            let kind = classify_interface(&name);
            Some(NetworkInterfaceInfo {
                id: name.clone(),
                device: name.clone(),
                display_name: name,
                addresses: acc.addresses,
                kind,
                mac: acc.mac,
            })
        })
        .collect();

    list.sort_by_key(|a| a.display_name.to_lowercase());
    list
}

pub fn interfaces_signature(interfaces: &[NetworkInterfaceInfo]) -> String {
    serde_json::to_string(interfaces).unwrap_or_default()
}

pub type ChangeCallback = Arc<dyn Fn(Vec<NetworkInterfaceInfo>) + Send + Sync>;

pub struct NetworkMonitor {
    current: Arc<Mutex<Vec<NetworkInterfaceInfo>>>,
    tx: watch::Sender<Vec<NetworkInterfaceInfo>>,
    handle: Mutex<Option<JoinHandle<()>>>,
}

impl NetworkMonitor {
    pub fn start(on_change: ChangeCallback) -> Arc<Self> {
        let initial = list_network_interfaces();
        let (tx, _rx) = watch::channel(initial.clone());
        let current = Arc::new(Mutex::new(initial.clone()));
        let monitor = Arc::new(Self {
            current: current.clone(),
            tx,
            handle: Mutex::new(None),
        });

        let mon_weak = Arc::downgrade(&monitor);
        let handle = crate::runtime::spawn(async move {
            let mut last_sig = interfaces_signature(&initial);
            let mut interval = tokio::time::interval(std::time::Duration::from_secs(1));
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                interval.tick().await;
                let Some(mon) = mon_weak.upgrade() else {
                    break;
                };
                let next = crate::runtime::spawn_blocking(list_network_interfaces)
                    .await
                    .unwrap_or_default();
                let next_sig = interfaces_signature(&next);
                if next_sig != last_sig {
                    last_sig = next_sig;
                    if let Ok(mut guard) = mon.current.lock() {
                        *guard = next.clone();
                    }
                    let _ = mon.tx.send(next.clone());
                    on_change(next);
                }
            }
        });

        if let Ok(mut g) = monitor.handle.lock() {
            *g = Some(handle);
        }
        monitor
    }

    pub fn list(&self) -> Vec<NetworkInterfaceInfo> {
        self.current
            .lock()
            .map(|g| g.clone())
            .unwrap_or_default()
    }

    pub fn refresh(&self) -> Vec<NetworkInterfaceInfo> {
        let next = list_network_interfaces();
        if let Ok(mut g) = self.current.lock() {
            *g = next.clone();
        }
        let _ = self.tx.send(next.clone());
        next
    }

    pub fn get(&self, id: &str) -> Option<NetworkInterfaceInfo> {
        self.current
            .lock()
            .ok()
            .and_then(|g| g.iter().find(|i| i.id == id).cloned())
    }

    pub fn subscribe(&self) -> watch::Receiver<Vec<NetworkInterfaceInfo>> {
        self.tx.subscribe()
    }

    pub fn stop(&self) {
        if let Ok(mut g) = self.handle.lock()
            && let Some(h) = g.take()
        {
            h.abort();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn filters_loopback_and_link_local() {
        assert!(!is_usable_ip(IpAddr::V4(Ipv4Addr::LOCALHOST)));
        assert!(!is_usable_ip(IpAddr::V4(Ipv4Addr::new(169, 254, 12, 3))));
        assert!(is_usable_ip(IpAddr::V4(Ipv4Addr::new(192, 168, 1, 50))));
        assert!(!is_usable_ip(IpAddr::V6("fe80::1".parse().unwrap())));
        assert!(is_usable_ip(IpAddr::V6("2001:db8::1".parse().unwrap())));
    }

    #[test]
    fn formats_subnets_and_mac() {
        assert_eq!(
            v4_subnet(Ipv4Addr::new(192, 168, 1, 42), Ipv4Addr::new(255, 255, 255, 0)),
            "192.168.1.0/24"
        );
        assert_eq!(format_mac([0; 6]), None);
        assert_eq!(
            format_mac([0xaa, 0xbb, 0xcc, 0x01, 0x02, 0x03]).as_deref(),
            Some("aa:bb:cc:01:02:03")
        );
    }
}
