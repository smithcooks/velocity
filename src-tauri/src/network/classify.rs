use crate::types::NetworkInterfaceKind;

pub fn classify_interface(name: &str) -> NetworkInterfaceKind {
    let lower = name.to_ascii_lowercase();
    if lower.contains("wi-fi")
        || lower.contains("wifi")
        || lower.contains("wireless")
        || lower.contains("wlan")
        || lower.contains("802.11")
        || lower.contains("airport")
    {
        return NetworkInterfaceKind::Wifi;
    }
    if lower.contains("rndis")
        || lower.contains("remote ndis")
        || lower.contains("tether")
        || lower.contains("apple mobile device")
        || lower.contains("iphone")
        || lower.contains("ipad")
        || lower.contains("usb")
    {
        return NetworkInterfaceKind::Usb;
    }
    if lower.contains("bridge") {
        return NetworkInterfaceKind::Bridge;
    }
    if lower.contains("ethernet") || lower.contains("lan") {
        return NetworkInterfaceKind::Ethernet;
    }
    NetworkInterfaceKind::Other
}
