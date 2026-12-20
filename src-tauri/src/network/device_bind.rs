use crate::error::{VResult, VelocityError};
use crate::network::routes::NetworkRoute;
use crate::types::IpFamily;
use socket2::{Domain, Protocol, SockAddr, Socket, Type};
use std::net::{IpAddr, SocketAddr};
use std::sync::OnceLock;
use tokio::net::{TcpSocket, TcpStream};

#[cfg(windows)]
fn bind_socket_to_windows_adapter(raw_sock: usize, device: &str, family: IpFamily) -> VResult<()> {
    use std::os::windows::ffi::OsStrExt;
    use windows_sys::Win32::NetworkManagement::IpHelper::{
        ConvertInterfaceAliasToLuid, ConvertInterfaceLuidToIndex,
    };
    use windows_sys::Win32::NetworkManagement::Ndis::NET_LUID_LH;
    use windows_sys::Win32::Networking::WinSock::{
        IP_UNICAST_IF, IPPROTO_IP, IPPROTO_IPV6, IPV6_UNICAST_IF, SOCKET, WSAGetLastError,
        setsockopt,
    };

    let wide: Vec<u16> = std::ffi::OsStr::new(device)
        .encode_wide()
        .chain(std::iter::once(0))
        .collect();
    let mut luid = NET_LUID_LH { Value: 0 };
    let mut if_index: u32 = 0;

    // SAFETY: `wide` is null-terminated UTF-16 and `luid`/`if_index` are stack-allocated out params.
    unsafe {
        let s1 = ConvertInterfaceAliasToLuid(wide.as_ptr(), &mut luid);
        if s1 != 0 {
            return Err(VelocityError::Message(format!(
                "Couldn't resolve adapter {device} (Windows {s1})"
            )));
        }
        let s2 = ConvertInterfaceLuidToIndex(&luid, &mut if_index);
        if s2 != 0 {
            return Err(VelocityError::Message(format!(
                "Couldn't resolve adapter index {device} (Windows {s2})"
            )));
        }

        let (level, optname, optval_bytes) = match family {
            IpFamily::V4 => (IPPROTO_IP, IP_UNICAST_IF, if_index.to_be_bytes()),
            IpFamily::V6 => (IPPROTO_IPV6, IPV6_UNICAST_IF, if_index.to_ne_bytes()),
        };

        let rc = setsockopt(
            raw_sock as SOCKET,
            level,
            optname,
            optval_bytes.as_ptr(),
            optval_bytes.len() as i32,
        );
        if rc != 0 {
            let err = WSAGetLastError();
            return Err(VelocityError::Message(format!(
                "Couldn't bind a socket to {device} (WSA {err})"
            )));
        }
    }
    Ok(())
}

#[cfg(target_os = "linux")]
fn bind_socket_to_linux_device(sock: &Socket, device: &str) -> VResult<()> {
    sock.bind_device(Some(device.as_bytes())).map_err(|e| {
        VelocityError::Message(format!("Couldn't bind a socket to {device}: {e}"))
    })
}

pub fn device_binding_supported() -> bool {
    static SUPPORTED: OnceLock<bool> = OnceLock::new();
    *SUPPORTED.get_or_init(|| {
        #[cfg(windows)]
        {
            if let Ok(ifaces) = if_addrs::get_if_addrs()
                && let Some(lo) = ifaces.iter().find(|i| i.ip().is_loopback() && i.ip().is_ipv4())
                && let Ok(sock) = Socket::new(Domain::IPV4, Type::STREAM, Some(Protocol::TCP))
            {
                use std::os::windows::io::AsRawSocket;
                return bind_socket_to_windows_adapter(
                    sock.as_raw_socket() as usize,
                    &lo.name,
                    IpFamily::V4,
                )
                .is_ok();
            }
            false
        }
        #[cfg(target_os = "linux")]
        {
            if let Ok(sock) = Socket::new(Domain::IPV4, Type::STREAM, Some(Protocol::TCP)) {
                return bind_socket_to_linux_device(&sock, "lo").is_ok();
            }
            false
        }
        #[cfg(not(any(windows, target_os = "linux")))]
        {
            true
        }
    })
}

pub async fn connect_bound_tcp(
    device: Option<&str>,
    local_ip: Option<IpAddr>,
    remote: SocketAddr,
) -> VResult<TcpStream> {
    if remote.ip().is_loopback() {
        let sock = if remote.is_ipv6() {
            TcpSocket::new_v6()?
        } else {
            TcpSocket::new_v4()?
        };
        if let Some(ip) = local_ip
            && ip.is_ipv4() == remote.is_ipv4()
        {
            let _ = sock.bind(SocketAddr::new(ip, 0));
        }
        return Ok(sock.connect(remote).await?);
    }

    let family = if remote.is_ipv6() {
        IpFamily::V6
    } else {
        IpFamily::V4
    };
    let domain = match family {
        IpFamily::V4 => Domain::IPV4,
        IpFamily::V6 => Domain::IPV6,
    };

    let sock = Socket::new(domain, Type::STREAM, Some(Protocol::TCP))?;
    sock.set_nonblocking(true)?;

    if device_binding_supported()
        && let Some(dev) = device
    {
        #[cfg(windows)]
        {
            use std::os::windows::io::AsRawSocket;
            bind_socket_to_windows_adapter(sock.as_raw_socket() as usize, dev, family)?;
        }
        #[cfg(target_os = "linux")]
        {
            bind_socket_to_linux_device(&sock, dev)?;
        }
    }

    if let Some(ip) = local_ip
        && ip.is_ipv4() == remote.is_ipv4()
    {
        sock.bind(&SockAddr::from(SocketAddr::new(ip, 0)))?;
    }

    #[cfg(windows)]
    let tokio_sock = {
        use std::os::windows::io::{FromRawSocket, IntoRawSocket};
        // SAFETY: `sock` is a valid non-blocking overlapped socket exclusively owned here.
        unsafe { TcpSocket::from_raw_socket(sock.into_raw_socket()) }
    };
    #[cfg(unix)]
    let tokio_sock = {
        use std::os::unix::io::{FromRawFd, IntoRawFd};
        // SAFETY: `sock` is a valid non-blocking socket fd exclusively owned here.
        unsafe { TcpSocket::from_raw_fd(sock.into_raw_fd()) }
    };

    Ok(tokio_sock.connect(remote).await?)
}

pub async fn connect_route(route: &NetworkRoute, port: u16) -> VResult<TcpStream> {
    let remote = SocketAddr::new(route.remote_address, port);
    connect_bound_tcp(Some(&route.device), Some(route.local_address), remote).await
}
