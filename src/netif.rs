//! Сведения о машине для объявления в реестре: IPv4-адрес интерфейса и имя хоста.
//! Нужны poll_agent на устройстве (Linux); на других ОС адрес не определяется.

use std::net::Ipv4Addr;

/// IPv4-адрес сетевого интерфейса `iface` (например, «sup»). None — интерфейса
/// нет или у него нет IPv4.
#[cfg(unix)]
pub fn ipv4_of(iface: &str) -> Option<Ipv4Addr> {
    use std::ffi::CStr;

    let mut head: *mut libc::ifaddrs = std::ptr::null_mut();
    // SAFETY: getifaddrs заполняет связный список; освобождаем его freeifaddrs ниже.
    if unsafe { libc::getifaddrs(&mut head) } != 0 {
        return None;
    }
    let mut found = None;
    let mut p = head;
    while !p.is_null() {
        // SAFETY: p — элемент списка от getifaddrs, живёт до freeifaddrs.
        let ifa = unsafe { &*p };
        p = ifa.ifa_next;
        if ifa.ifa_name.is_null() || ifa.ifa_addr.is_null() {
            continue;
        }
        // SAFETY: ifa_name — C-строка с именем интерфейса.
        let name = unsafe { CStr::from_ptr(ifa.ifa_name) };
        if name.to_bytes() != iface.as_bytes() {
            continue;
        }
        // SAFETY: ifa_addr не null; семейство проверяем до приведения к sockaddr_in.
        if i32::from(unsafe { (*ifa.ifa_addr).sa_family }) != libc::AF_INET {
            continue;
        }
        let sin = unsafe { &*(ifa.ifa_addr as *const libc::sockaddr_in) };
        found = Some(Ipv4Addr::from(u32::from_be(sin.sin_addr.s_addr)));
        break;
    }
    // SAFETY: head получен от getifaddrs и больше не используется.
    unsafe { libc::freeifaddrs(head) };
    found
}

#[cfg(not(unix))]
pub fn ipv4_of(_iface: &str) -> Option<Ipv4Addr> {
    None
}

/// Имя хоста этой машины.
#[cfg(unix)]
pub fn hostname() -> String {
    let mut buf = [0u8; 256];
    // SAFETY: передаём свой буфер и его длину.
    let rc = unsafe { libc::gethostname(buf.as_mut_ptr() as *mut libc::c_char, buf.len()) };
    if rc != 0 {
        return "unknown".to_string();
    }
    let end = buf.iter().position(|&b| b == 0).unwrap_or(buf.len());
    String::from_utf8_lossy(&buf[..end]).into_owned()
}

#[cfg(not(unix))]
pub fn hostname() -> String {
    std::env::var("COMPUTERNAME").unwrap_or_else(|_| "unknown".to_string())
}

#[cfg(all(test, target_os = "linux"))]
mod tests {
    use super::*;

    #[test]
    fn loopback_and_hostname() {
        assert_eq!(ipv4_of("lo"), Some(Ipv4Addr::LOCALHOST));
        assert_eq!(ipv4_of("нет-такого-интерфейса"), None);
        assert!(!hostname().is_empty());
    }
}
