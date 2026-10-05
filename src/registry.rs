//! Реестр агрегаторов — `poll_registry` (агрегатор второго типа, 10.1.0.1:3492).
//!
//!   poll_agent ──announce (раз в ANNOUNCE_EVERY)──► poll_registry ◄──list── harg-monitor
//!
//! Агрегатор первого типа (poll_agent) сообщает о себе: ключ прибора (`mgakey`,
//! см. `devkey`), имя хоста и IPv4-адрес интерфейса «sup». Агрегаторы различаются
//! по ключу: сменился IP — та же строка списка. Монитор запрашивает список живых
//! агрегаторов для блока «Приборы». Транспорт — TCP, построчный JSON; одно
//! соединение — одно сообщение (на `list` — один ответ `ListReply`).

use std::collections::HashMap;
use std::io::{self, BufRead, BufReader, Write};
use std::net::{IpAddr, SocketAddr, TcpStream, ToSocketAddrs};
use std::sync::Mutex;
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};

/// Адрес реестра по умолчанию (агенты шлют сюда, монитор спрашивает отсюда).
pub const DEFAULT_REGISTRY: &str = "10.1.0.1:3492";
/// Как часто агент сообщает о себе.
pub const ANNOUNCE_EVERY: Duration = Duration::from_secs(10);
/// Агрегатор пропадает из списка, если не объявлялся дольше этого (3 пропуска).
pub const EXPIRE: Duration = Duration::from_secs(35);
/// Таймаут подключения и обмена с реестром.
const IO_TIMEOUT: Duration = Duration::from_secs(3);

/// Сообщение реестру.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
#[serde(tag = "msg", rename_all = "snake_case")]
pub enum RegistryMsg {
    /// Агрегатор о себе: ключ прибора, имя хоста и IP интерфейса «sup».
    Announce { key: String, host: String, ip: String },
    /// Монитор: прислать список живых агрегаторов.
    List,
}

/// Строка списка: агрегатор первого типа.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
pub struct AgentInfo {
    /// Ключ прибора (`mgakey`) — постоянный идентификатор.
    pub key: String,
    pub ip: String,
    pub host: String,
}

/// Ответ на `List`.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
pub struct ListReply {
    pub agents: Vec<AgentInfo>,
}

// ─────────────────────────── клиенты (агент, монитор) ───────────────────────────

fn connect(registry: &str) -> io::Result<TcpStream> {
    let addr: SocketAddr = registry
        .to_socket_addrs()?
        .next()
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "пустой адрес реестра"))?;
    let s = TcpStream::connect_timeout(&addr, IO_TIMEOUT)?;
    s.set_read_timeout(Some(IO_TIMEOUT))?;
    s.set_write_timeout(Some(IO_TIMEOUT))?;
    Ok(s)
}

fn send(stream: &mut TcpStream, msg: &RegistryMsg) -> io::Result<()> {
    let mut line = serde_json::to_string(msg).unwrap_or_default();
    line.push('\n');
    stream.write_all(line.as_bytes())
}

/// Агент: сообщить реестру о себе.
pub fn announce(registry: &str, key: &str, host: &str, ip: &str) -> io::Result<()> {
    let mut s = connect(registry)?;
    send(
        &mut s,
        &RegistryMsg::Announce {
            key: key.to_string(),
            host: host.to_string(),
            ip: ip.to_string(),
        },
    )
}

/// Монитор: запросить список живых агрегаторов.
pub fn fetch_list(registry: &str) -> io::Result<Vec<AgentInfo>> {
    let mut s = connect(registry)?;
    send(&mut s, &RegistryMsg::List)?;
    let mut line = String::new();
    BufReader::new(s).read_line(&mut line)?;
    serde_json::from_str::<ListReply>(line.trim())
        .map(|r| r.agents)
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))
}

// ─────────────────────────── сам реестр ───────────────────────────

struct Entry {
    ip: String,
    host: String,
    seen: Instant,
}

/// Таблица агрегаторов: ключ прибора → (IP, имя, когда последний раз объявлялся).
#[derive(Default)]
pub struct Directory {
    agents: HashMap<String, Entry>,
}

impl Directory {
    /// Агрегатор объявился. true — новый или сменил IP/имя (стоит записать в журнал).
    pub fn announce(&mut self, key: String, host: String, ip: String, now: Instant) -> bool {
        let changed = self
            .agents
            .get(&key)
            .map_or(true, |e| e.ip != ip || e.host != host);
        self.agents.insert(key, Entry { ip, host, seen: now });
        changed
    }

    /// Живые агрегаторы (объявлялись не раньше `EXPIRE` назад), по возрастанию IP.
    /// Пропавшие заодно удаляются.
    pub fn list(&mut self, now: Instant) -> Vec<AgentInfo> {
        self.agents
            .retain(|_, e| now.saturating_duration_since(e.seen) < EXPIRE);
        let mut out: Vec<AgentInfo> = self
            .agents
            .iter()
            .map(|(key, e)| AgentInfo {
                key: key.clone(),
                ip: e.ip.clone(),
                host: e.host.clone(),
            })
            .collect();
        // По числовому IP (10.1.0.5 раньше 10.1.0.102); не-IP — в конце; дальше по ключу.
        out.sort_by_key(|a| {
            (
                a.ip.parse::<IpAddr>().map_err(|_| a.ip.clone()),
                a.key.clone(),
            )
        });
        out
    }
}

/// Обслужить одно соединение реестра: прочитать сообщение, на `List` — ответить.
pub fn serve_conn(stream: TcpStream, dir: &Mutex<Directory>) -> io::Result<()> {
    stream.set_read_timeout(Some(IO_TIMEOUT))?;
    stream.set_write_timeout(Some(IO_TIMEOUT))?;
    let peer = stream
        .peer_addr()
        .map(|a| a.to_string())
        .unwrap_or_else(|_| "?".into());
    let mut reader = BufReader::new(stream);
    let mut line = String::new();
    reader.read_line(&mut line)?;
    let msg = serde_json::from_str::<RegistryMsg>(line.trim())
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
    match msg {
        RegistryMsg::Announce { key, host, ip } => {
            let changed = dir
                .lock()
                .unwrap()
                .announce(key.clone(), host.clone(), ip.clone(), Instant::now());
            if changed {
                eprintln!("реестр: агрегатор {host} {ip}, ключ {key} (от {peer})");
            }
        }
        RegistryMsg::List => {
            let agents = dir.lock().unwrap().list(Instant::now());
            let mut reply = serde_json::to_string(&ListReply { agents }).unwrap_or_default();
            reply.push('\n');
            reader.get_mut().write_all(reply.as_bytes())?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::TcpListener;
    use std::sync::Arc;

    fn info(key: &str, ip: &str, host: &str) -> AgentInfo {
        AgentInfo {
            key: key.into(),
            ip: ip.into(),
            host: host.into(),
        }
    }

    #[test]
    fn directory_keys_sorts_and_expires() {
        let t0 = Instant::now();
        let mut d = Directory::default();
        assert!(d.announce("KB".into(), "dev-b".into(), "10.1.0.102".into(), t0));
        assert!(d.announce("KA".into(), "dev-a".into(), "10.1.0.5".into(), t0));
        assert!(!d.announce("KA".into(), "dev-a".into(), "10.1.0.5".into(), t0), "повтор — не новость");
        // Тот же прибор (ключ) с новым IP — та же строка, а не вторая.
        assert!(d.announce("KA".into(), "dev-a".into(), "10.1.0.7".into(), t0));
        assert_eq!(
            d.list(t0),
            vec![info("KA", "10.1.0.7", "dev-a"), info("KB", "10.1.0.102", "dev-b")]
        );

        // dev-b больше не объявлялся — через EXPIRE его нет, dev-a подтвердился.
        let t1 = t0 + EXPIRE;
        d.announce("KA".into(), "dev-a".into(), "10.1.0.7".into(), t1);
        assert_eq!(d.list(t1), vec![info("KA", "10.1.0.7", "dev-a")]);
    }

    #[test]
    fn messages_json() {
        let a = RegistryMsg::Announce {
            key: "7KQ2M9XH4TB0WRZE".into(),
            host: "mga-1".into(),
            ip: "10.1.0.5".into(),
        };
        let line = serde_json::to_string(&a).unwrap();
        assert_eq!(
            line,
            r#"{"msg":"announce","key":"7KQ2M9XH4TB0WRZE","host":"mga-1","ip":"10.1.0.5"}"#
        );
        assert_eq!(serde_json::from_str::<RegistryMsg>(&line).unwrap(), a);
        assert_eq!(serde_json::to_string(&RegistryMsg::List).unwrap(), r#"{"msg":"list"}"#);
    }

    /// Весь путь по сети: агент объявился, монитор получил список.
    #[test]
    fn announce_then_list_over_tcp() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let dir = Arc::new(Mutex::new(Directory::default()));
        let d = dir.clone();
        // Сервер обслуживает соединения по очереди: объявление учтено раньше,
        // чем обработан запрос списка.
        let server = std::thread::spawn(move || {
            for conn in listener.incoming().take(2) {
                serve_conn(conn.unwrap(), &d).unwrap();
            }
        });
        announce(&addr, "7KQ2M9XH4TB0WRZE", "mga-1", "10.1.0.5").unwrap();
        let list = fetch_list(&addr).unwrap();
        server.join().unwrap();
        assert_eq!(list, vec![info("7KQ2M9XH4TB0WRZE", "10.1.0.5", "mga-1")]);
    }
}
