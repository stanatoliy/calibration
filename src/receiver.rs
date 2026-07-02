use std::collections::HashMap;
use std::io::{Read, Write};
use std::net::{TcpStream, ToSocketAddrs};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{self, Receiver, Sender};
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use eframe::egui::Context;
use rusqlite::Connection;

use broadcast_monitor::db;
use broadcast_monitor::proto::{EventMeta, Request, Response};

use crate::data::{DataStore, Sample};

/// Перерисовка GUI не чаще ~5 кадров/сек.
const REPAINT: Duration = Duration::from_millis(200);

/// Режим подключения. Порт подставляется автоматически и пользователю не виден.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Mode {
    /// Прямое подключение к mgaSerial — только «сырой» поток (порт 3490).
    Direct,
    /// Через poll_agent — поток + протокол Events/Get (порт 3491).
    Agent,
}

impl Mode {
    fn port(self) -> u16 {
        match self {
            Mode::Direct => 3490,
            Mode::Agent => 3491,
        }
    }
}

/// Команда от GUI к соединению агента.
enum Command {
    GetEvent(i64),
    RefreshEvents,
}

/// Состояние сервера для GUI (читается из панели).
#[derive(Clone)]
pub struct ServerState {
    pub mode: Mode,
    pub connected: bool,
    /// Список событий (для режима агента); для прямого пуст.
    pub events: Vec<EventMeta>,
    /// event_id текущего (стримящегося) замера.
    pub live_event: Option<i64>,
    /// Момент последних принятых данных (отсчёт/чанк, включая прогрев) — для
    /// индикатора online/wait. None — данных ещё не было.
    pub last_data: Option<Instant>,
}

struct ConnHandle {
    shutdown: Arc<AtomicBool>,
    cmd_tx: Sender<Command>,
    _handle: JoinHandle<()>,
}

/// Менеджер подключений (несколько серверов, режимы агент/прямой).
pub struct Manager {
    store: Arc<Mutex<DataStore>>,
    states: Arc<Mutex<HashMap<String, ServerState>>>,
    cal: Arc<Mutex<Connection>>,
    ctx: Context,
    conns: Mutex<HashMap<String, ConnHandle>>,
}

impl Manager {
    pub fn new(
        store: Arc<Mutex<DataStore>>,
        cal: Arc<Mutex<Connection>>,
        ctx: Context,
    ) -> Arc<Self> {
        Arc::new(Self {
            store,
            states: Arc::new(Mutex::new(HashMap::new())),
            cal,
            ctx,
            conns: Mutex::new(HashMap::new()),
        })
    }

    /// Подключиться к серверу `ip` в режиме `mode` (порт по режиму).
    pub fn connect(&self, ip: &str, mode: Mode) {
        let ip = ip.to_string();
        let Ok(mut conns) = self.conns.lock() else {
            return;
        };
        if conns.contains_key(&ip) {
            return;
        }

        self.states.lock().unwrap().insert(
            ip.clone(),
            ServerState {
                mode,
                connected: false,
                events: Vec::new(),
                live_event: None,
                last_data: None,
            },
        );

        let shutdown = Arc::new(AtomicBool::new(false));
        let (cmd_tx, cmd_rx) = mpsc::channel();

        let addr = format!("{ip}:{}", mode.port());
        let source = ip.clone();
        let store = self.store.clone();
        let states = self.states.clone();
        let cal = self.cal.clone();
        let ctx = self.ctx.clone();
        let sd = shutdown.clone();
        let handle = std::thread::spawn(move || {
            run_connection(addr, mode, source, store, states, cal, ctx, sd, cmd_rx);
        });

        conns.insert(
            ip,
            ConnHandle {
                shutdown,
                cmd_tx,
                _handle: handle,
            },
        );
    }

    pub fn disconnect(&self, ip: &str) {
        if let Ok(mut conns) = self.conns.lock() {
            if let Some(c) = conns.remove(ip) {
                c.shutdown.store(true, Ordering::Relaxed);
            }
        }
        self.states.lock().unwrap().remove(ip);
        self.ctx.request_repaint();
    }

    pub fn toggle(&self, ip: &str, mode: Mode) {
        if self.is_active(ip) {
            self.disconnect(ip);
        } else {
            self.connect(ip, mode);
        }
    }

    pub fn is_active(&self, ip: &str) -> bool {
        self.conns.lock().map(|c| c.contains_key(ip)).unwrap_or(false)
    }

    pub fn is_connected(&self, ip: &str) -> bool {
        self.states
            .lock()
            .ok()
            .and_then(|s| s.get(ip).map(|st| st.connected))
            .unwrap_or(false)
    }

    /// Снимок состояния сервера для GUI.
    pub fn server_state(&self, ip: &str) -> Option<ServerState> {
        self.states.lock().ok().and_then(|s| s.get(ip).cloned())
    }

    /// IP всех включённых серверов (отсортированы).
    pub fn active_addrs(&self) -> Vec<String> {
        let mut v: Vec<String> = self
            .conns
            .lock()
            .map(|c| c.keys().cloned().collect())
            .unwrap_or_default();
        v.sort();
        v
    }

    /// Запросить загрузку исторического замера (очистить цикл и послать Get).
    pub fn request_event(&self, ip: &str, event_id: i64) {
        let started = self
            .server_state(ip)
            .and_then(|st| {
                st.events
                    .iter()
                    .find(|e| e.event_id == event_id)
                    .map(|e| e.time.clone())
            })
            .unwrap_or_default();
        self.store.lock().unwrap().begin_load(ip, event_id, started);
        if let Ok(conns) = self.conns.lock() {
            if let Some(c) = conns.get(ip) {
                let _ = c.cmd_tx.send(Command::GetEvent(event_id));
            }
        }
    }

    /// Обновить список событий у агента.
    pub fn refresh_events(&self, ip: &str) {
        if let Ok(conns) = self.conns.lock() {
            if let Some(c) = conns.get(ip) {
                let _ = c.cmd_tx.send(Command::RefreshEvents);
            }
        }
    }

    pub fn shutdown_all(&self) {
        if let Ok(mut conns) = self.conns.lock() {
            for (_, c) in conns.drain() {
                c.shutdown.store(true, Ordering::Relaxed);
            }
        }
    }
}

// ─────────────────────────── Поток соединения ───────────────────────────

#[allow(clippy::too_many_arguments)]
fn run_connection(
    addr: String,
    mode: Mode,
    source: String,
    store: Arc<Mutex<DataStore>>,
    states: Arc<Mutex<HashMap<String, ServerState>>>,
    cal: Arc<Mutex<Connection>>,
    ctx: Context,
    shutdown: Arc<AtomicBool>,
    cmd_rx: Receiver<Command>,
) {
    // event_id предыдущего «живого» замера — для записи завершённого при смене.
    let mut last_live: Option<i64> = None;

    while !shutdown.load(Ordering::Relaxed) {
        match connect_tcp(&addr) {
            Ok(stream) => {
                set_connected(&states, &source, true);
                ctx.request_repaint();
                read_loop(
                    stream, mode, &source, &store, &states, &cal, &ctx, &shutdown, &cmd_rx,
                    &mut last_live,
                );
                set_connected(&states, &source, false);
                ctx.request_repaint();
            }
            Err(e) => eprintln!("Не удалось подключиться к {addr}: {e}"),
        }
        sleep_interruptible(Duration::from_secs(2), &shutdown);
    }
}

#[allow(clippy::too_many_arguments)]
fn read_loop(
    mut stream: TcpStream,
    mode: Mode,
    source: &str,
    store: &Arc<Mutex<DataStore>>,
    states: &Arc<Mutex<HashMap<String, ServerState>>>,
    cal: &Arc<Mutex<Connection>>,
    ctx: &Context,
    shutdown: &Arc<AtomicBool>,
    cmd_rx: &Receiver<Command>,
    last_live: &mut Option<i64>,
) {
    let _ = stream.set_read_timeout(Some(Duration::from_millis(150)));
    let mut acc: Vec<u8> = Vec::new();
    let mut buf = [0u8; 8192];
    // event_id замера, который сейчас грузим порциями. Чанки/Done любого другого
    // замера отбрасываем — если оператор переключился, старая загрузка
    // прекращается, а недогруженный замер не пишется в calibration.
    let mut loading: Option<i64> = None;

    // Агенту сразу запрашиваем список событий.
    if mode == Mode::Agent {
        let _ = send_request(&mut stream, &Request::Events);
    }

    while !shutdown.load(Ordering::Relaxed) {
        // Команды от GUI (только агент).
        while let Ok(cmd) = cmd_rx.try_recv() {
            let req = match cmd {
                Command::GetEvent(event_id) => {
                    // Новый запрос загрузки — он становится активным; чанки ранее
                    // запрошенного замера теперь будут отброшены.
                    loading = Some(event_id);
                    Request::Get { event_id }
                }
                Command::RefreshEvents => Request::Events,
            };
            if send_request(&mut stream, &req).is_err() {
                return;
            }
        }

        match stream.read(&mut buf) {
            Ok(0) => break,
            Ok(n) => {
                acc.extend_from_slice(&buf[..n]);
                let mut changed = false;
                while let Some(pos) = acc.iter().position(|&b| b == b'\n') {
                    let line: Vec<u8> = acc.drain(..=pos).collect();
                    let text = String::from_utf8_lossy(&line[..line.len() - 1]);
                    let text = text.trim();
                    if text.is_empty() {
                        continue;
                    }
                    // Сначала пробуем как Response (агент), иначе как «сырой» Sample.
                    if mode == Mode::Agent {
                        if let Ok(resp) = serde_json::from_str::<Response>(text) {
                            handle_response(resp, source, store, states, cal, &mut loading);
                            changed = true;
                            continue;
                        }
                    }
                    if let Ok(s) = serde_json::from_str::<Sample>(text) {
                        handle_live(&s, source, store, states, cal, last_live);
                        changed = true;
                    }
                }
                if changed {
                    ctx.request_repaint_after(REPAINT);
                }
            }
            Err(ref e)
                if e.kind() == std::io::ErrorKind::WouldBlock
                    || e.kind() == std::io::ErrorKind::TimedOut => {}
            Err(_) => break,
        }
    }
}

/// «Живой» отсчёт текущего замера (как от mgaSerial).
fn handle_live(
    s: &Sample,
    source: &str,
    store: &Arc<Mutex<DataStore>>,
    states: &Arc<Mutex<HashMap<String, ServerState>>>,
    cal: &Arc<Mutex<Connection>>,
    last_live: &mut Option<i64>,
) {
    // Любой отсчёт (в т.ч. прогрев event_id<0) — признак живого потока данных:
    // обновляем метку последних данных для индикатора online/wait.
    if let Ok(mut st) = states.lock() {
        if let Some(ss) = st.get_mut(source) {
            ss.last_data = Some(Instant::now());
        }
    }
    if s.event_id < 0 {
        return; // прогрев — цикла ещё нет
    }
    // Сменился event_id живого потока → предыдущий замер завершён, сохраняем.
    if let Some(prev) = *last_live {
        if prev != s.event_id {
            persist(source, prev, store, cal);
        }
    }
    *last_live = Some(s.event_id);

    if let Ok(mut st) = states.lock() {
        if let Some(ss) = st.get_mut(source) {
            ss.live_event = Some(s.event_id);
            // Авто-добавление нового живого цикла в список агента: чтобы замер
            // появлялся сразу, не дожидаясь ручного «обновить». В прямом режиме
            // список строится из store.cycles(), поэтому там это не нужно.
            if ss.mode == Mode::Agent
                && !ss.events.iter().any(|e| e.event_id == s.event_id)
            {
                ss.events.insert(
                    0,
                    EventMeta {
                        event_id: s.event_id,
                        time: chrono::Local::now().format("%H:%M:%S").to_string(),
                        origin: "ram".to_string(),
                    },
                );
            }
        }
    }
    store.lock().unwrap().push(source, s);
}

/// Ответ агента на запрос.
fn handle_response(
    resp: Response,
    source: &str,
    store: &Arc<Mutex<DataStore>>,
    states: &Arc<Mutex<HashMap<String, ServerState>>>,
    cal: &Arc<Mutex<Connection>>,
    loading: &mut Option<i64>,
) {
    match resp {
        Response::Events { events } => {
            if let Ok(mut st) = states.lock() {
                if let Some(ss) = st.get_mut(source) {
                    ss.events = events;
                }
            }
        }
        Response::Chunk { event_id, points } => {
            // Чанки замера, который уже не выбран (оператор переключился), игнорируем.
            if *loading != Some(event_id) {
                return;
            }
            {
                let mut st = store.lock().unwrap();
                for p in &points {
                    let s = Sample {
                        event_id,
                        cycle_time: p.cycle_time,
                        sns1: p.sns1,
                        sns2: p.sns2,
                        sns2_temp: p.sns2_temp,
                        column_temp: p.column_temp,
                        pressure: p.pressure,
                    };
                    st.push(source, &s);
                }
            }
            if let Ok(mut sts) = states.lock() {
                if let Some(ss) = sts.get_mut(source) {
                    ss.last_data = Some(Instant::now());
                }
            }
        }
        Response::Done { event_id } => {
            // Done не того замера (отменён) — не сохраняем недогруженное.
            if *loading != Some(event_id) {
                return;
            }
            // Исторический замер загружен целиком — сохраняем в calibration.
            persist(source, event_id, store, cal);
            *loading = None;
        }
    }
}

/// Записать завершённый замер в БД calibration (ключ — сервер+event_id).
fn persist(
    source: &str,
    event_id: i64,
    store: &Arc<Mutex<DataStore>>,
    cal: &Arc<Mutex<Connection>>,
) {
    let (started, points) = {
        let st = store.lock().unwrap();
        (
            st.cycle_started_at(source, event_id).unwrap_or_default(),
            st.cycle_points(source, event_id),
        )
    };
    let Some(points) = points else { return };
    if points.is_empty() {
        return;
    }
    if let Ok(mut c) = cal.lock() {
        if let Err(e) = db::save_measurement(&mut c, source, event_id, &started, &points) {
            eprintln!("calibration save_measurement({source},{event_id}): {e}");
        }
    }
}

// ─────────────────────────── Вспомогательное ───────────────────────────

fn set_connected(states: &Arc<Mutex<HashMap<String, ServerState>>>, source: &str, v: bool) {
    if let Ok(mut st) = states.lock() {
        if let Some(ss) = st.get_mut(source) {
            ss.connected = v;
        }
    }
}

fn connect_tcp(addr: &str) -> std::io::Result<TcpStream> {
    let sa = addr
        .to_socket_addrs()?
        .next()
        .ok_or_else(|| std::io::Error::new(std::io::ErrorKind::InvalidInput, "пустой адрес"))?;
    TcpStream::connect_timeout(&sa, Duration::from_secs(3))
}

fn send_request(stream: &mut impl Write, req: &Request) -> std::io::Result<()> {
    let mut s = serde_json::to_string(req).unwrap_or_default();
    s.push('\n');
    stream.write_all(s.as_bytes())
}

fn sleep_interruptible(total: Duration, shutdown: &Arc<AtomicBool>) {
    let step = Duration::from_millis(100);
    let mut left = total;
    while left > Duration::ZERO && !shutdown.load(Ordering::Relaxed) {
        let nap = step.min(left);
        std::thread::sleep(nap);
        left = left.saturating_sub(nap);
    }
}
