use std::collections::{HashMap, HashSet};
use std::io::{Read, Write};
use std::net::{TcpStream, ToSocketAddrs};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{self, Receiver, Sender};
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use eframe::egui::Context;

use broadcast_monitor::analysis::{Analysis, AnalysisStatus};
use broadcast_monitor::calib::{CalibPoint, DeviceCalib, GasHold};
use broadcast_monitor::db::{self, CalDb};
use broadcast_monitor::proto::{
    ChunkPoint, CycleLengths, EventMeta, LinkInflater, Packed, Request, Response, StepState,
};
use broadcast_monitor::timefmt::START_FMT;

use crate::chroma::AnalysisView;
use crate::data::{DataStore, Sample};

/// Перерисовка GUI не чаще ~5 кадров/сек.
const REPAINT: Duration = Duration::from_millis(200);
/// Окно усреднения скорости обмена.
const RATE_WINDOW: Duration = Duration::from_secs(1);

/// Режим подключения. Порт подставляется автоматически и пользователю не виден.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Mode {
    /// Прямое подключение к mgaSerial — только «сырой» поток (порт 3490).
    Direct,
    /// Через poll_agent — поток + протокол Events/Get (порт 3491); от агента — zlib.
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
    /// Догрузить замер в фоне (для группы на одном холсте): ответ принимается, даже
    /// если оператор тем временем открыл другой замер.
    Prefetch(i64),
    /// Анализ хроматограммы цикла (mgaSerial --debug) — для графиков анализа.
    GetAnalysis(i64),
    /// Загрузить калибровку (времена выхода и точки) в прибор.
    UploadCalib {
        holds: Vec<GasHold>,
        points: Vec<CalibPoint>,
    },
    /// Прочитать калибровку, которая сейчас в приборе.
    DownloadCalib,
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
    /// Момент последних принятых данных (отсчёт/замер, включая прогрев) — для
    /// индикатора online/wait. None — данных ещё не было.
    pub last_data: Option<Instant>,
    /// Момент последних байт из сокета (любых) — индикатор приёма.
    pub last_rx: Option<Instant>,
    /// Последний отправленный агенту запрос — индикатор отправки.
    pub sent: Option<Sent>,
    /// Скорость приёма по сети за последнее окно `RATE_WINDOW`, байт/с (то, что
    /// реально идёт по проводу, т.е. сжатое).
    pub rx_rate: f64,
    /// Принято после распаковки, байт/с (для прямого режима = `rx_rate`).
    pub rx_plain_rate: f64,
    /// Всего принято по сети с момента включения сервера (все соединения), байт.
    pub rx_total: u64,
    /// Ключ прибора и имя хоста — от агента в ответе на Init (у прямого
    /// подключения к mgaSerial их нет). По ключу замеры пишутся в calibration.
    pub key: Option<String>,
    pub host: Option<String>,
    /// Последний полученный анализ хроматограммы (подготовлен к рисованию).
    pub analysis: Option<Arc<AnalysisView>>,
    /// Последняя загрузка калибровки в прибор: шаги и итог.
    pub calib_upload: Option<UploadProgress>,
    /// Калибровка, прочитанная из прибора: когда запрошена и что пришло (None — ждём).
    pub calib_download: Option<DownloadState>,
    /// Замеры, догруженные в фоне для группы: true — сохранены в calibration.db,
    /// false — агент прислал пустой.
    pub prefetched: HashMap<i64, bool>,
    /// Длины циклов из gascalc.conf прибора — запрашиваются у агента один раз за
    /// запуск монитора (локально не хранятся). None — ещё не получены.
    pub cycle_len: Option<CycleLengths>,
}

/// Счётчик входящего трафика соединения: копит байты и раз в `RATE_WINDOW`
/// переводит их в скорость и итоги в состоянии сервера.
struct Traffic {
    since: Instant,
    rx: u64,
    rx_plain: u64,
}

impl Traffic {
    fn new() -> Self {
        Self {
            since: Instant::now(),
            rx: 0,
            rx_plain: 0,
        }
    }

    /// Окно прошло — обновить скорости и итоги. true — обновили (перерисовать).
    fn tick(&mut self, states: &Arc<Mutex<HashMap<String, ServerState>>>, source: &str) -> bool {
        let dt = self.since.elapsed().as_secs_f64();
        if dt < RATE_WINDOW.as_secs_f64() {
            return false;
        }
        let (rx, rx_plain) = (self.rx, self.rx_plain);
        with_state(states, source, |ss| {
            ss.rx_rate = rx as f64 / dt;
            ss.rx_plain_rate = rx_plain as f64 / dt;
            ss.rx_total += rx;
        });
        *self = Self::new();
        true
    }
}

/// Что запрошено у агента.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Asked {
    Init,
    Events,
    Get(i64),
    Analysis(i64),
    Config,
    UploadCalib,
    DownloadCalib,
}

impl Asked {
    pub fn label(self) -> String {
        match self {
            Asked::Init => "начальные данные".to_string(),
            Asked::Events => "список замеров".to_string(),
            Asked::Get(id) => format!("замер {id}"),
            Asked::Analysis(id) => format!("анализ замера {id}"),
            Asked::Config => "длины циклов (gascalc.conf)".to_string(),
            Asked::UploadCalib => "загрузка калибровки".to_string(),
            Asked::DownloadCalib => "калибровка из прибора".to_string(),
        }
    }
}

/// Судьба отправленного запроса.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum ReqState {
    /// Отправлен, ответа ещё нет.
    Waiting,
    Answered,
    /// Ответ пришёл, но замер пуст (почему — в `Sent::detail`).
    Empty,
    /// Соединение оборвалось раньше ответа.
    Lost,
}

/// Загрузка калибровки в прибор: шаги, как их присылает агент, и итог.
#[derive(Clone, Debug)]
pub struct UploadProgress {
    pub at: Instant,
    /// Шаги по порядку: (действие, состояние, текст); шаг с тем же действием
    /// заменяет прежний (идёт -> готово).
    pub steps: Vec<(String, StepState, String)>,
    /// Итог: Some((ok, текст)) — загрузка закончена; None — идёт.
    pub result: Option<(bool, String)>,
}

/// Чтение калибровки из прибора: когда запрошено и что пришло.
#[derive(Clone, Debug)]
pub struct DownloadState {
    pub at: Instant,
    /// None — ждём ответ.
    pub result: Option<DeviceCalib>,
}

/// Последний отправленный агенту запрос.
#[derive(Clone, Debug)]
pub struct Sent {
    pub what: Asked,
    pub at: Instant,
    pub state: ReqState,
    /// Итог для оператора: «получено точек: N» или пояснение агента, почему пусто.
    pub detail: Option<String>,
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
    cal: Arc<Mutex<CalDb>>,
    ctx: Context,
    conns: Mutex<HashMap<String, ConnHandle>>,
}

impl Manager {
    pub fn new(
        store: Arc<Mutex<DataStore>>,
        cal: Arc<Mutex<CalDb>>,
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
                last_rx: None,
                sent: None,
                rx_rate: 0.0,
                rx_plain_rate: 0.0,
                rx_total: 0,
                key: None,
                host: None,
                analysis: None,
                calib_upload: None,
                calib_download: None,
                prefetched: HashMap::new(),
                cycle_len: None,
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

    /// Запросить у агента анализ хроматограммы цикла (ответ — в `ServerState::analysis`).
    pub fn request_analysis(&self, ip: &str, event_id: i64) {
        if let Ok(conns) = self.conns.lock() {
            if let Some(c) = conns.get(ip) {
                let _ = c.cmd_tx.send(Command::GetAnalysis(event_id));
            }
        }
    }

    /// Загрузить калибровку в прибор через агента; итог — в `ServerState::calib_upload`.
    pub fn request_upload(&self, ip: &str, holds: Vec<GasHold>, points: Vec<CalibPoint>) {
        let sent = self
            .conns
            .lock()
            .ok()
            .and_then(|conns| {
                conns
                    .get(ip)
                    .map(|c| c.cmd_tx.send(Command::UploadCalib { holds, points }).is_ok())
            })
            .unwrap_or(false);
        if sent {
            with_state(&self.states, ip, |ss| {
                ss.calib_upload = Some(UploadProgress {
                    at: Instant::now(),
                    steps: Vec::new(),
                    result: None,
                })
            });
        }
    }

    /// Прочитать через агента калибровку, которая сейчас в приборе; итог — в
    /// `ServerState::calib_download`.
    pub fn request_download(&self, ip: &str) {
        let sent = self
            .conns
            .lock()
            .ok()
            .and_then(|conns| conns.get(ip).map(|c| c.cmd_tx.send(Command::DownloadCalib).is_ok()))
            .unwrap_or(false);
        if sent {
            with_state(&self.states, ip, |ss| {
                ss.calib_download = Some(DownloadState {
                    at: Instant::now(),
                    result: None,
                })
            });
        }
    }

    /// Догрузить замер в фоне (группа на одном холсте): ответ принимается, даже если
    /// оператор открыл другой замер, и пишется сразу в calibration.db — мимо памяти
    /// окна замеров (её 50 циклов он бы вытеснил).
    pub fn prefetch_event(&self, ip: &str, event_id: i64) {
        if let Ok(conns) = self.conns.lock() {
            if let Some(c) = conns.get(ip) {
                let _ = c.cmd_tx.send(Command::Prefetch(event_id));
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
    cal: Arc<Mutex<CalDb>>,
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
                // Запрос без ответа на оборванном соединении уже не выполнится;
                // обмена больше нет — скорость в ноль.
                with_state(&states, &source, |ss| {
                    if let Some(s) = ss.sent.as_mut() {
                        if s.state == ReqState::Waiting {
                            s.state = ReqState::Lost;
                        }
                    }
                    if let Some(p) = ss.calib_upload.as_mut().filter(|p| p.result.is_none()) {
                        p.result = Some((
                            false,
                            "связь с агентом прервалась до ответа — проверьте калибровку \
                             прибора (агент возвращает прежние файлы, если mgaSerial их не \
                             применил)"
                                .into(),
                        ));
                    }
                    ss.rx_rate = 0.0;
                    ss.rx_plain_rate = 0.0;
                });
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
    cal: &Arc<Mutex<CalDb>>,
    ctx: &Context,
    shutdown: &Arc<AtomicBool>,
    cmd_rx: &Receiver<Command>,
    last_live: &mut Option<i64>,
) {
    let _ = stream.set_read_timeout(Some(Duration::from_millis(150)));
    let mut acc: Vec<u8> = Vec::new();
    let mut buf = [0u8; 8192];
    // Агент шлёт сжатый поток (zlib на соединение) — распаковываем;
    // mgaSerial шлёт как есть. Новое соединение — новый распаковщик.
    let mut inflater = (mode == Mode::Agent).then(LinkInflater::default);
    // event_id замера, который сейчас грузим. Ответ по любому другому замеру
    // отбрасываем — если оператор переключился, старая загрузка не нужна
    // и в calibration не пишется.
    let mut loading: Option<i64> = None;
    // Замеры, догружаемые в фоне (`Command::Prefetch`): их ответы принимаются всегда.
    let mut prefetch: HashSet<i64> = HashSet::new();
    // Скорость обмена этого соединения (байт по сети и после распаковки).
    let mut traffic = Traffic::new();

    // Агенту сразу — Init: список событий + всё накопленное по текущему замеру
    // одной сжатой пачкой; живые точки агент начнёт слать только после него.
    if mode == Mode::Agent {
        if send_request(&mut stream, &Request::Init).is_ok() {
            note_sent(states, source, Asked::Init);
        }
        // Длины циклов (gascalc.conf) — один раз за запуск монитора: если ещё не
        // получены (в т.ч. при переподключении до ответа).
        let have = states
            .lock()
            .ok()
            .map_or(false, |st| st.get(source).map_or(false, |ss| ss.cycle_len.is_some()));
        if !have && send_request(&mut stream, &Request::Config).is_ok() {
            note_sent(states, source, Asked::Config);
        }
    }

    while !shutdown.load(Ordering::Relaxed) {
        // Команды от GUI (только агент).
        while let Ok(cmd) = cmd_rx.try_recv() {
            let (req, what) = match cmd {
                Command::GetEvent(event_id) => {
                    // Новый запрос загрузки — он становится активным; ответ по ранее
                    // запрошенному замеру теперь будет отброшен.
                    loading = Some(event_id);
                    (Request::Get { event_id }, Asked::Get(event_id))
                }
                Command::Prefetch(event_id) => {
                    prefetch.insert(event_id);
                    (Request::Get { event_id }, Asked::Get(event_id))
                }
                Command::GetAnalysis(event_id) => {
                    (Request::Analysis { event_id }, Asked::Analysis(event_id))
                }
                Command::UploadCalib { holds, points } => {
                    (Request::UploadCalib { holds, points }, Asked::UploadCalib)
                }
                Command::DownloadCalib => (Request::DownloadCalib, Asked::DownloadCalib),
            };
            if send_request(&mut stream, &req).is_err() {
                return;
            }
            note_sent(states, source, what);
            ctx.request_repaint();
        }

        match stream.read(&mut buf) {
            Ok(0) => break,
            Ok(n) => {
                with_state(states, source, |ss| ss.last_rx = Some(Instant::now()));
                let before = acc.len();
                match inflater.as_mut() {
                    Some(z) => {
                        if let Err(e) = z.push(&buf[..n], &mut acc) {
                            eprintln!("{source}: испорчен сжатый поток агента: {e}");
                            break;
                        }
                    }
                    None => acc.extend_from_slice(&buf[..n]),
                }
                traffic.rx += n as u64;
                traffic.rx_plain += (acc.len() - before) as u64;
                // Конец строки ищем только в новых байтах: в старых его нет (все целые
                // строки уже разобраны) — иначе длинный ответ (анализ — мегабайты)
                // просматривался бы заново на каждой порции.
                let mut from = before;
                while let Some(off) = acc[from..].iter().position(|&b| b == b'\n') {
                    let line: Vec<u8> = acc.drain(..=from + off).collect();
                    from = 0;
                    let text = String::from_utf8_lossy(&line[..line.len() - 1]);
                    let text = text.trim();
                    if text.is_empty() {
                        continue;
                    }
                    // Сначала пробуем как Response (агент), иначе как «сырой» Sample.
                    if mode == Mode::Agent {
                        if let Ok(resp) = serde_json::from_str::<Response>(text) {
                            handle_response(
                                resp, source, store, states, cal, &mut loading, &mut prefetch, last_live,
                            );
                            continue;
                        }
                    }
                    if let Ok(s) = serde_json::from_str::<Sample>(text) {
                        handle_live(&s, source, store, states, cal, last_live);
                    }
                }
                // Пришли байты — перерисовать (данные и индикатор приёма).
                ctx.request_repaint_after(REPAINT);
            }
            Err(ref e)
                if e.kind() == std::io::ErrorKind::WouldBlock
                    || e.kind() == std::io::ErrorKind::TimedOut => {}
            Err(_) => break,
        }

        // Раз в секунду — скорость обмена (и при тишине тоже: скорость падает в ноль).
        if traffic.tick(states, source) {
            ctx.request_repaint();
        }
    }
}

/// «Живой» отсчёт текущего замера (как от mgaSerial).
fn handle_live(
    s: &Sample,
    source: &str,
    store: &Arc<Mutex<DataStore>>,
    states: &Arc<Mutex<HashMap<String, ServerState>>>,
    cal: &Arc<Mutex<CalDb>>,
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
            persist(source, prev, store, states, cal);
        }
    }
    *last_live = Some(s.event_id);

    if let Ok(mut st) = states.lock() {
        if let Some(ss) = st.get_mut(source) {
            ss.live_event = Some(s.event_id);
            // Авто-добавление нового живого цикла в список агента: чтобы замер
            // появлялся сразу, не дожидаясь ручного «обновить». В прямом режиме
            // список строится из store.cycles(), поэтому там это не нужно.
            if ss.mode == Mode::Agent {
                match ss.events.iter_mut().find(|e| e.event_id == s.event_id) {
                    // Чётность из телеметрии — и в подпись замера в списке.
                    Some(e) => {
                        if s.cycle_parity.is_some() && e.parity != s.cycle_parity {
                            e.parity = s.cycle_parity.clone();
                        }
                    }
                    None => ss.events.insert(
                        0,
                        EventMeta {
                            event_id: s.event_id,
                            time: chrono::Local::now().format(START_FMT).to_string(),
                            origin: "ram".to_string(),
                            parity: s.cycle_parity.clone(),
                        },
                    ),
                }
            }
        }
    }
    store.lock().unwrap().push(source, s);
}

/// Ответ агента на запрос.
#[allow(clippy::too_many_arguments)]
fn handle_response(
    resp: Response,
    source: &str,
    store: &Arc<Mutex<DataStore>>,
    states: &Arc<Mutex<HashMap<String, ServerState>>>,
    cal: &Arc<Mutex<CalDb>>,
    loading: &mut Option<i64>,
    prefetch: &mut HashSet<i64>,
    last_live: &mut Option<i64>,
) {
    match resp {
        Response::Init {
            key,
            host,
            events,
            live,
        } => {
            // Прибор опознан по ключу: запоминаем его последний IP (этот) и имя.
            if !key.is_empty() {
                if let Ok(c) = cal.lock() {
                    if let Err(e) = db::upsert_device(&c.conn, &key, source, &host) {
                        eprintln!("calibration upsert_device({key}, {source}): {e}");
                    }
                }
            }
            with_state(states, source, |ss| {
                ss.events = events;
                ss.key = (!key.is_empty()).then_some(key);
                ss.host = (!host.is_empty()).then_some(host);
            });
            note_answered(states, source, Asked::Init, ReqState::Answered, None);
            // Подключились посреди замера: всё накопленное пришло одной сжатой
            // пачкой — разворачиваем как живые отсчёты; поток агента продолжит
            // ровно с точки после пачки.
            let Some(p) = live else { return };
            let Some(points) = p.unpack() else {
                eprintln!("{source}: испорчена пачка текущего замера {} от агента", p.event_id);
                return;
            };
            for q in &points {
                handle_live(&from_agent(q), source, store, states, cal, last_live);
            }
        }
        Response::Events { events } => {
            with_state(states, source, |ss| ss.events = events);
            note_answered(states, source, Asked::Events, ReqState::Answered, None);
        }
        Response::Analysis(a) => {
            eprintln!(
                "{source}: анализ цикла {}: {:?}, сигнал {} точек, corrected {}, пиков {}",
                a.event_id,
                a.status,
                a.raw.len(),
                a.corrected.len(),
                a.peaks.len()
            );
            // Полный анализ — в calibration.db (под ключом прибора): дальше он
            // открывается оттуда, в т.ч. без связи с прибором.
            if a.status == AnalysisStatus::Ok {
                persist_analysis(source, &a, states, cal);
            }
            // Готовим к рисованию здесь, в потоке соединения, — не в окне.
            let view = AnalysisView::new(*a);
            let detail = view.summary();
            let what = Asked::Analysis(view.event_id);
            note_answered(states, source, what, ReqState::Answered, Some(detail));
            with_state(states, source, |ss| ss.analysis = Some(Arc::new(view)));
        }
        Response::Config(c) => {
            let detail = match &c.error {
                Some(e) => format!("gascalc.conf не прочитан: {e}"),
                None => format!("нечётный {:?} с, чётный {:?} с", c.odd_s, c.even_s),
            };
            let state = if c.error.is_some() { ReqState::Empty } else { ReqState::Answered };
            note_answered(states, source, Asked::Config, state, Some(detail));
            with_state(states, source, |ss| ss.cycle_len = Some(c));
        }
        Response::DeviceCalib(d) => {
            let (state, detail) = match &d.error {
                Some(e) => (ReqState::Empty, e.clone()),
                None => (
                    ReqState::Answered,
                    format!("времён {}, точек {}", d.holds.len(), d.points.len()),
                ),
            };
            note_answered(states, source, Asked::DownloadCalib, state, Some(detail));
            with_state(states, source, |ss| {
                ss.calib_download = Some(DownloadState {
                    at: ss.calib_download.as_ref().map_or_else(Instant::now, |r| r.at),
                    result: Some(*d),
                })
            });
        }
        Response::CalibStep { action, state, text } => {
            with_state(states, source, |ss| {
                let p = ss.calib_upload.get_or_insert_with(|| UploadProgress {
                    at: Instant::now(),
                    steps: Vec::new(),
                    result: None,
                });
                match p.steps.iter_mut().find(|s| s.0 == action) {
                    Some(s) => *s = (action, state, text),
                    None => p.steps.push((action, state, text)),
                }
            });
        }
        Response::Calib { ok, message } => {
            let state = if ok { ReqState::Answered } else { ReqState::Empty };
            note_answered(states, source, Asked::UploadCalib, state, Some(message.clone()));
            with_state(states, source, |ss| {
                if let Some(p) = ss.calib_upload.as_mut() {
                    p.result = Some((ok, message));
                }
            });
        }
        // RELOAD монитор сам не шлёт (агент перечитывает конфиги после загрузки калибровки).
        Response::Reload { .. } => {}
        Response::Packed(p) => {
            // Итог для оператора: сколько точек или почему пусто (пояснение агента).
            let (state, detail) = if p.rows == 0 {
                let why = p.note.clone().unwrap_or_else(|| "агент вернул пустой замер".into());
                (ReqState::Empty, why)
            } else {
                let from = match p.table.as_deref() {
                    Some(t) if t == db::SRC_PLOT => " (из таблицы plot — сокращённые данные)",
                    Some(_) => " (из таблицы sensors)",
                    None => "",
                };
                (ReqState::Answered, format!("получено точек: {}{from}", p.rows))
            };
            note_answered(states, source, Asked::Get(p.event_id), state, Some(detail));
            // Замер, который уже не выбран (оператор переключился), не берём — кроме
            // догружаемых в фоне.
            if *loading != Some(p.event_id) && prefetch.remove(&p.event_id) {
                // Группа: сразу в calibration.db, мимо памяти окна замеров; итог — для
                // хода загрузки группы.
                let ok = match p.unpack() {
                    Some(points) if !points.is_empty() => {
                        persist_packed(source, &p, &points, states, cal);
                        true
                    }
                    _ => false,
                };
                with_state(states, source, |ss| {
                    ss.prefetched.insert(p.event_id, ok);
                });
                return;
            }
            if *loading != Some(p.event_id) {
                return;
            }
            *loading = None;
            // Весь замер пришёл одним сжатым куском — распаковываем целиком.
            let Some(points) = p.unpack() else {
                eprintln!("{source}: испорчен замер {} от агента", p.event_id);
                return;
            };
            {
                let mut st = store.lock().unwrap();
                for q in &points {
                    st.push(source, &from_agent(q));
                }
                // Откуда архивный замер — для пометки над графиком и записи в calibration.
                st.set_origin(source, p.event_id, p.table.clone());
                st.set_parity(source, p.event_id, p.parity.clone());
            }
            // Чётность — и в подпись замера в списке прибора.
            if p.parity.is_some() {
                with_state(states, source, |ss| {
                    if let Some(e) = ss.events.iter_mut().find(|e| e.event_id == p.event_id) {
                        e.parity = p.parity.clone();
                    }
                });
            }
            with_state(states, source, |ss| ss.last_data = Some(Instant::now()));
            // Исторический замер загружен целиком — сохраняем в calibration.
            persist(source, p.event_id, store, states, cal);
        }
    }
}

/// Отсчёт из пачки агента → отсчёт монитора (sns1_temp монитор не хранит).
fn from_agent(q: &broadcast_monitor::sample::Sample) -> Sample {
    Sample {
        event_id: q.event_id,
        cycle_time: q.cycle_time,
        sns1: q.sns1,
        sns2: q.sns2,
        sns2_temp: q.sns2_temp,
        column_temp: q.column_temp,
        pressure: q.pressure,
        cycle_parity: q.cycle_parity.clone(),
    }
}

/// Записать завершённый замер в БД calibration под ключом прибора (+event_id);
/// у сервера без ключа (прямое подключение к mgaSerial) ключ — его IP.
fn persist(
    source: &str,
    event_id: i64,
    store: &Arc<Mutex<DataStore>>,
    states: &Arc<Mutex<HashMap<String, ServerState>>>,
    cal: &Arc<Mutex<CalDb>>,
) {
    let (info, points) = {
        let st = store.lock().unwrap();
        (
            db::SavedInfo {
                started_at: st.cycle_started_at(source, event_id).unwrap_or_default(),
                source: st.cycle_origin(source, event_id),
                parity: st.cycle_parity(source, event_id),
            },
            st.cycle_points(source, event_id),
        )
    };
    let Some(points) = points else { return };
    if points.is_empty() {
        return;
    }
    let (key, host) = states
        .lock()
        .ok()
        .and_then(|st| st.get(source).map(|ss| (ss.key.clone(), ss.host.clone())))
        .unwrap_or_default();
    let device_key = key.as_deref().unwrap_or(source);
    if let Ok(mut c) = cal.lock() {
        // Прибор с ключом — заодно освежить его последний IP.
        if let Some(k) = &key {
            if let Err(e) = db::upsert_device(&c.conn, k, source, host.as_deref().unwrap_or("")) {
                eprintln!("calibration upsert_device({k}, {source}): {e}");
            }
        }
        let saved = c.save_measurement(device_key, event_id, &info, &points);
        if let Err(e) = saved {
            eprintln!("calibration save_measurement({device_key},{event_id}): {e}");
        }
    }
}

/// Сохранить полученный анализ mgaSerial в calibration.db под ключом прибора
/// (без ключа — под IP, как и замеры).
fn persist_analysis(
    source: &str,
    analysis: &Analysis,
    states: &Arc<Mutex<HashMap<String, ServerState>>>,
    cal: &Arc<Mutex<CalDb>>,
) {
    let key = states
        .lock()
        .ok()
        .and_then(|st| st.get(source).and_then(|ss| ss.key.clone()))
        .unwrap_or_else(|| source.to_string());
    if let Ok(mut c) = cal.lock() {
        if let Err(e) = c.save_analysis(&key, analysis) {
            eprintln!("calibration save_analysis({key},{}): {e}", analysis.event_id);
        }
    }
}

/// Сохранить в calibration.db замер, догруженный в фоне (`Command::Prefetch`), — прямо
/// из пришедшего куска; время начала — из списка прибора.
fn persist_packed(
    source: &str,
    p: &Packed,
    points: &[broadcast_monitor::sample::Sample],
    states: &Arc<Mutex<HashMap<String, ServerState>>>,
    cal: &Arc<Mutex<CalDb>>,
) {
    let chunk: Vec<ChunkPoint> = points
        .iter()
        .map(|s| ChunkPoint {
            cycle_time: s.cycle_time,
            sns1: s.sns1,
            sns2: s.sns2,
            sns2_temp: s.sns2_temp,
            column_temp: s.column_temp,
            pressure: s.pressure,
        })
        .collect();
    if chunk.is_empty() {
        return;
    }
    let (key, started) = states
        .lock()
        .ok()
        .and_then(|st| {
            st.get(source).map(|ss| {
                let started = ss.events.iter().find(|e| e.event_id == p.event_id).map(|e| e.time.clone());
                (ss.key.clone(), started)
            })
        })
        .unwrap_or_default();
    let info = db::SavedInfo {
        started_at: started.unwrap_or_default(),
        source: p.table.clone(),
        parity: p.parity.clone(),
    };
    let device_key = key.as_deref().unwrap_or(source);
    if let Ok(mut c) = cal.lock() {
        if let Err(e) = c.save_measurement(device_key, p.event_id, &info, &chunk) {
            eprintln!("calibration save_measurement({device_key},{}): {e}", p.event_id);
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

/// Изменить состояние сервера `source` (если он ещё в списке).
fn with_state(
    states: &Arc<Mutex<HashMap<String, ServerState>>>,
    source: &str,
    f: impl FnOnce(&mut ServerState),
) {
    if let Ok(mut st) = states.lock() {
        if let Some(ss) = st.get_mut(source) {
            f(ss);
        }
    }
}

/// Запрос ушёл агенту — для индикатора отправки.
fn note_sent(states: &Arc<Mutex<HashMap<String, ServerState>>>, source: &str, what: Asked) {
    with_state(states, source, |ss| {
        ss.sent = Some(Sent {
            what,
            at: Instant::now(),
            state: ReqState::Waiting,
            detail: None,
        })
    });
}

/// Пришёл ответ на `what` — если это ответ на последний запрос, отметить итог
/// (`state`: Answered или Empty) и пояснение для оператора.
fn note_answered(
    states: &Arc<Mutex<HashMap<String, ServerState>>>,
    source: &str,
    what: Asked,
    state: ReqState,
    detail: Option<String>,
) {
    with_state(states, source, |ss| {
        if let Some(s) = ss.sent.as_mut() {
            if s.what == what && s.state == ReqState::Waiting {
                s.state = state;
                s.detail = detail;
            }
        }
    });
}

fn connect_tcp(addr: &str) -> std::io::Result<TcpStream> {
    let sa = addr
        .to_socket_addrs()?
        .next()
        .ok_or_else(|| std::io::Error::new(std::io::ErrorKind::InvalidInput, "пустой адрес"))?;
    TcpStream::connect_timeout(&sa, Duration::from_secs(3))
}

/// Отправить запрос; Ok — сколько байт ушло (для скорости обмена).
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
