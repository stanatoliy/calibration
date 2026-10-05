//! poll_agent — посредник между mgaSerial и клиентами harg-monitor.
//!
//! Поток данных:
//!   mgaSerial ──TCP 3490──► poll_agent (ОЗУ + чтение mgaplot2.db) ──TCP 3491──► harg-monitor
//!
//! На порту 3491 каждому клиенту агент:
//!   • на Init (первый запрос клиента) отвечает списком событий и всем, что уже
//!     накоплено по текущему замеру, — одной сжатой пачкой;
//!   • дальше автоматически шлёт «сырые» Sample-строки новых точек текущего замера
//!     (как mgaSerial) — ровно с точки после пачки;
//!   • отвечает на запросы Events / Get; на Get замер целиком сжимается перед
//!     отправкой и уходит одним ответом (`Response::Packed`).
//!   • по запросу Config читает gascalc.conf и отдаёт длины циклов (CYCLE_LENGTH*);
//!   • по запросу DownloadCalib присылает калибровку прибора: gascalc.conf, calib_points.csv,
//!     calib_points_harg.csv — разобранные и как есть;
//!   • по запросу UploadCalib вписывает времена выхода газов в gascalc.conf и точки
//!     калибровки в calib_points.csv (прежние — копией .bak), шлёт RELOAD; mgaSerial не
//!     применил или не ответил — возвращает прежние файлы;
//!   • по запросу Reload шлёт в своё соединение с mgaSerial (3490) команду `RELOAD`
//!     (перечитать gascalc.conf и calib_points*.csv) и возвращает клиенту ответ
//!     mgaSerial как есть; нет ответа за 5 с — сообщает об этом, не повторяя команду.
//! Всё, что агент шлёт клиенту, сжато одним потоком zlib на соединение (см. `proto`).
//!
//! Отсчёты в ОЗУ хранятся компактно, без потерь (`compact::Track`): горячий блок
//! колонками + архив блоков по 60 с (разности + varint + deflate).
//!
//! Ключ прибора: при первом старте агент создаёт файл `mgakey` (рядом с программой)
//! с уникальным кодом и дальше только читает его. Ключ — идентификатор прибора
//! для реестра и монитора (в объявлении и в ответе на Init).
//!
//! Раз в 10 с агент объявляется в реестре (poll_registry, 10.1.0.1:3492): ключ, имя
//! хоста и IPv4 интерфейса «sup» — по этому списку монитор показывает «Приборы».
//!
//! Запуск: poll_agent --db <путь к mgaplot2.db> [--source 127.0.0.1:3490] [--listen 0.0.0.0:3491]
//!                    [--registry 10.1.0.1:3492] [--iface sup] [--key-file <путь к mgakey>]
//!                    [--gascalc <путь к gascalc.conf>]   (по умолчанию — рядом с mgaplot2.db)

use std::collections::{BTreeMap, VecDeque};
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::sync::{mpsc, Arc, Mutex};
use std::time::{Duration, Instant};

use flate2::write::ZlibEncoder;

use broadcast_monitor::analysis::{Analysis, AnalysisStatus};
use broadcast_monitor::calib::{self, CalibPoint, DeviceCalib, GasHold};
use broadcast_monitor::compact::Track;
use broadcast_monitor::db;
use broadcast_monitor::timefmt::START_FMT;
use broadcast_monitor::{devkey, netif, registry};
use broadcast_monitor::proto::{
    link_writer, CycleLengths, EventMeta, MgaReply, Packed, Request, Response, StepState,
};
use broadcast_monitor::sample::Sample;

/// Предохранитель на число событий в ОЗУ (основная эвикция — по таймеру 12 ч).
const SAFE_MAX_EVENTS: usize = 200;
/// Сколько метаданных услышанных событий держим в списке.
const HEARD_CAP: usize = 100;
/// Предохранитель: максимум строк на событие в ОЗУ (≈4 ч потока; лишнее
/// выкидывается целыми блоками с начала замера).
const MAX_POINTS: u64 = 200_000;
/// Через сколько без активности событие удаляется из ОЗУ.
const RETAIN: Duration = Duration::from_secs(12 * 3600);
/// Период проверки эвикции.
const EVICT_EVERY: Duration = Duration::from_secs(600);
/// Сколько последних событий eventslist показывать в списке.
const DB_EVENTS: usize = 30;

/// Исходящий поток клиенту: zlib поверх сокета (`flush()` — отдать порцию).
type Out = ZlibEncoder<TcpStream>;

// ─────────────────────────── ОЗУ-хранилище ───────────────────────────

struct EventBuf {
    event_id: i64,
    /// Время начала: услышанное — локальное «ГГГГ-ММ-ДД ЧЧ:ММ», подгруженное — `ts` из БД.
    time: String,
    /// Отсчёты замера в компактном виде; строки нумеруются сквозь весь замер —
    /// по этим номерам идёт автопересылка.
    track: Track,
    /// Подгружен из mgaplot2.db — из какой таблицы (`db::SRC_*`); None — услышан.
    table: Option<&'static str>,
    /// Чётность цикла (`db::PARITY_*`): из телеметрии mgaSerial (услышанный) или
    /// `eventslist.variant` (завершённый); None — пока неизвестна.
    parity: Option<String>,
    /// Последняя активность (приём точки / запрос) — для эвикции по таймеру.
    last_touch: Instant,
}

struct Store {
    /// События в ОЗУ (услышанные + подгруженные из БД), порядок появления.
    /// Эвикция по таймеру (12 ч без активности) + предохранитель SAFE_MAX_EVENTS.
    events: VecDeque<EventBuf>,
    /// Метаданные услышанных событий — для списка. Живут дольше точечных буферов
    /// (буфер могут вытеснить по 12 ч, а строка в списке остаётся).
    heard: VecDeque<EventMeta>,
    /// Последние события из eventslist БД (с чётностью); перечитываются при
    /// каждом Init/Events — так подтягивается чётность, записанная в конце цикла.
    db_events: Vec<EventMeta>,
    /// event_id текущего (последнего услышанного) замера.
    live: Option<i64>,
}

impl Store {
    fn new() -> Self {
        Self {
            events: VecDeque::new(),
            heard: VecDeque::new(),
            db_events: Vec::new(),
            live: None,
        }
    }

    /// Добавить услышанный отсчёт (прогрев event_id<0 не сохраняем).
    fn push(&mut self, s: &Sample) {
        // Сменился event_id (новый замер или прогрев -1) — закрываем горячий блок
        // прежнего: дальше он только архив, и блок не смешивает два event_id.
        // Повторный seal пустого блока ничего не делает.
        if let Some(prev) = self.live.filter(|&p| p != s.event_id) {
            if let Some(ev) = self.events.iter_mut().find(|e| e.event_id == prev) {
                ev.track.seal();
            }
        }
        if s.event_id < 0 {
            return;
        }
        self.live = Some(s.event_id);
        if let Some(ev) = self.events.iter_mut().find(|e| e.event_id == s.event_id) {
            ev.track.push(s);
            ev.last_touch = Instant::now();
            ev.track.trim(MAX_POINTS);
            // Чётность из телеметрии (появляется, как только mgaSerial узнал номер
            // цикла у прибора) — и в буфер, и в список услышанного.
            if let Some(p) = &s.cycle_parity {
                if ev.parity.as_ref() != Some(p) {
                    ev.parity = Some(p.clone());
                    if let Some(h) = self.heard.iter_mut().find(|h| h.event_id == s.event_id) {
                        h.parity = Some(p.clone());
                    }
                }
            }
        } else {
            if self.events.len() >= SAFE_MAX_EVENTS {
                self.events.pop_front();
            }
            let time = chrono::Local::now().format(START_FMT).to_string();
            let mut track = Track::new(s.event_id);
            track.push(s);
            self.events.push_back(EventBuf {
                event_id: s.event_id,
                time: time.clone(),
                track,
                table: None,
                parity: s.cycle_parity.clone(),
                last_touch: Instant::now(),
            });
            // Запоминаем в списке услышанного (переживёт эвикцию буфера).
            self.heard.push_back(EventMeta {
                event_id: s.event_id,
                time,
                origin: "ram".to_string(),
                parity: s.cycle_parity.clone(),
            });
            while self.heard.len() > HEARD_CAP {
                self.heard.pop_front();
            }
        }
    }

    /// Положить подгруженный из БД замер в ОЗУ (исторический — не меняет `live`).
    fn insert_loaded(
        &mut self,
        event_id: i64,
        time: String,
        points: Vec<Sample>,
        table: &'static str,
    ) {
        if self.has_event(event_id) {
            return;
        }
        if self.events.len() >= SAFE_MAX_EVENTS {
            self.events.pop_front();
        }
        // Замер из БД завершён — сразу целиком в архив.
        let mut track = Track::new(event_id);
        for p in &points {
            track.push(p);
        }
        track.seal();
        track.trim(MAX_POINTS);
        self.events.push_back(EventBuf {
            event_id,
            time,
            track,
            table: Some(table),
            parity: None,
            last_touch: Instant::now(),
        });
    }

    /// Время события из снимка eventslist (для подписи подгруженного замера).
    fn db_event_time(&self, event_id: i64) -> String {
        self.db_events
            .iter()
            .find(|e| e.event_id == event_id)
            .map(|e| e.time.clone())
            .unwrap_or_else(|| chrono::Local::now().format(START_FMT).to_string())
    }

    /// Отметить активность события (сбросить таймер эвикции).
    fn touch(&mut self, event_id: i64) {
        if let Some(e) = self.events.iter_mut().find(|e| e.event_id == event_id) {
            e.last_touch = Instant::now();
        }
    }

    /// Удалить события без активности дольше `max_age` (живой замер сохраняем).
    fn evict_old(&mut self, max_age: Duration) {
        let live = self.live;
        self.events
            .retain(|e| e.last_touch.elapsed() < max_age || Some(e.event_id) == live);
    }

    fn find(&self, event_id: i64) -> Option<&EventBuf> {
        self.events.iter().find(|e| e.event_id == event_id)
    }

    fn has_event(&self, event_id: i64) -> bool {
        self.find(event_id).is_some()
    }

    /// Весь замер одним сжатым куском (ответ на Get): число строк и байты, а также
    /// таблица-источник (для подгруженного из mgaplot2.db) и чётность, если известна.
    fn pack(&self, event_id: i64) -> ((usize, Box<[u8]>), Option<&'static str>, Option<String>) {
        match self.find(event_id) {
            Some(e) => (e.track.pack(), e.table, e.parity.clone()),
            None => (Track::new(event_id).pack(), None, None), // нет замера — пустой кусок
        }
    }

    fn parity_of(&self, event_id: i64) -> Option<String> {
        self.find(event_id).and_then(|e| e.parity.clone())
    }

    /// Запомнить чётность завершённого цикла (из eventslist.variant).
    fn set_parity(&mut self, event_id: i64, parity: String) {
        if let Some(e) = self.events.iter_mut().find(|e| e.event_id == event_id) {
            e.parity = Some(parity);
        }
    }

    /// Для Init: текущий замер одной сжатой пачкой и сквозной номер строки, с
    /// которой продолжать живой поток. Вызывать под тем же замком, под которым
    /// ставится курсор, — тогда между пачкой и потоком нет зазора и повторов.
    fn live_snapshot(&self) -> Option<(i64, (usize, Box<[u8]>), u64, Option<String>)> {
        let id = self.live?;
        let e = self.find(id)?;
        Some((id, e.track.pack(), e.track.total(), e.parity.clone()))
    }

    /// Точки события начиная с абсолютного индекса `abs_cursor` (для автострима).
    /// Обычно курсор уже в горячем блоке — тогда без распаковки.
    fn points_from(&self, event_id: i64, abs_cursor: u64) -> Vec<Sample> {
        self.find(event_id)
            .map(|e| e.track.rows_from(abs_cursor))
            .unwrap_or_default()
    }

    /// Для журнала: событий в ОЗУ, строк в них и занятых ими байт.
    fn mem_stats(&self) -> (usize, u64, usize) {
        self.events.iter().fold((0, 0, 0), |(n, rows, bytes), e| {
            (n + 1, rows + e.track.len(), bytes + e.track.bytes())
        })
    }

    /// Список событий: БД-снимок + услышанные + буферы в ОЗУ, без дублей по
    /// event_id, новые первыми. Чётность берётся из любого источника, где она есть.
    fn events_list(&self) -> Vec<EventMeta> {
        fn put(map: &mut BTreeMap<i64, EventMeta>, mut m: EventMeta) {
            // У более позднего источника чётности может не быть — прежнюю не теряем.
            if m.parity.is_none() {
                m.parity = map.get(&m.event_id).and_then(|old| old.parity.clone());
            }
            map.insert(m.event_id, m);
        }
        let mut map: BTreeMap<i64, EventMeta> = BTreeMap::new();
        for e in &self.db_events {
            put(&mut map, e.clone());
        }
        for e in &self.heard {
            put(&mut map, e.clone());
        }
        for e in &self.events {
            let meta = EventMeta {
                event_id: e.event_id,
                time: e.time.clone(),
                origin: "ram".to_string(),
                parity: e.parity.clone(),
            };
            put(&mut map, meta);
        }
        map.into_values().rev().collect()
    }
}

// ─────────────────────────── Ингест от mgaSerial ───────────────────────────

/// Сколько ждать ответа mgaSerial на команду: ответ обычно быстрее секунды; не
/// пришёл — считаем, что команда не дошла (и не повторяем её сами).
const REPLY_TIMEOUT: Duration = Duration::from_secs(5);

/// Соединение с mgaSerial (3490) для команд клиентов: поток для записи в него и
/// очередь ждущих ответа. Ответы приходят в том же потоке, что и телеметрия, по
/// порядку команд — раздаём их ждущим по очереди.
#[derive(Default)]
struct MgaLink {
    /// Для записи команд; None — соединения нет.
    writer: Option<TcpStream>,
    /// Почему соединения нет (для ответа клиенту).
    down: Option<String>,
    /// Когда пришла последняя строка (телеметрия или ответ).
    last_line: Option<Instant>,
    waiting: VecDeque<mpsc::Sender<MgaReply>>,
}

type SharedLink = Arc<Mutex<MgaLink>>;

/// Отправить mgaSerial `RELOAD` (один раз); ответ придёт в возвращённый канал.
/// Err — команда не отправлена (текст причины — клиенту).
fn send_reload(link: &SharedLink) -> Result<mpsc::Receiver<MgaReply>, String> {
    let mut guard = link.lock().unwrap();
    let l = &mut *guard; // поля — по отдельности (запись в writer, очередь waiting)
    let Some(w) = l.writer.as_mut() else {
        let why = l.down.clone().unwrap_or_else(|| "соединения ещё не было".into());
        return Err(format!("команда не отправлена: нет соединения с mgaSerial — {why}"));
    };
    if let Err(e) = w.write_all(b"RELOAD\n") {
        return Err(format!("команда не отправлена: ошибка записи в соединение с mgaSerial: {e}"));
    }
    let (tx, rx) = mpsc::channel();
    l.waiting.push_back(tx);
    Ok(rx)
}

/// Ответа нет за `REPLY_TIMEOUT` — что сказать клиенту.
fn reply_timeout_text(link: &SharedLink) -> String {
    let quiet = link
        .lock()
        .unwrap()
        .last_line
        .map_or(true, |t| t.elapsed() >= REPLY_TIMEOUT);
    let mut text = format!(
        "нет ответа mgaSerial за {} с — команда, видимо, не дошла",
        REPLY_TIMEOUT.as_secs()
    );
    if quiet {
        text += "; телеметрии тоже нет — mgaSerial, видимо, ещё не опрашивает прибор (прогрев)";
    }
    text
}

/// Ответ mgaSerial — первому ждущему (ждущих, что уже не ждут по таймауту, пропускаем).
fn deliver_reply(link: &SharedLink, reply: MgaReply) {
    eprintln!("mgaSerial: ответ {}: ok={} {}", reply.reply, reply.ok, reply.message);
    let mut l = link.lock().unwrap();
    while let Some(tx) = l.waiting.pop_front() {
        if tx.send(reply.clone()).is_ok() {
            return;
        }
    }
}

/// Соединение с mgaSerial пропало: команды слать некуда, ждущие ответа узнают об
/// этом по закрытому каналу.
fn link_down(link: &SharedLink, why: String) {
    let mut l = link.lock().unwrap();
    l.writer = None;
    l.down = Some(why);
    l.waiting.clear();
}

fn ingest_loop(source: String, store: Arc<Mutex<Store>>, link: SharedLink) {
    loop {
        match TcpStream::connect(&source) {
            Ok(mut stream) => {
                let _ = stream.set_read_timeout(Some(Duration::from_millis(500)));
                eprintln!("ingest: подключено к {source}");
                {
                    let mut l = link.lock().unwrap();
                    l.writer = stream.try_clone().ok();
                    if let Some(w) = &l.writer {
                        let _ = w.set_write_timeout(Some(Duration::from_secs(2)));
                    }
                    l.down = None;
                }
                let mut got_any = false;
                let mut acc: Vec<u8> = Vec::new();
                let mut buf = [0u8; 4096];
                let why = loop {
                    match stream.read(&mut buf) {
                        Ok(0) if !got_any => {
                            break "соединение сразу закрылось — у mgaSerial, видимо, уже 5 \
                                   клиентов (лимит)"
                                .to_string();
                        }
                        Ok(0) => break "mgaSerial закрыл соединение".to_string(),
                        Ok(n) => {
                            got_any = true;
                            acc.extend_from_slice(&buf[..n]);
                            while let Some(pos) = acc.iter().position(|&b| b == b'\n') {
                                let line: Vec<u8> = acc.drain(..=pos).collect();
                                let text = String::from_utf8_lossy(&line[..line.len() - 1]);
                                let text = text.trim();
                                if text.is_empty() {
                                    continue;
                                }
                                link.lock().unwrap().last_line = Some(Instant::now());
                                // Ответ на команду (поле reply) — ждущему клиенту, не в телеметрию.
                                if let Some(reply) = MgaReply::parse(text) {
                                    deliver_reply(&link, reply);
                                    continue;
                                }
                                if let Ok(s) = serde_json::from_str::<Sample>(text) {
                                    store.lock().unwrap().push(&s);
                                }
                            }
                        }
                        Err(ref e)
                            if e.kind() == std::io::ErrorKind::WouldBlock
                                || e.kind() == std::io::ErrorKind::TimedOut => {}
                        Err(e) => {
                            eprintln!("ingest: ошибка чтения: {e}");
                            break format!("ошибка чтения: {e}");
                        }
                    }
                };
                eprintln!("ingest: {why}");
                link_down(&link, why);
            }
            Err(e) => {
                eprintln!("ingest: не удалось подключиться к {source}: {e}");
                let why = if e.kind() == std::io::ErrorKind::ConnectionRefused {
                    "соединение отклонено — mgaSerial запущен без --debug (порта 3490 нет)".to_string()
                } else {
                    format!("не удалось подключиться к {source}: {e}")
                };
                link_down(&link, why);
            }
        }
        std::thread::sleep(Duration::from_secs(2));
    }
}

// ─────────────────────────── Загрузка калибровки ───────────────────────────

/// Записанный файл и его прежняя копия (`.bak`); None — файла раньше не было.
struct Written {
    path: PathBuf,
    backup: Option<PathBuf>,
}

/// Загрузка калибровки, ждущая ответа mgaSerial на RELOAD.
struct Upload {
    rx: mpsc::Receiver<MgaReply>,
    at: Instant,
    written: Vec<Written>,
}

/// Файл рядом с `path`: имя + суффикс (`gascalc.conf.bak`).
fn sibling(path: &Path, suffix: &str) -> PathBuf {
    let name = path
        .file_name()
        .map(|n| n.to_string_lossy().into_owned())
        .unwrap_or_default();
    path.with_file_name(format!("{name}{suffix}"))
}

/// Заменить файл целиком: запись во временный рядом, затем переименование поверх —
/// mgaSerial никогда не прочтёт наполовину записанный.
fn replace_file(path: &Path, data: &[u8]) -> std::io::Result<()> {
    let tmp = sibling(path, ".tmp");
    {
        let mut f = std::fs::File::create(&tmp)?;
        f.write_all(data)?;
        f.sync_all()?;
    }
    std::fs::rename(&tmp, path)
}

/// Записать новый текст файла; прежний — копией `.bak` рядом.
fn write_file(path: &Path, text: &str) -> std::io::Result<Written> {
    let backup = if path.exists() {
        let b = sibling(path, ".bak");
        std::fs::copy(path, &b)?;
        Some(b)
    } else {
        None
    };
    replace_file(path, text.as_bytes())?;
    Ok(Written {
        path: path.to_path_buf(),
        backup,
    })
}

/// Вернуть прежние файлы (из `.bak`; файла не было — удалить новый). Ошибки — текстом.
fn restore(written: &[Written]) -> Vec<String> {
    let mut errors = Vec::new();
    for w in written {
        let res = match &w.backup {
            Some(b) => std::fs::read(b).and_then(|data| replace_file(&w.path, &data)),
            None => std::fs::remove_file(&w.path),
        };
        if let Err(e) = res {
            errors.push(format!("{}: {e}", w.path.display()));
        }
    }
    errors
}

/// Действия загрузки калибровки — как они показываются в мониторе.
const ACT_CHECK: &str = "проверка калибровки";
const ACT_WRITE: &str = "запись файлов";
const ACT_RELOAD: &str = "перечитать конфиги";
const ACT_RESTORE: &str = "возврат прежних файлов";

/// Шаг загрузки калибровки для монитора.
fn step(action: &str, state: StepState, text: impl Into<String>) -> Response {
    Response::CalibStep {
        action: action.to_string(),
        state,
        text: text.into(),
    }
}

/// Отправить монитору шаги загрузки калибровки (и в журнал); false — клиент отвалился.
fn send_steps(out: &mut Out, peer: &str, steps: &[Response]) -> bool {
    for s in steps {
        match s {
            Response::CalibStep { action, state, text } => {
                eprintln!("клиент {peer}: калибровка — {action}: {state:?}: {text}")
            }
            Response::Calib { message, .. } => eprintln!("клиент {peer}: калибровка: {message}"),
            _ => {}
        }
        if send_json(out, s).is_err() {
            return false;
        }
    }
    true
}

/// Итог загрузки калибровки для монитора.
fn calib_done(ok: bool, message: &str) -> Response {
    Response::Calib {
        ok,
        message: message.to_string(),
    }
}

/// Вернуть прежние файлы — шаг для монитора.
fn restore_step(written: &[Written]) -> Response {
    let errors = restore(written);
    if errors.is_empty() {
        let names: Vec<String> = written
            .iter()
            .filter_map(|w| w.path.file_name().map(|n| n.to_string_lossy().into_owned()))
            .collect();
        step(ACT_RESTORE, StepState::Ok, format!("возвращены {}", names.join(", ")))
    } else {
        step(ACT_RESTORE, StepState::Failed, format!("не удалось: {}", errors.join("; ")))
    }
}

/// Начать загрузку калибровки: проверить (`calib::plan_upload`), записать файлы (если
/// есть что менять) и отправить mgaSerial RELOAD. Возвращает шаги для монитора и, если
/// RELOAD отправлен, загрузку, ждущую его ответа (иначе последний шаг — итог `Calib`).
/// Без связи с mgaSerial не пишем: не проверить, примет ли он файлы.
fn start_upload(
    gascalc: &Path,
    holds: &[GasHold],
    points: &[CalibPoint],
    link: &SharedLink,
) -> (Vec<Response>, Option<Upload>) {
    let fail = |action: &str, text: String, done: &str| {
        (vec![step(action, StepState::Failed, text), calib_done(false, done)], None)
    };
    const NOT_LOADED: &str = "калибровка не загружена — на приборе прежние файлы";

    // Проверка: текущие файлы прибора + данные монитора.
    let conf_text = match std::fs::read_to_string(gascalc) {
        Ok(t) => t,
        Err(e) => return fail(ACT_CHECK, format!("не прочитан {}: {e}", gascalc.display()), NOT_LOADED),
    };
    let points_path = gascalc.with_file_name("calib_points.csv");
    let points_text = match std::fs::read_to_string(&points_path) {
        Ok(t) => t,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => String::new(),
        Err(e) => {
            return fail(ACT_CHECK, format!("не прочитан {}: {e}", points_path.display()), NOT_LOADED)
        }
    };
    let plan = match calib::plan_upload(&conf_text, &points_text, holds, points) {
        Ok(p) => p,
        Err(errors) => return fail(ACT_CHECK, errors.join("\n"), NOT_LOADED),
    };
    let mut steps = vec![step(
        ACT_CHECK,
        StepState::Ok,
        if plan.warnings.is_empty() {
            "ошибок нет".to_string()
        } else {
            format!("ошибок нет; внимание:\n{}", plan.warnings.join("\n"))
        },
    )];
    if link.lock().unwrap().writer.is_none() {
        steps.push(step(
            ACT_WRITE,
            StepState::Failed,
            "нет связи с mgaSerial (запущен без --debug?) — файлы не записаны: без перечитывания \
             не проверить, примет ли он их",
        ));
        steps.push(calib_done(false, NOT_LOADED));
        return (steps, None);
    }

    // Запись — только изменившихся файлов.
    let mut written = Vec::new();
    let files = [(gascalc.to_path_buf(), plan.gascalc), (points_path, plan.points)];
    for (path, text) in files {
        let Some(text) = text else { continue };
        match write_file(&path, &text) {
            Ok(w) => written.push(w),
            Err(e) => {
                steps.push(step(ACT_WRITE, StepState::Failed, format!("{}: {e}", path.display())));
                if !written.is_empty() {
                    steps.push(restore_step(&written));
                }
                steps.push(calib_done(false, NOT_LOADED));
                return (steps, None);
            }
        }
    }
    steps.push(if written.is_empty() {
        step(ACT_WRITE, StepState::Ok, "без изменений — в приборе уже эта калибровка")
    } else {
        step(
            ACT_WRITE,
            StepState::Ok,
            format!("записано (прежние — копией .bak):\n{}", plan.summary.join("\n")),
        )
    });

    // Записано — mgaSerial перечитывает конфиги.
    match send_reload(link) {
        Ok(rx) => {
            steps.push(step(ACT_RELOAD, StepState::Running, "команда отправлена, ждём ответ mgaSerial"));
            (
                steps,
                Some(Upload {
                    rx,
                    at: Instant::now(),
                    written,
                }),
            )
        }
        Err(e) => {
            steps.push(step(ACT_RELOAD, StepState::Failed, e));
            if !written.is_empty() {
                steps.push(restore_step(&written));
            }
            steps.push(calib_done(false, NOT_LOADED));
            (steps, None)
        }
    }
}

/// RELOAD после загрузки ответил: применено — итог; не применено или ответа нет —
/// прежние файлы возвращаются (на диске то, что работает).
fn finish_upload(u: Upload, ok: bool, reply: String) -> Vec<Response> {
    if ok {
        return vec![
            step(ACT_RELOAD, StepState::Ok, format!("применено: {reply}")),
            calib_done(true, "калибровка загружена и применена"),
        ];
    }
    let mut steps = vec![step(ACT_RELOAD, StepState::Failed, format!("не применено: {reply}"))];
    if !u.written.is_empty() {
        steps.push(restore_step(&u.written));
    }
    steps.push(calib_done(false, "калибровка не применена — работает прежний конфиг"));
    steps
}

/// Калибровка, которая сейчас в приборе: gascalc.conf (обязателен), calib_points.csv и
/// calib_points_harg.csv (нет — пусто / None) — разобранная и как есть.
fn read_device_calib(gascalc: &Path) -> DeviceCalib {
    let read = |name: &str| -> Result<Option<String>, String> {
        let path = gascalc.with_file_name(name);
        match std::fs::read_to_string(&path) {
            Ok(t) => Ok(Some(t)),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(format!("не прочитан {}: {e}", path.display())),
        }
    };
    let conf = match std::fs::read_to_string(gascalc) {
        Ok(t) => t,
        Err(e) => {
            return DeviceCalib {
                error: Some(format!("не прочитан {}: {e}", gascalc.display())),
                ..Default::default()
            }
        }
    };
    let (points, harg) = match (read("calib_points.csv"), read("calib_points_harg.csv")) {
        (Ok(p), Ok(h)) => (p.unwrap_or_default(), h),
        (Err(e), _) | (_, Err(e)) => {
            return DeviceCalib {
                error: Some(e),
                ..Default::default()
            }
        }
    };
    DeviceCalib::from_files(&conf, &points, harg)
}

// ─────────────────────────── Объявление в реестре ───────────────────────────

/// Раз в `registry::ANNOUNCE_EVERY` сообщать реестру (poll_registry) ключ прибора,
/// имя хоста и IPv4 интерфейса `iface` — по ним монитор находит агента в «Приборах».
/// В журнал — только смена состояния, чтобы не писать каждые 10 с.
fn announce_loop(registry_addr: String, iface: String, key: String) {
    let mut last_status = String::new();
    loop {
        let host = netif::hostname();
        let status = match netif::ipv4_of(&iface) {
            Some(ip) => match registry::announce(&registry_addr, &key, &host, &ip.to_string()) {
                Ok(()) => format!("реестр {registry_addr}: объявлен {host} {ip}"),
                Err(e) => format!("реестр {registry_addr}: недоступен ({e})"),
            },
            None => format!("реестр: у интерфейса {iface} нет IPv4-адреса — не объявляюсь"),
        };
        if status != last_status {
            eprintln!("{status}");
            last_status = status;
        }
        std::thread::sleep(registry::ANNOUNCE_EVERY);
    }
}

// ─────────────────────────── Эвикция по таймеру ───────────────────────────

fn eviction_loop(store: Arc<Mutex<Store>>) {
    loop {
        std::thread::sleep(EVICT_EVERY);
        let (events, rows, bytes) = {
            let mut st = store.lock().unwrap();
            st.evict_old(RETAIN);
            st.mem_stats()
        };
        eprintln!("ОЗУ: событий {events}, строк {rows}, ~{} КБ", bytes / 1024);
    }
}

// ─────────────────────────── Сервер 3491 ───────────────────────────

fn send_json(out: &mut impl Write, resp: &Response) -> std::io::Result<()> {
    let mut s = serde_json::to_string(resp).unwrap_or_default();
    s.push('\n');
    out.write_all(s.as_bytes())
}

/// «Сырая» Sample-строка — формат mgaSerial.
fn send_raw(out: &mut impl Write, sample: &Sample) -> std::io::Result<()> {
    let mut s = serde_json::to_string(sample).unwrap_or_default();
    s.push('\n');
    out.write_all(s.as_bytes())
}

/// Длины циклов из gascalc.conf — читается при каждом запросе (после RELOAD значения
/// могли смениться). Нет файла — причина в `error`.
fn read_cycle_lengths(path: &Path) -> CycleLengths {
    match std::fs::read_to_string(path) {
        Ok(text) => {
            let c = CycleLengths::parse(&text);
            eprintln!(
                "Config: {} — CYCLE_LENGTH {:?} с, CYCLE_LENGTH_2 {:?} с",
                path.display(),
                c.odd_s,
                c.even_s
            );
            c
        }
        Err(e) => {
            eprintln!("Config: {}: {e}", path.display());
            CycleLengths {
                error: Some(format!("{}: {e}", path.display())),
                ..Default::default()
            }
        }
    }
}

/// Анализ хроматограммы цикла из mgaplot2.db (только чтение, короткие запросы).
/// Ошибка чтения не роняет агента — уходит монитору статусом Error с текстом.
fn read_analysis(db_path: &str, event_id: i64) -> Analysis {
    let t0 = Instant::now();
    let a = match db::open_ro(db_path).and_then(|c| db::load_analysis(&c, event_id)) {
        Ok(a) => a,
        Err(e) => Analysis {
            event_id,
            status: AnalysisStatus::Error,
            error: Some(format!("mgaplot2.db: {e}")),
            ..Default::default()
        },
    };
    eprintln!(
        "Analysis {event_id}: {:?}, пиков {}, точек сигнала {}, corrected {}, {:.2} с",
        a.status,
        a.peaks.len(),
        a.raw.len(),
        a.corrected.len(),
        t0.elapsed().as_secs_f64()
    );
    a
}

/// Перечитать последние события из eventslist: список свежий, а чётность циклов
/// (пишется в конце цикла) подтягивается, как только записалась. Не вышло — прежний.
fn refresh_db_events(store: &Arc<Mutex<Store>>, db_path: &str) {
    match db::open_ro(db_path).and_then(|c| db::load_event_list(&c, DB_EVENTS)) {
        Ok(list) => store.lock().unwrap().db_events = list,
        Err(e) => eprintln!("eventslist: {e}"),
    }
}

/// Ответ на Get: весь замер сжимается перед отправкой и уходит одним ответом
/// `Packed`. Если замера нет в ОЗУ — грузим из БД ОДНИМ запросом и кэшируем в ОЗУ;
/// повторные Get (и «обновить загрузку») отдаются из памяти, без запросов к БД.
fn serve_measurement(
    out: &mut Out,
    store: &Arc<Mutex<Store>>,
    db_path: &str,
    event_id: i64,
) -> std::io::Result<()> {
    // Почему замер пуст — уходит монитору в ответе (журнал агента на приборе
    // оператору не виден).
    let mut note: Option<String> = None;
    if !store.lock().unwrap().has_event(event_id) {
        // Время чтения — в журнал: без индекса по sensors.event_id большая БД
        // читается долго (весь sensors перебирается на каждый запрос).
        let t0 = Instant::now();
        match db::open_ro(db_path) {
            Ok(conn) => match db::load_event_points(&conn, event_id) {
                // Кэшируем только НЕпустой результат — иначе повтор/«обновить»
                // навсегда упрутся в пустой буфер в ОЗУ.
                Ok((points, table)) if !points.is_empty() => {
                    let n = points.len();
                    let mut st = store.lock().unwrap();
                    let time = st.db_event_time(event_id);
                    st.insert_loaded(event_id, time, points, table);
                    eprintln!(
                        "Get {event_id}: загружено из БД ({table}) {n} точек за {:.1} с",
                        t0.elapsed().as_secs_f64()
                    );
                }
                Ok(_) => {
                    // Пусто: что реально лежит в sensors и plot для этого события.
                    note = Some(match db::diagnose_event(&conn, event_id) {
                        Ok(d) => format!(
                            "в mgaplot2.db нет точек этого замера ({d}) — возможно, mgaSerial их уже удалил"
                        ),
                        Err(e) => format!("в mgaplot2.db точек нет; диагностика не удалась: {e}"),
                    });
                }
                Err(e) => note = Some(format!("ошибка чтения mgaplot2.db: {e}")),
            },
            Err(e) => note = Some(format!("не открыть mgaplot2.db ({db_path}): {e}")),
        }
        if let Some(n) = note.as_mut() {
            n.push_str(&format!(" [чтение {:.1} с]", t0.elapsed().as_secs_f64()));
        }
    }

    // Сжатие — под замком хранилища, но это миллисекунды (цикл ≈ 0,1 МБ на выходе).
    let ((rows, data), table, mut parity) = {
        let mut st = store.lock().unwrap();
        st.touch(event_id);
        st.pack(event_id)
    };
    // Чётность завершённого цикла — из eventslist.variant. Пишется в конце цикла:
    // пока NULL — не запоминаем, при следующем запросе перечитаем.
    if parity.is_none() {
        if let Ok(Some(p)) = db::open_ro(db_path).and_then(|c| db::event_parity(&c, event_id)) {
            store.lock().unwrap().set_parity(event_id, p.clone());
            parity = Some(p);
        }
    }
    let mut packed = Packed::new(event_id, (rows, data));
    packed.table = table.map(str::to_string);
    packed.parity = parity;
    if rows == 0 {
        packed.note = note.or_else(|| Some("замера нет ни в памяти агента, ни в mgaplot2.db".into()));
        eprintln!("Get {event_id}: пусто — {}", packed.note.as_deref().unwrap_or(""));
    } else {
        eprintln!("Get {event_id}: {rows} строк, {} КБ hex", packed.data.len() / 1024);
    }
    send_json(out, &Response::Packed(packed))
}

/// Один клиент (монитор). `key` — ключ прибора: уходит в ответе на Init, чтобы
/// монитор связал данные с прибором, а не с IP.
fn handle_client(
    mut stream: TcpStream,
    store: Arc<Mutex<Store>>,
    link: SharedLink,
    db_path: String,
    gascalc: PathBuf,
    key: String,
) {
    let peer = stream
        .peer_addr()
        .map(|a| a.to_string())
        .unwrap_or_else(|_| "?".into());
    eprintln!("клиент подключился: {peer}");
    let _ = stream.set_read_timeout(Some(Duration::from_millis(150)));
    // Клиенту пишем через zlib (один поток на соединение), запросы читаем из `stream`.
    let mut out: Out = match stream.try_clone() {
        Ok(s) => link_writer(s),
        Err(e) => {
            eprintln!("клиент {peer}: {e}");
            return;
        }
    };

    let mut acc: Vec<u8> = Vec::new();
    let mut buf = [0u8; 8192];
    // Состояние автопересылки текущего замера. До Init не шлём ничего: начало
    // замера клиент получает пачкой в ответе на Init.
    let mut initialized = false;
    let mut live_event: Option<i64> = None;
    let mut live_cursor: u64 = 0;
    // Отправленная этим клиентом команда RELOAD: канал ответа и когда отправлена.
    let mut reload: Option<(mpsc::Receiver<MgaReply>, Instant)> = None;
    // Загрузка калибровки этого клиента, ждущая ответа mgaSerial на RELOAD.
    let mut upload: Option<Upload> = None;

    loop {
        // Писали ли что-то клиенту на этом проходе (тогда в конце — sync flush).
        let mut dirty = false;

        // 1) Запросы клиента (неблокирующе по таймауту чтения).
        match stream.read(&mut buf) {
            Ok(0) => break,
            Ok(n) => {
                acc.extend_from_slice(&buf[..n]);
                while let Some(pos) = acc.iter().position(|&b| b == b'\n') {
                    let line: Vec<u8> = acc.drain(..=pos).collect();
                    let text = String::from_utf8_lossy(&line[..line.len() - 1]);
                    let text = text.trim();
                    if text.is_empty() {
                        continue;
                    }
                    match serde_json::from_str::<Request>(text) {
                        Ok(Request::Init) => {
                            refresh_db_events(&store, &db_path);
                            // Список + всё накопленное по текущему замеру одной
                            // пачкой; курсор живого потока — сразу за пачкой
                            // (под тем же замком).
                            let (events, live) = {
                                let st = store.lock().unwrap();
                                live_event = st.live;
                                live_cursor = 0;
                                let live = st.live_snapshot().map(|(id, packed, next, parity)| {
                                    live_cursor = next;
                                    let mut p = Packed::new(id, packed);
                                    p.parity = parity;
                                    p
                                });
                                (st.events_list(), live)
                            };
                            initialized = true;
                            if let Some(p) = &live {
                                eprintln!(
                                    "Init {peer}: замер {} — {} строк, {} КБ hex",
                                    p.event_id,
                                    p.rows,
                                    p.data.len() / 1024
                                );
                            }
                            let init = Response::Init {
                                key: key.clone(),
                                host: netif::hostname(),
                                events,
                                live,
                            };
                            if send_json(&mut out, &init).is_err() {
                                return;
                            }
                            dirty = true;
                        }
                        Ok(Request::Events) => {
                            refresh_db_events(&store, &db_path);
                            let events = store.lock().unwrap().events_list();
                            if send_json(&mut out, &Response::Events { events }).is_err() {
                                return;
                            }
                            dirty = true;
                        }
                        Ok(Request::Get { event_id }) => {
                            if serve_measurement(&mut out, &store, &db_path, event_id).is_err() {
                                return;
                            }
                            dirty = true;
                        }
                        Ok(Request::Analysis { event_id }) => {
                            let resp = Response::Analysis(Box::new(read_analysis(&db_path, event_id)));
                            if send_json(&mut out, &resp).is_err() {
                                return;
                            }
                            dirty = true;
                        }
                        Ok(Request::UploadCalib { holds, points }) => {
                            eprintln!(
                                "клиент {peer}: загрузка калибровки — времён {}, точек {}",
                                holds.len(),
                                points.len()
                            );
                            let steps = if upload.is_some() || reload.is_some() {
                                vec![calib_done(
                                    false,
                                    "предыдущая команда ещё ждёт ответа mgaSerial — повторите \
                                     чуть позже",
                                )]
                            } else {
                                let (steps, pending) =
                                    start_upload(&gascalc, &holds, &points, &link);
                                upload = pending;
                                steps
                            };
                            if !send_steps(&mut out, &peer, &steps) {
                                return;
                            }
                            dirty = true;
                        }
                        Ok(Request::DownloadCalib) => {
                            let d = read_device_calib(&gascalc);
                            eprintln!(
                                "клиент {peer}: калибровка прибора — времён {}, точек {}, \
                                 пропущено строк {}{}",
                                d.holds.len(),
                                d.points.len(),
                                d.skipped.len(),
                                d.error.as_ref().map_or(String::new(), |e| format!(", {e}"))
                            );
                            let resp = Response::DeviceCalib(Box::new(d));
                            if send_json(&mut out, &resp).is_err() {
                                return;
                            }
                            dirty = true;
                        }
                        Ok(Request::Config) => {
                            let resp = Response::Config(read_cycle_lengths(&gascalc));
                            if send_json(&mut out, &resp).is_err() {
                                return;
                            }
                            dirty = true;
                        }
                        Ok(Request::Reload) => {
                            // Один раз на нажатие; пока ждём ответ — повтор не шлём.
                            if reload.is_some() {
                                eprintln!("клиент {peer}: RELOAD уже ждёт ответа — повтор пропущен");
                                continue;
                            }
                            eprintln!("клиент {peer}: RELOAD → mgaSerial");
                            match send_reload(&link) {
                                Ok(rx) => reload = Some((rx, Instant::now())),
                                Err(message) => {
                                    eprintln!("клиент {peer}: {message}");
                                    let resp = Response::Reload { ok: false, message };
                                    if send_json(&mut out, &resp).is_err() {
                                        return;
                                    }
                                    dirty = true;
                                }
                            }
                        }
                        Err(_) => {} // кривые строки игнорируем
                    }
                }
            }
            Err(ref e)
                if e.kind() == std::io::ErrorKind::WouldBlock
                    || e.kind() == std::io::ErrorKind::TimedOut => {}
            Err(_) => break,
        }

        // 1б) Ответ mgaSerial на RELOAD этого клиента — как есть; нет за
        // REPLY_TIMEOUT или соединение пропало — сообщаем, команду не повторяем.
        let reply = reload.as_ref().and_then(|(rx, at)| match rx.try_recv() {
            Ok(r) => Some(Response::Reload {
                ok: r.ok,
                message: r.message,
            }),
            Err(mpsc::TryRecvError::Disconnected) => Some(Response::Reload {
                ok: false,
                message: "соединение с mgaSerial пропало до ответа — команда могла не дойти"
                    .into(),
            }),
            Err(mpsc::TryRecvError::Empty) if at.elapsed() >= REPLY_TIMEOUT => {
                Some(Response::Reload {
                    ok: false,
                    message: reply_timeout_text(&link),
                })
            }
            Err(mpsc::TryRecvError::Empty) => None,
        });
        if let Some(resp) = reply {
            reload = None;
            if send_json(&mut out, &resp).is_err() {
                return;
            }
            dirty = true;
        }

        // 1в) Ответ mgaSerial на RELOAD после загрузки калибровки; не применил, ответа
        // нет за REPLY_TIMEOUT или связь пропала — прежние файлы возвращаются.
        let done = upload.as_ref().and_then(|u| match u.rx.try_recv() {
            Ok(r) => Some((r.ok, r.message)),
            Err(mpsc::TryRecvError::Disconnected) => {
                Some((false, "соединение с mgaSerial пропало до ответа".to_string()))
            }
            Err(mpsc::TryRecvError::Empty) if u.at.elapsed() >= REPLY_TIMEOUT => {
                Some((false, reply_timeout_text(&link)))
            }
            Err(mpsc::TryRecvError::Empty) => None,
        });
        if let Some((ok, reply)) = done {
            if let Some(u) = upload.take() {
                if !send_steps(&mut out, &peer, &finish_upload(u, ok, reply)) {
                    return;
                }
                dirty = true;
            }
        }

        // 2) Автопересылка новых точек текущего замера (как mgaSerial) — после Init.
        let fresh: Vec<Sample> = if !initialized {
            Vec::new()
        } else {
            let st = store.lock().unwrap();
            if st.live != live_event {
                live_event = st.live;
                live_cursor = 0; // начался новый замер — отдаём с его начала
            }
            match live_event {
                Some(id) => {
                    let mut fresh = st.points_from(id, live_cursor);
                    // Чётность — свойство цикла, в сжатом хранилище её нет: добавляем
                    // к пересылаемым отсчётам, как только она известна.
                    if let Some(p) = st.parity_of(id) {
                        for s in &mut fresh {
                            s.cycle_parity = Some(p.clone());
                        }
                    }
                    fresh
                }
                None => Vec::new(),
            }
        };
        if !fresh.is_empty() {
            live_cursor += fresh.len() as u64;
            for s in &fresh {
                if send_raw(&mut out, s).is_err() {
                    return;
                }
            }
            dirty = true;
        }

        // 3) Порцию — клиенту сразу: sync flush, чтобы она распаковалась, не
        // дожидаясь следующей (пустой flush не шлём — он тоже стоит байт).
        if dirty && out.flush().is_err() {
            break;
        }
    }
    eprintln!("клиент отключился: {peer}");
}

// ─────────────────────────── main ───────────────────────────

fn arg_value(args: &[String], key: &str) -> Option<String> {
    args.iter().position(|a| a == key).and_then(|i| args.get(i + 1).cloned())
}

/// `mgakey` рядом с исполняемым файлом агента (не в текущей папке — она зависит
/// от того, откуда запустили).
fn default_key_path() -> PathBuf {
    std::env::current_exe()
        .ok()
        .and_then(|exe| exe.parent().map(|dir| dir.join("mgakey")))
        .unwrap_or_else(|| PathBuf::from("mgakey"))
}

fn main() {
    let args: Vec<String> = std::env::args().collect();
    eprintln!("poll_agent {}", env!("CARGO_PKG_VERSION"));
    let db_path = match arg_value(&args, "--db") {
        Some(p) => p,
        None => {
            eprintln!("Нужен путь к БД: poll_agent --db <mgaplot2.db> [--source ip:port] [--listen ip:port]");
            std::process::exit(2);
        }
    };
    let source = arg_value(&args, "--source").unwrap_or_else(|| "127.0.0.1:3490".to_string());
    let listen = arg_value(&args, "--listen").unwrap_or_else(|| "0.0.0.0:3491".to_string());
    let registry_addr =
        arg_value(&args, "--registry").unwrap_or_else(|| registry::DEFAULT_REGISTRY.to_string());
    let iface = arg_value(&args, "--iface").unwrap_or_else(|| "sup".to_string());
    // gascalc.conf mgaSerial (длины циклов) — по умолчанию рядом с mgaplot2.db.
    let gascalc = arg_value(&args, "--gascalc").map(PathBuf::from).unwrap_or_else(|| {
        Path::new(&db_path)
            .parent()
            .unwrap_or(Path::new("."))
            .join("gascalc.conf")
    });

    // Ключ прибора: создаётся один раз и дальше только читается. Без постоянного
    // ключа не стартуем — иначе прибор после перезапуска стал бы «другим».
    let key_path = arg_value(&args, "--key-file")
        .map(PathBuf::from)
        .unwrap_or_else(default_key_path);
    let key = match devkey::load_or_create(&key_path) {
        Ok((k, true)) => {
            eprintln!("mgakey: создан ключ прибора {k} ({})", key_path.display());
            k
        }
        Ok((k, false)) => {
            eprintln!("mgakey: ключ прибора {k} ({})", key_path.display());
            k
        }
        Err(e) => {
            eprintln!("mgakey {}: {e}", key_path.display());
            std::process::exit(1);
        }
    };

    {
        let key = key.clone();
        std::thread::spawn(move || announce_loop(registry_addr, iface, key));
    }

    let mut store = Store::new();
    // При старте — последние 30 событий из eventslist.
    match db::open_ro(&db_path).and_then(|c| db::load_event_list(&c, DB_EVENTS)) {
        Ok(list) => {
            eprintln!("eventslist: прочитано {} записей", list.len());
            store.db_events = list;
        }
        Err(e) => eprintln!("Не удалось прочитать eventslist из {db_path}: {e}"),
    }
    let store = Arc::new(Mutex::new(store));
    // Соединение с mgaSerial для команд клиентов (RELOAD).
    let link: SharedLink = Arc::new(Mutex::new(MgaLink::default()));

    {
        let store = store.clone();
        let link = link.clone();
        std::thread::spawn(move || ingest_loop(source.clone(), store, link));
    }
    {
        let store = store.clone();
        std::thread::spawn(move || eviction_loop(store));
    }

    let listener = match TcpListener::bind(&listen) {
        Ok(l) => l,
        Err(e) => {
            eprintln!("Не удалось занять {listen}: {e}");
            std::process::exit(1);
        }
    };
    eprintln!("poll_agent: слушаю {listen}, БД {db_path}");

    for conn in listener.incoming() {
        match conn {
            Ok(stream) => {
                let store = store.clone();
                let link = link.clone();
                let db_path = db_path.clone();
                let gascalc = gascalc.clone();
                let key = key.clone();
                std::thread::spawn(move || handle_client(stream, store, link, db_path, gascalc, key));
            }
            Err(e) => eprintln!("accept: {e}"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{BufRead, BufReader};
    use std::net::TcpListener;

    fn reply(ok: bool, message: &str) -> MgaReply {
        MgaReply {
            reply: "RELOAD".into(),
            ok,
            message: message.into(),
        }
    }

    /// Запись файла калибровки: прежний — в .bak, новый — целиком; возврат —
    /// прежнее содержимое (а файл, которого не было, удаляется).
    #[test]
    fn write_and_restore_files() {
        let dir = std::env::temp_dir().join(format!("agent-calib-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let conf = dir.join("gascalc.conf");
        let csv = dir.join("calib_points.csv");
        let _ = std::fs::remove_file(&csv);
        std::fs::write(&conf, "HOLD_TIME=1 2 3 4 5 6\n").unwrap();

        let w1 = write_file(&conf, "HOLD_TIME = 2 3 4 5 6 7\n").unwrap();
        let w2 = write_file(&csv, "gas,area,ppm\nCO,1,2\n").unwrap();
        assert_eq!(std::fs::read_to_string(&conf).unwrap(), "HOLD_TIME = 2 3 4 5 6 7\n");
        assert_eq!(
            std::fs::read_to_string(dir.join("gascalc.conf.bak")).unwrap(),
            "HOLD_TIME=1 2 3 4 5 6\n"
        );
        assert!(w2.backup.is_none());
        assert!(!dir.join("gascalc.conf.tmp").exists(), "временный файл переименован");

        assert!(restore(&[w1, w2]).is_empty());
        assert_eq!(std::fs::read_to_string(&conf).unwrap(), "HOLD_TIME=1 2 3 4 5 6\n");
        assert!(!csv.exists(), "файла не было — удалён");
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// RELOAD уходит в соединение с mgaSerial строкой `RELOAD\n`; ответы — ждущим по
    /// очереди (бросившие ждать пропускаются); без соединения — причина.
    #[test]
    fn reload_goes_to_mgaserial_and_reply_back() {
        let link: SharedLink = Arc::new(Mutex::new(MgaLink::default()));
        let err = send_reload(&link).unwrap_err();
        assert!(err.contains("нет соединения"), "{err}");

        // «mgaSerial»: слушает, принимает соединение агента.
        let server = TcpListener::bind("127.0.0.1:0").unwrap();
        let agent_side = TcpStream::connect(server.local_addr().unwrap()).unwrap();
        let (mga_side, _) = server.accept().unwrap();
        link.lock().unwrap().writer = Some(agent_side);

        let first = send_reload(&link).unwrap();
        let second = send_reload(&link).unwrap();
        let mut lines = BufReader::new(mga_side);
        let mut line = String::new();
        lines.read_line(&mut line).unwrap();
        assert_eq!(line, "RELOAD\n");

        // Первый перестал ждать (таймаут) — его ответ достаётся следующему.
        drop(first);
        deliver_reply(&link, reply(false, "в gascalc.conf нет HOLD_TIME"));
        assert_eq!(second.try_recv().unwrap(), reply(false, "в gascalc.conf нет HOLD_TIME"));
        assert!(link.lock().unwrap().waiting.is_empty());

        // Соединение пропало — ждущий узнаёт по закрытому каналу, новые — причину.
        let third = send_reload(&link).unwrap();
        link_down(&link, "mgaSerial закрыл соединение".into());
        assert_eq!(third.try_recv(), Err(mpsc::TryRecvError::Disconnected));
        let err = send_reload(&link).unwrap_err();
        assert!(err.contains("mgaSerial закрыл соединение"), "{err}");
    }
}
