//! poll_agent — посредник между mgaSerial и клиентами harg-monitor.
//!
//! Поток данных:
//!   mgaSerial ──TCP 3490──► poll_agent (ОЗУ + чтение mgaplot2.db) ──TCP 3491──► harg-monitor
//!
//! На порту 3491 каждому клиенту агент:
//!   • автоматически шлёт «сырые» Sample-строки текущего замера (как mgaSerial),
//!     включая уже накопленные точки при подключении;
//!   • отвечает на запросы Events / Get (исторические замеры порциями по 50).
//!
//! Запуск: poll_agent --db <путь к mgaplot2.db> [--source 127.0.0.1:3490] [--listen 0.0.0.0:3491]

use std::collections::{BTreeMap, VecDeque};
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use broadcast_monitor::db;
use broadcast_monitor::proto::{ChunkPoint, EventMeta, Request, Response};
use broadcast_monitor::sample::Sample;

/// Размер порции точек в ответе на Get.
const CHUNK: usize = 50;
/// Предохранитель на число событий в ОЗУ (основная эвикция — по таймеру 12 ч).
const SAFE_MAX_EVENTS: usize = 200;
/// Сколько метаданных услышанных событий держим в списке.
const HEARD_CAP: usize = 100;
/// Предохранитель: максимум точек на событие в ОЗУ.
const MAX_POINTS: usize = 200_000;
/// Через сколько без активности событие удаляется из ОЗУ.
const RETAIN: Duration = Duration::from_secs(12 * 3600);
/// Период проверки эвикции.
const EVICT_EVERY: Duration = Duration::from_secs(600);

// ─────────────────────────── ОЗУ-хранилище ───────────────────────────

struct EventBuf {
    event_id: i64,
    /// Время начала: услышанное — локальное "ЧЧ:ММ:СС", подгруженное — `ts` из БД.
    time: String,
    points: VecDeque<Sample>,
    /// Сколько точек отброшено с начала — для абсолютной индексации стрима.
    dropped: u64,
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
    /// События из БД, прочитанные при старте (последние 30).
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
        if s.event_id < 0 {
            return;
        }
        self.live = Some(s.event_id);
        if let Some(ev) = self.events.iter_mut().find(|e| e.event_id == s.event_id) {
            ev.points.push_back(s.clone());
            ev.last_touch = Instant::now();
            if ev.points.len() > MAX_POINTS {
                ev.points.pop_front();
                ev.dropped += 1;
            }
        } else {
            if self.events.len() >= SAFE_MAX_EVENTS {
                self.events.pop_front();
            }
            let time = chrono::Local::now().format("%H:%M:%S").to_string();
            let mut points = VecDeque::new();
            points.push_back(s.clone());
            self.events.push_back(EventBuf {
                event_id: s.event_id,
                time: time.clone(),
                points,
                dropped: 0,
                last_touch: Instant::now(),
            });
            // Запоминаем в списке услышанного (переживёт эвикцию буфера).
            self.heard.push_back(EventMeta {
                event_id: s.event_id,
                time,
                origin: "ram".to_string(),
            });
            while self.heard.len() > HEARD_CAP {
                self.heard.pop_front();
            }
        }
    }

    /// Положить подгруженный из БД замер в ОЗУ (исторический — не меняет `live`).
    fn insert_loaded(&mut self, event_id: i64, time: String, points: Vec<Sample>) {
        if self.has_event(event_id) {
            return;
        }
        if self.events.len() >= SAFE_MAX_EVENTS {
            self.events.pop_front();
        }
        let mut dq: VecDeque<Sample> = points.into_iter().collect();
        let mut dropped = 0u64;
        while dq.len() > MAX_POINTS {
            dq.pop_front();
            dropped += 1;
        }
        self.events.push_back(EventBuf {
            event_id,
            time,
            points: dq,
            dropped,
            last_touch: Instant::now(),
        });
    }

    /// Время события из снимка eventslist (для подписи подгруженного замера).
    fn db_event_time(&self, event_id: i64) -> String {
        self.db_events
            .iter()
            .find(|e| e.event_id == event_id)
            .map(|e| e.time.clone())
            .unwrap_or_else(|| chrono::Local::now().format("%H:%M:%S").to_string())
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

    /// Все точки события (для ответа на Get из ОЗУ).
    fn points_all(&self, event_id: i64) -> Vec<Sample> {
        self.find(event_id)
            .map(|e| e.points.iter().cloned().collect())
            .unwrap_or_default()
    }

    /// Точки события начиная с абсолютного индекса `abs_cursor` (для автострима).
    fn points_from(&self, event_id: i64, abs_cursor: u64) -> Vec<Sample> {
        match self.find(event_id) {
            Some(e) => {
                let start = abs_cursor.saturating_sub(e.dropped) as usize;
                if start >= e.points.len() {
                    Vec::new()
                } else {
                    e.points.iter().skip(start).cloned().collect()
                }
            }
            None => Vec::new(),
        }
    }

    /// Список событий: БД-снимок + услышанные + буферы в ОЗУ, без дублей по
    /// event_id, новые первыми.
    fn events_list(&self) -> Vec<EventMeta> {
        let mut map: BTreeMap<i64, EventMeta> = BTreeMap::new();
        for e in &self.db_events {
            map.insert(e.event_id, e.clone());
        }
        for e in &self.heard {
            map.insert(e.event_id, e.clone());
        }
        for e in &self.events {
            map.insert(
                e.event_id,
                EventMeta {
                    event_id: e.event_id,
                    time: e.time.clone(),
                    origin: "ram".to_string(),
                },
            );
        }
        map.into_values().rev().collect()
    }
}

// ─────────────────────────── Ингест от mgaSerial ───────────────────────────

fn ingest_loop(source: String, store: Arc<Mutex<Store>>) {
    loop {
        match TcpStream::connect(&source) {
            Ok(mut stream) => {
                let _ = stream.set_read_timeout(Some(Duration::from_millis(500)));
                eprintln!("ingest: подключено к {source}");
                let mut acc: Vec<u8> = Vec::new();
                let mut buf = [0u8; 4096];
                loop {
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
                            break;
                        }
                    }
                }
            }
            Err(e) => eprintln!("ingest: не удалось подключиться к {source}: {e}"),
        }
        std::thread::sleep(Duration::from_secs(2));
    }
}

// ─────────────────────────── Эвикция по таймеру ───────────────────────────

fn eviction_loop(store: Arc<Mutex<Store>>) {
    loop {
        std::thread::sleep(EVICT_EVERY);
        store.lock().unwrap().evict_old(RETAIN);
    }
}

// ─────────────────────────── Сервер 3491 ───────────────────────────

fn send_json(stream: &mut TcpStream, resp: &Response) -> std::io::Result<()> {
    let mut s = serde_json::to_string(resp).unwrap_or_default();
    s.push('\n');
    stream.write_all(s.as_bytes())
}

/// «Сырая» Sample-строка — формат mgaSerial.
fn send_raw(stream: &mut TcpStream, sample: &Sample) -> std::io::Result<()> {
    let mut s = serde_json::to_string(sample).unwrap_or_default();
    s.push('\n');
    stream.write_all(s.as_bytes())
}

fn to_chunk(s: &Sample) -> ChunkPoint {
    ChunkPoint {
        cycle_time: s.cycle_time,
        sns1: s.sns1,
        sns2: s.sns2,
        sns2_temp: s.sns2_temp,
        column_temp: s.column_temp,
        pressure: s.pressure,
    }
}

/// Ответ на Get: все точки замера порциями по CHUNK, затем Done.
/// Если замера нет в ОЗУ — грузим из БД ОДНИМ запросом и кэшируем в ОЗУ;
/// повторные Get (и «обновить загрузку») отдаются из памяти, без запросов к БД.
fn serve_measurement(
    stream: &mut TcpStream,
    store: &Arc<Mutex<Store>>,
    db_path: &str,
    event_id: i64,
) -> std::io::Result<()> {
    if !store.lock().unwrap().has_event(event_id) {
        match db::open_ro(db_path) {
            Ok(conn) => match db::load_event_points(&conn, event_id) {
                // Кэшируем только НЕпустой результат — иначе повтор/«обновить»
                // навсегда упрутся в пустой буфер в ОЗУ.
                Ok(points) if !points.is_empty() => {
                    let n = points.len();
                    let mut st = store.lock().unwrap();
                    let time = st.db_event_time(event_id);
                    st.insert_loaded(event_id, time, points);
                    eprintln!("Get {event_id}: загружено из БД {n} точек");
                }
                Ok(_) => {
                    // Пусто: печатаем, что реально лежит в sensors для этого события.
                    match db::diagnose_event(&conn, event_id) {
                        Ok((total, params)) => eprintln!(
                            "Get {event_id}: реконструкция пуста; sensors строк={total}, params={params:?}"
                        ),
                        Err(e) => eprintln!("Get {event_id}: пусто; диагностика не удалась: {e}"),
                    }
                }
                Err(e) => eprintln!("Get {event_id}: ошибка чтения точек: {e}"),
            },
            Err(e) => eprintln!("Get {event_id}: не удалось открыть БД: {e}"),
        }
    }

    let points = {
        let mut st = store.lock().unwrap();
        st.touch(event_id);
        st.points_all(event_id)
    };

    for ch in points.chunks(CHUNK) {
        // Оператор переключился на другой замер → клиент прислал новый запрос.
        // Прерываем отдачу текущего, не шлём Done; новый запрос обработает
        // основной цикл handle_client. Клиент сам отбрасывает недогруженное.
        if client_has_new_request(stream) {
            return Ok(());
        }
        let resp = Response::Chunk {
            event_id,
            points: ch.iter().map(to_chunk).collect(),
        };
        send_json(stream, &resp)?;
    }
    send_json(stream, &Response::Done { event_id })
}

/// Неблокирующая проверка: есть ли непрочитанные байты от клиента (новый запрос).
/// Временно переводит сокет в неблокирующий режим для одного `peek`, затем
/// возвращает обычный режим с прежним read-таймаутом.
fn client_has_new_request(stream: &TcpStream) -> bool {
    if stream.set_nonblocking(true).is_err() {
        return false;
    }
    let mut b = [0u8; 1];
    let pending = matches!(stream.peek(&mut b), Ok(n) if n > 0);
    let _ = stream.set_nonblocking(false);
    pending
}

fn handle_client(mut stream: TcpStream, store: Arc<Mutex<Store>>, db_path: String) {
    let peer = stream
        .peer_addr()
        .map(|a| a.to_string())
        .unwrap_or_else(|_| "?".into());
    eprintln!("клиент подключился: {peer}");
    let _ = stream.set_read_timeout(Some(Duration::from_millis(150)));

    let mut acc: Vec<u8> = Vec::new();
    let mut buf = [0u8; 8192];
    // Состояние автопересылки текущего замера.
    let mut live_event: Option<i64> = None;
    let mut live_cursor: u64 = 0;

    loop {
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
                        Ok(Request::Events) => {
                            let events = store.lock().unwrap().events_list();
                            if send_json(&mut stream, &Response::Events { events }).is_err() {
                                return;
                            }
                        }
                        Ok(Request::Get { event_id }) => {
                            if serve_measurement(&mut stream, &store, &db_path, event_id).is_err() {
                                return;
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

        // 2) Автопересылка текущего замера (как mgaSerial).
        let fresh: Vec<Sample> = {
            let st = store.lock().unwrap();
            if st.live != live_event {
                live_event = st.live;
                live_cursor = 0; // новый текущий замер — отдаём с начала (бэкафилл)
            }
            match live_event {
                Some(id) => st.points_from(id, live_cursor),
                None => Vec::new(),
            }
        };
        if !fresh.is_empty() {
            live_cursor += fresh.len() as u64;
            for s in &fresh {
                if send_raw(&mut stream, s).is_err() {
                    return;
                }
            }
        }
    }
    eprintln!("клиент отключился: {peer}");
}

// ─────────────────────────── main ───────────────────────────

fn arg_value(args: &[String], key: &str) -> Option<String> {
    args.iter().position(|a| a == key).and_then(|i| args.get(i + 1).cloned())
}

fn main() {
    let args: Vec<String> = std::env::args().collect();
    let db_path = match arg_value(&args, "--db") {
        Some(p) => p,
        None => {
            eprintln!("Нужен путь к БД: poll_agent --db <mgaplot2.db> [--source ip:port] [--listen ip:port]");
            std::process::exit(2);
        }
    };
    let source = arg_value(&args, "--source").unwrap_or_else(|| "127.0.0.1:3490".to_string());
    let listen = arg_value(&args, "--listen").unwrap_or_else(|| "0.0.0.0:3491".to_string());

    let mut store = Store::new();
    // При старте — последние 30 событий из eventslist.
    match db::open_ro(&db_path).and_then(|c| db::load_event_list(&c, 30)) {
        Ok(list) => {
            eprintln!("eventslist: прочитано {} записей", list.len());
            store.db_events = list;
        }
        Err(e) => eprintln!("Не удалось прочитать eventslist из {db_path}: {e}"),
    }
    let store = Arc::new(Mutex::new(store));

    {
        let store = store.clone();
        std::thread::spawn(move || ingest_loop(source.clone(), store));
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
                let db_path = db_path.clone();
                std::thread::spawn(move || handle_client(stream, store, db_path));
            }
            Err(e) => eprintln!("accept: {e}"),
        }
    }
}
