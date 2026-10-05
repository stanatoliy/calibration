use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use eframe::egui;
use eframe::egui::collapsing_header::{paint_default_icon, CollapsingState};
use std::ops::RangeInclusive;

use egui_plot::{GridMark, Legend, Line, Plot, PlotBounds, PlotPoints, Points, VLine};

use broadcast_monitor::calib;
use broadcast_monitor::db::{self, CalDb, DeviceLocal, SavedMeta};
use broadcast_monitor::proto::CycleLengths;
use broadcast_monitor::timefmt::minutes;

use crate::chroma::AnalysisView;
use crate::data::{DataStore, Point, Sample};
use crate::devices::Devices;
use crate::receiver::{Asked, Manager, Mode, ReqState, ServerState};

/// Минимальная ширина оси X (cycle_time, мс). Дальше шкала расширяется по данным.
const MIN_X: f64 = 3_000_000.0;

/// Дефолтные диапазоны Y каждой серии (lo, hi). Серии нормируются из своего
/// диапазона в общий 0..1, чтобы лечь на один холст с «разными шкалами».
const SNS2_RANGE: (f64, f64) = (-2_100_000.0, 2_100_000.0);
/// sns1 рисуется в той же шкале, что и sns2. Серия по умолчанию скрыта.
const SNS1_RANGE: (f64, f64) = SNS2_RANGE;
const SNS2_TEMP_RANGE: (f64, f64) = (360.0, 400.0);
const COLUMN_TEMP_RANGE: (f64, f64) = (10.0, 30.0);
/// Диапазон давления по умолчанию. Серия по умолчанию скрыта.
const PRESSURE_RANGE: (f64, f64) = (200_000.0, 400_000.0);

/// Фиксированные цвета серий — чтобы не «съезжали» при вкл/выкл sns1/pressure
/// (иначе egui_plot назначает их из палитры по порядку добавления).
const COLOR_SNS2: egui::Color32 = egui::Color32::from_rgb(0x1F, 0x77, 0xB4); // синий
const COLOR_SNS1: egui::Color32 = egui::Color32::from_rgb(0xFF, 0x7F, 0x0E); // оранжевый
const COLOR_SNS2_TEMP: egui::Color32 = egui::Color32::from_rgb(0xD6, 0x27, 0x28); // красный
const COLOR_COLUMN_TEMP: egui::Color32 = egui::Color32::from_rgb(0x2C, 0xA0, 0x2C); // зелёный
const COLOR_PRESSURE: egui::Color32 = egui::Color32::from_rgb(0x94, 0x67, 0xBD); // фиолетовый

/// Максимум точек на серию для отрисовки; длиннее — прореживаем страйдом.
/// Меньше точек = дешевле тесселяция линий на каждом кадре (главная статья CPU).
/// На экранной ширине графика ~1500 точек уже неотличимы от полного буфера.
const MAX_RENDER_POINTS: usize = 500;

/// Задержка перед показом тултипа: расчёт значений и тултип включаются только
/// когда курсор «замер» дольше этого времени (сек). При движении мыши — пропуск.
const HOVER_DELAY: f64 = 0.1;

/// Нет данных дольше этого времени → бейдж «wait» (красный) вместо «online».
const DATA_TIMEOUT: Duration = Duration::from_secs(30);
/// Фон бейджей: зелёный «online», красный «wait».
const ONLINE_BG: egui::Color32 = egui::Color32::from_rgb(0x2E, 0x7D, 0x32);
const WAIT_BG: egui::Color32 = egui::Color32::from_rgb(0xC6, 0x28, 0x28);

/// Кружок свежести у текущего замера: зелёный <15 с, жёлтый 15–30 с, красный >30 с.
const DOT_GREEN: egui::Color32 = ONLINE_BG;
const DOT_YELLOW: egui::Color32 = egui::Color32::from_rgb(0xF9, 0xA8, 0x25);
const DOT_RED: egui::Color32 = WAIT_BG;
/// Индикатор, по которому ещё ничего не было.
const DOT_GRAY: egui::Color32 = egui::Color32::from_gray(170);
/// Прозрачность фона легенды egui_plot (`Legend::background_alpha` по умолчанию) —
/// блок «Свойства» на холсте оформлен так же.
const LEGEND_ALPHA: f32 = 0.75;
/// Значки замера в списках: цилиндр — есть в локальной БД, звёздочка — избранный,
/// галочка — достоверный, крестик — брак.
const CHECK_GREEN: egui::Color32 = egui::Color32::from_rgb(0x2E, 0x7D, 0x32);
const STAR_GOLD: egui::Color32 = egui::Color32::from_rgb(0xE0, 0xA8, 0x00);
const CROSS_RED: egui::Color32 = egui::Color32::from_rgb(0xC6, 0x28, 0x28);
/// Значок «есть в локальной базе»: корпус цилиндра и крышка.
const DB_BLUE: egui::Color32 = egui::Color32::from_rgb(0x3D, 0x6A, 0x9E);
const DB_CAP: egui::Color32 = egui::Color32::from_rgb(0x9C, 0xBE, 0xE2);
const LOCAL_HINT: &str = "есть в локальной базе (calibration.db) — откроется без запроса к прибору";

/// Толщина линий графиков, px: по умолчанию как в egui_plot; пределы — чтобы линии
/// не терялись и не сливались, закрывая пики хроматограммы.
const LINE_WIDTH_DEFAULT: f32 = 1.5;
const LINE_WIDTH_MIN: f32 = 0.5;
const LINE_WIDTH_MAX: f32 = 6.0;
/// Ключ толщины линий в настройках calibration.db.
const SETTING_LINE_WIDTH: &str = "line_width";
/// Размер шрифта подписей на графиках анализа (имена газов, подписи пиков), px.
const LABEL_SIZE_DEFAULT: f32 = 14.0;
const LABEL_SIZE_MIN: f32 = 8.0;
const LABEL_SIZE_MAX: f32 = 32.0;
const SETTING_LABEL_SIZE: &str = "analysis_label_size";
/// Ключи settings: границы фильтра наложения по id (как введены).
const SETTING_OVERLAY_ID_FROM: &str = "overlay_id_from";
const SETTING_OVERLAY_ID_TO: &str = "overlay_id_to";

/// Индикатор приёма зелёный, пока байты приходили не раньше этого.
const RX_ACTIVE: Duration = Duration::from_secs(2);

/// Сколько последних сохранённых замеров показывать в списке «Сохранённые».
const SAVED_LIMIT: usize = 500;

pub struct App {
    store: Arc<Mutex<DataStore>>,
    manager: Arc<Manager>,
    /// «Приборы»: агрегаторы из реестра (обновляется фоновым потоком).
    devices: Arc<Mutex<Devices>>,
    /// БД calibration — отсюда открываются сохранённые замеры.
    cal: Arc<Mutex<CalDb>>,
    /// Список сохранённых замеров (читается при старте и по «обновить список»;
    /// точки замера — только при нажатии на него).
    saved: Vec<SavedMeta>,
    /// Ошибка чтения списка сохранённых.
    saved_error: Option<String>,
    /// Снимок локальной БД (ключ прибора → сохранённые замеры и отметки) — для
    /// значков в списках; берётся заново, когда меняется `CalDb::version`.
    local: HashMap<String, DeviceLocal>,
    local_version: Option<u64>,
    /// Наложение отмеченных замеров прибора на одном холсте (None — обычный график).
    overlay: Option<Overlay>,
    /// Какие замеры наложения показывать по чётности цикла.
    /// Какие замеры группы показывать по отметкам.
    group_mark: GroupMark,
    /// Сколько замеров группы показано (с прошлого кадра) — для кнопки «Анимация»;
    /// пишется при рисовании группы.
    group_shown: std::cell::Cell<usize>,
    /// Идущая (или законченная, на последнем кадре) анимация группы.
    anim: Option<Anim>,
    /// Задержка между кадрами анимации, мс.
    anim_delay_ms: f32,
    /// Щелчок по графику группы во время анимации (пишется при рисовании) — пауза.
    anim_click: std::cell::Cell<bool>,
    anim_mode: AnimMode,
    overlay_parity: ParityFilter,
    /// Фильтр наложения по event_id: «с» и «по» включительно, как введено (пусто —
    /// без границы).
    overlay_id_from: String,
    overlay_id_to: String,
    /// Серверы, введённые вручную, — из calibration.db, между запусками.
    manual: Vec<Manual>,
    /// Показывать графики анализа mgaSerial (базовая, пики, ppm) вместо обычного.
    show_analysis: bool,
    /// Для какого замера анализ уже запрошен — чтобы не слать запрос каждый кадр.
    analysis_requested: Option<(String, i64)>,
    /// Выделенные замеры в списках (Ctrl/Shift) — для отметок по правой кнопке.
    multi_sel: MultiSel,
    /// Окно «точка калибровки» (правый щелчок по пику на графике анализа).
    peak_dialog: Option<crate::calibui::PeakDialog>,
    /// Окно «время выхода газа» (правый щелчок на наложении).
    hold_dialog: Option<crate::calibui::HoldDialog>,
    /// Настройки прибора на месте графиков — ключ прибора и открытая вкладка;
    /// None — графики.
    device_page: Option<(String, SettingsTab)>,
    /// Анализы, прочитанные из calibration.db: (ключ прибора, event_id) → готовый к
    /// рисованию (None — не прочитался; не перечитываем каждый кадр).
    analysis_cache: HashMap<(String, i64), Option<Arc<AnalysisView>>>,
    /// Текущий режим подключения для новых серверов (порт подставляется сам).
    mode: Mode,
    /// Поле ввода IP (без порта — порт фиксированный).
    ip_input: String,
    /// Выбранный цикл как (сервер, event_id). None — показываем самый свежий.
    selected: Option<(String, i64)>,
    /// Последняя позиция курсора и время её изменения — для дебаунса наведения.
    last_pointer_pos: Option<egui::Pos2>,
    last_pointer_move: f64,
    /// Рисовать ли серию pressure (по умолчанию выключена).
    show_pressure: bool,
    /// Рисовать ли серию sns1 (по умолчанию выключена).
    show_sns1: bool,
    /// Толщина линий графиков, px (`LINE_WIDTH_MIN..=LINE_WIDTH_MAX`).
    line_width: f32,
    /// Шрифт подписей на графиках анализа, px (`LABEL_SIZE_MIN..=LABEL_SIZE_MAX`).
    label_size: f32,
}

/// Вкладка настроек прибора.
#[derive(Clone, Copy, PartialEq)]
enum SettingsTab {
    /// «Калибровка»: команды прибора, времена выхода, точки калибровки, чтение из прибора.
    Calib,
    /// «Графики»: графики калибровки по газам.
    Charts,
}

/// Строка таблицы «Приборы».
struct DeviceRow {
    ip: String,
    /// Имя хоста; пусто — неизвестно.
    host: String,
    /// Ключ прибора; пусто — неизвестен.
    key: String,
    /// Введён вручную — в каком режиме подключать; None — из реестра / прочий.
    manual: Option<Mode>,
}

/// Сервер, введённый вручную (в «Приборах» между запусками).
struct Manual {
    ip: String,
    /// Режим, в котором его подключать.
    mode: Mode,
    /// Имя хоста: от агента (запоминается) или из известных приборов; None — неизвестно.
    host: Option<String>,
}

/// Отбор группы по отметкам (radio рядом с «Показать группу»).
#[derive(Clone, Copy, PartialEq)]
enum GroupMark {
    Valid,
    Favorite,
    All,
}

impl GroupMark {
    /// Проходит ли замер `event_id` прибора (отметки — по снимку локальной БД).
    fn accepts(self, local: Option<&DeviceLocal>, event_id: i64) -> bool {
        let has = |mark| local.map_or(false, |l| l.has_mark(event_id, mark));
        match self {
            GroupMark::All => true,
            GroupMark::Valid => has("valid"),
            GroupMark::Favorite => has("favorite"),
        }
    }
}

/// Анимация группы: отобранные замеры по очереди, от старого к новому, один раз.
struct Anim {
    /// Текущий кадр (номер замера среди отобранных) и когда он показан.
    step: usize,
    at: Instant,
    /// Пауза: сколько текущий кадр уже был показан, когда её поставили; None — идёт.
    paused: Option<Duration>,
}

impl Anim {
    /// Пауза / продолжить: после паузы кадр досматривается столько, сколько оставалось.
    fn toggle_pause(&mut self) {
        match self.paused.take() {
            Some(shown) => self.at = Instant::now() - shown,
            None => self.paused = Some(self.at.elapsed()),
        }
    }
}

/// Как показывать кадры анимации.
#[derive(Clone, Copy, PartialEq)]
enum AnimMode {
    /// Только текущий замер.
    One,
    /// Все замеры до текущего включительно (дорисовка).
    Accumulate,
}

/// Группа: завершённые замеры из списка прибора на одном холсте. Линии читаются из
/// calibration.db в фоне; замеров, которых там нет, монитор догружает с прибора (через
/// агента) — по мере загрузки они появляются на графике.
struct Overlay {
    device_key: String,
    /// Прочитанные из calibration.db: event_id -> линия (пополняется фоновым потоком).
    items: Arc<Mutex<HashMap<i64, OverlayItem>>>,
    /// Уже отданы фоновому чтению из БД.
    reading: HashSet<i64>,
    /// Уже запрошены у прибора (догрузка в фоне).
    fetching: HashSet<i64>,
    /// Оси, зафиксированные анимацией (как при её запуске): держатся и после неё, пока
    /// оператор сам не сдвинет или не масштабирует график, — чтобы ничего не дёргалось.
    frozen: std::cell::Cell<Option<PlotBounds>>,
}

impl Overlay {
    fn new(device_key: String) -> Self {
        Self {
            device_key,
            items: Arc::new(Mutex::new(HashMap::new())),
            reading: HashSet::new(),
            fetching: HashSet::new(),
            frozen: std::cell::Cell::new(None),
        }
    }
}

/// Один замер в наложении: подпись для легенды и сигнал sns2.
struct OverlayItem {
    label: String,
    sns2: VecDeque<Point>,
    /// Чётность цикла (`db::PARITY_*`); None — неизвестна.
    parity: Option<String>,
}

/// Фильтр наложения по чётности цикла (переключатель рядом с кнопками).
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum ParityFilter {
    Even,
    Odd,
    All,
}

impl ParityFilter {
    /// Подходит ли замер. С неизвестной чётностью — только в «Все».
    fn accepts(self, parity: Option<&str>) -> bool {
        match self {
            ParityFilter::All => true,
            ParityFilter::Even => parity == Some(db::PARITY_EVEN),
            ParityFilter::Odd => parity == Some(db::PARITY_ODD),
        }
    }
}

/// Линия группы — замер `event_id` прибора из calibration.db; None — его там нет.
fn load_group_item(
    cal: &Mutex<CalDb>,
    device_key: &str,
    event_id: i64,
) -> rusqlite::Result<Option<OverlayItem>> {
    let (info, points) = match cal.lock() {
        Ok(c) => (
            db::saved_info(&c.conn, device_key, event_id)?,
            db::load_saved_points(&c.conn, device_key, event_id)?,
        ),
        Err(_) => return Ok(None),
    };
    let Some(info) = info else {
        return Ok(None);
    };
    let parity = match parity_short(info.parity.as_deref()) {
        "" => String::new(),
        p => format!(" · {p}"),
    };
    Ok(Some(OverlayItem {
        label: format!("{} ({event_id}){parity}", minutes(&info.started_at)),
        sns2: points.iter().map(|p| [p.cycle_time as f64, p.sns2 as f64]).collect(),
        parity: info.parity,
    }))
}

impl App {
    pub fn new(
        store: Arc<Mutex<DataStore>>,
        manager: Arc<Manager>,
        devices: Arc<Mutex<Devices>>,
        cal: Arc<Mutex<CalDb>>,
    ) -> Self {
        let (saved, saved_error) = read_saved_list(&cal);
        // Введённые вручную серверы — список «Приборов» между запусками.
        let manual = cal
            .lock()
            .ok()
            .and_then(|c| db::load_manual_servers(&c.conn).ok())
            .unwrap_or_default()
            .into_iter()
            .map(|m| Manual {
                mode: if m.mode == db::MODE_DIRECT { Mode::Direct } else { Mode::Agent },
                ip: m.ip,
                host: m.host,
            })
            .collect();
        // Толщина линий — из настроек calibration.db (сохраняется между запусками).
        let line_width = cal
            .lock()
            .ok()
            .and_then(|c| db::get_setting(&c.conn, SETTING_LINE_WIDTH).ok().flatten())
            .and_then(|v| v.parse::<f32>().ok())
            .map_or(LINE_WIDTH_DEFAULT, |w| w.clamp(LINE_WIDTH_MIN, LINE_WIDTH_MAX));
        // Диапазон id наложения — тоже из настроек (как был введён; нет — пусто).
        let setting = |key: &str| {
            cal.lock()
                .ok()
                .and_then(|c| db::get_setting(&c.conn, key).ok().flatten())
                .unwrap_or_default()
        };
        let overlay_id_from = setting(SETTING_OVERLAY_ID_FROM);
        let overlay_id_to = setting(SETTING_OVERLAY_ID_TO);
        // Шрифт подписей анализа — тоже из настроек.
        let label_size = setting(SETTING_LABEL_SIZE)
            .parse::<f32>()
            .map_or(LABEL_SIZE_DEFAULT, |s| s.clamp(LABEL_SIZE_MIN, LABEL_SIZE_MAX));
        Self {
            store,
            manager,
            devices,
            cal,
            saved,
            saved_error,
            local: HashMap::new(),
            local_version: None,
            overlay: None,
            group_mark: GroupMark::All,
            group_shown: std::cell::Cell::new(0),
            anim: None,
            anim_delay_ms: 300.0,
            anim_click: std::cell::Cell::new(false),
            anim_mode: AnimMode::One,
            overlay_parity: ParityFilter::All,
            overlay_id_from,
            overlay_id_to,
            manual,
            show_analysis: false,
            analysis_requested: None,
            analysis_cache: HashMap::new(),
            multi_sel: MultiSel::default(),
            peak_dialog: None,
            hold_dialog: None,
            device_page: None,
            mode: Mode::Agent,
            ip_input: String::new(),
            selected: None,
            last_pointer_pos: None,
            last_pointer_move: 0.0,
            show_pressure: false,
            show_sns1: false,
            line_width,
            label_size,
        }
    }

    /// Подключиться к адресу из поля ввода в текущем режиме, если IP корректный.
    /// Сервер из поля ввода запоминается в «Приборах» (между запусками).
    fn connect_input(&mut self) {
        let ip = self.ip_input.trim().to_string();
        if ip.parse::<std::net::IpAddr>().is_err() {
            return;
        }
        self.manager.connect(&ip, self.mode);
        self.remember_manual(&ip, self.mode);
    }

    /// Запомнить введённый вручную сервер с режимом подключения — в calibration.db,
    /// чтобы после перезапуска он был в «Приборах».
    fn remember_manual(&mut self, ip: &str, mode: Mode) {
        match self.manual.iter_mut().find(|m| m.ip == ip) {
            Some(m) => m.mode = mode,
            None => self.manual.push(Manual {
                ip: ip.to_string(),
                mode,
                host: None,
            }),
        }
        let mode = if mode == Mode::Direct {
            db::MODE_DIRECT
        } else {
            db::MODE_AGENT
        };
        if let Ok(c) = self.cal.lock() {
            if let Err(e) = db::save_manual_server(&c.conn, ip, mode) {
                eprintln!("calibration save_manual_server({ip}): {e}");
            }
        }
    }

    /// Имена хостов введённых вручную серверов: агент сообщает своё имя при
    /// подключении — запоминаем его (и в calibration.db), если оно новое.
    fn learn_manual_hosts(&mut self) {
        let mut learned: Vec<(String, String)> = Vec::new();
        for m in &mut self.manual {
            let Some(host) = self.manager.server_state(&m.ip).and_then(|s| s.host) else {
                continue;
            };
            if m.host.as_ref() != Some(&host) {
                m.host = Some(host.clone());
                learned.push((m.ip.clone(), host));
            }
        }
        if learned.is_empty() {
            return;
        }
        if let Ok(c) = self.cal.lock() {
            for (ip, host) in &learned {
                if let Err(e) = db::set_manual_host(&c.conn, ip, host) {
                    eprintln!("calibration set_manual_host({ip}): {e}");
                }
            }
        }
    }

    /// Убрать введённый вручную сервер из «Приборов» (подключение не рвём).
    fn forget_manual(&mut self, ip: &str) {
        self.manual.retain(|m| m.ip != ip);
        if let Ok(c) = self.cal.lock() {
            if let Err(e) = db::remove_manual_server(&c.conn, ip) {
                eprintln!("calibration remove_manual_server({ip}): {e}");
            }
        }
    }

    /// Выбрать замер в списке прибора. Завершённый (не текущий) замер агента: если
    /// он уже открыт — просто выбираем; если есть в локальной БД — открываем оттуда
    /// (кэш); иначе запрашиваем у агента. Заново с агента — кнопкой «обновить загрузку».
    fn select_event(
        &mut self,
        ip: &str,
        event_id: i64,
        is_live: bool,
        is_agent: bool,
        ctx: &egui::Context,
    ) {
        self.selected = Some((ip.to_string(), event_id));
        self.overlay = None;
        // Выбран замер — показываем его: настройки прибора закрываются.
        self.device_page = None;
        if !is_agent || is_live || self.has_points(ip, event_id) {
            return;
        }
        let key = self.device_key(ip);
        let local = self.cal.lock().map_or(false, |c| c.has(&key, event_id));
        if local {
            self.load_local(ip.to_string(), key, event_id, ctx);
        } else {
            self.manager.request_event(ip, event_id);
        }
    }

    /// Открыть сохранённый замер из списка «Сохранённые»: выбрать его, а если его
    /// нет в памяти — подгрузить из calibration.db.
    fn open_saved(&mut self, m: SavedMeta, ctx: &egui::Context) {
        self.selected = Some((m.device_key.clone(), m.event_id));
        self.overlay = None;
        self.device_page = None;
        if !self.has_points(&m.device_key, m.event_id) {
            self.load_local(m.device_key.clone(), m.device_key, m.event_id, ctx);
        }
    }

    /// Записать настройку монитора в calibration.db (сохраняется между запусками).
    fn save_setting(&self, key: &str, value: &str) {
        if let Ok(c) = self.cal.lock() {
            if let Err(e) = db::set_setting(&c.conn, key, value) {
                eprintln!("calibration set_setting({key}): {e}");
            }
        }
    }

    /// Замер уже открыт в памяти (есть точки).
    fn has_points(&self, source: &str, event_id: i64) -> bool {
        self.store
            .lock()
            .map_or(false, |s| s.has_points(source, event_id))
    }

    /// Ключ прибора сервера `ip` (от агента); без ключа — сам IP. Для «сервера»,
    /// которого нет среди подключённых (замер из «Сохранённых»), — он сам.
    fn device_key(&self, ip: &str) -> String {
        self.manager
            .server_state(ip)
            .and_then(|s| s.key)
            .unwrap_or_else(|| ip.to_string())
    }

    /// Подгрузить замер `device_key`/`event_id` из calibration.db в память под
    /// именем `source` (IP сервера или ключ прибора) — в фоне, чтобы не подвешивать
    /// окно. Там же время начала и пометка, из какой таблицы был архивный замер.
    fn load_local(&self, source: String, device_key: String, event_id: i64, ctx: &egui::Context) {
        let (store, cal, ctx) = (self.store.clone(), self.cal.clone(), ctx.clone());
        std::thread::spawn(move || {
            let loaded = match cal.lock() {
                Ok(c) => db::saved_info(&c.conn, &device_key, event_id).and_then(|info| {
                    Ok(match info {
                        Some(info) => Some((info, db::load_saved_points(&c.conn, &device_key, event_id)?)),
                        None => None,
                    })
                }),
                Err(_) => return,
            };
            match loaded {
                Ok(Some((info, points))) => {
                    let mut st = store.lock().unwrap();
                    st.begin_load(&source, event_id, info.started_at);
                    for p in &points {
                        let s = Sample {
                            event_id,
                            cycle_time: p.cycle_time,
                            sns1: p.sns1,
                            sns2: p.sns2,
                            sns2_temp: p.sns2_temp,
                            column_temp: p.column_temp,
                            pressure: p.pressure,
                            cycle_parity: None,
                        };
                        st.push(&source, &s);
                    }
                    // Откуда был архивный замер и чётность цикла — те же пометки над графиком.
                    st.set_origin(&source, event_id, info.source);
                    st.set_parity(&source, event_id, info.parity);
                }
                Ok(None) => eprintln!("calibration: замера {device_key} {event_id} нет"),
                Err(e) => eprintln!("calibration: замер {device_key} {event_id}: {e}"),
            }
            ctx.request_repaint();
        });
    }

    /// Обновить снимок локальной БД для значков в списках — только если в ней что-то
    /// изменилось. Одна попытка замка на кадр: пока БД занята записью, остаётся
    /// прошлый снимок.
    fn refresh_local(&mut self) {
        if let Ok(c) = self.cal.try_lock() {
            if self.local_version != Some(c.version()) {
                let snapshot = c.snapshot();
                let version = c.version();
                drop(c);
                self.local = snapshot;
                self.local_version = Some(version);
            }
        }
    }

    /// Значки замера прибора `device_key` по снимку локальной БД.
    fn icons(&self, device_key: &str, event_id: i64) -> Icons {
        match self.local.get(device_key) {
            Some(d) => Icons {
                local: d.saved.contains(&event_id),
                favorite: d.has_mark(event_id, "favorite"),
                valid: d.has_mark(event_id, "valid"),
                reject: d.has_mark(event_id, "reject"),
            },
            None => Icons::default(),
        }
    }

    /// Замеры группы прибора `key` — его видимый список: у подключённого через агента —
    /// список агента без идущего замера, иначе — сохранённые замеры прибора. И IP
    /// агента, если подключён (недостающие замеры догружаются с него).
    fn group_ids(&self, key: &str) -> (Vec<i64>, Option<String>) {
        if let Some(ip) = self.agent_for_key(key) {
            if let Some(st) = self.manager.server_state(&ip) {
                let ids = st
                    .events
                    .iter()
                    .filter(|e| st.live_event != Some(e.event_id))
                    .map(|e| e.event_id)
                    .collect();
                return (ids, Some(ip));
            }
        }
        let ids = self
            .saved
            .iter()
            .filter(|m| m.device_key == key)
            .map(|m| m.event_id)
            .collect();
        (ids, None)
    }

    /// Анимация группы: пора — следующий кадр; после последнего анимация выключается —
    /// снова вся группа (один проход, без повтора). Будит окно к смене кадра.
    fn anim_tick(&mut self, ctx: &egui::Context) {
        let n = self.group_shown.get();
        let delay = Duration::from_millis(self.anim_delay_ms as u64);
        let Some(a) = self.anim.as_mut() else {
            return;
        };
        if n < 2 {
            self.anim = None;
            return;
        }
        if a.paused.is_some() {
            return;
        }
        // Отбор мог сузиться посреди анимации.
        a.step = a.step.min(n - 1);
        if a.at.elapsed() >= delay {
            if a.step + 1 >= n {
                // Последний кадр показан — анимация закончена: снова вся группа.
                self.anim = None;
                ctx.request_repaint();
                return;
            }
            a.step += 1;
            a.at = Instant::now();
        }
        ctx.request_repaint_after(delay.saturating_sub(a.at.elapsed()));
    }

    /// Каждый кадр группы: замеры, которые есть в calibration.db, — прочитать в фоне;
    /// которых нет — догрузить из прибора (через агента). Пришедшие сохраняются в
    /// calibration.db и на следующем кадре читаются оттуда.
    fn group_update(&mut self, ctx: &egui::Context) {
        let Some(key) = self.overlay.as_ref().map(|o| o.device_key.clone()) else {
            return;
        };
        let (ids, ip) = self.group_ids(&key);
        let saved: HashSet<i64> = self.local.get(&key).map(|l| l.saved.clone()).unwrap_or_default();
        let Some(ov) = self.overlay.as_mut() else {
            return;
        };
        let mut to_read = Vec::new();
        let mut to_fetch = Vec::new();
        for id in ids {
            if saved.contains(&id) {
                if ov.reading.insert(id) {
                    to_read.push(id);
                }
            } else if ip.is_some() && ov.fetching.insert(id) {
                to_fetch.push(id);
            }
        }
        if !to_read.is_empty() {
            let (cal, out, ctx, key) = (self.cal.clone(), ov.items.clone(), ctx.clone(), key.clone());
            std::thread::spawn(move || {
                for id in to_read {
                    match load_group_item(&cal, &key, id) {
                        Ok(Some(item)) => {
                            if let Ok(mut m) = out.lock() {
                                m.insert(id, item);
                            }
                            ctx.request_repaint();
                        }
                        Ok(None) => {}
                        Err(e) => eprintln!("calibration группа ({key},{id}): {e}"),
                    }
                }
            });
        }
        if let Some(ip) = &ip {
            for id in to_fetch {
                self.manager.prefetch_event(ip, id);
            }
        }
    }

    /// Блок «Свойства» на холсте графика: справа вверху, под подписями серий
    /// (легендой) и в том же оформлении. Только для завершённого замера,
    /// сохранённого в calibration.db; галочки из `db::MARKS` сразу пишутся в БД.
    /// `legend_rows` — сколько серий в легенде (по ней считается её высота).
    fn marks_block(
        &mut self,
        ctx: &egui::Context,
        plot_rect: egui::Rect,
        legend_rows: usize,
        device_key: &str,
        event_id: i64,
    ) {
        let Ok(mut c) = self.cal.lock() else {
            return;
        };
        if !c.has(device_key, event_id) {
            return;
        }
        let marks = c.marks_of(device_key, event_id);
        // Легенда egui_plot: отступ 4 от угла холста, рамка с полями 8×4, по строке
        // шрифта Body на серию через item_spacing.y. Повторяем её размеры, чтобы
        // встать сразу под ней, и её вид (фон, рамка, скругление, прозрачность).
        let style = ctx.style();
        let row_h = ctx.fonts(|f| f.row_height(&egui::TextStyle::Body.resolve(&style)));
        let rows = legend_rows.max(1) as f32;
        let legend_h = 4.0 + 1.0 + 4.0 + rows * row_h + (rows - 1.0) * style.spacing.item_spacing.y + 4.0 + 1.0;
        let anchor = plot_rect.right_top() + egui::vec2(-4.0, legend_h + 6.0);
        let frame = egui::Frame {
            inner_margin: egui::vec2(8.0, 4.0).into(),
            rounding: style.visuals.window_rounding,
            fill: style.visuals.extreme_bg_color,
            stroke: style.visuals.window_stroke,
            ..Default::default()
        }
        .multiply_with_opacity(LEGEND_ALPHA);

        let mut changed: Option<(&str, bool)> = None;
        egui::Area::new(egui::Id::new("marks_block"))
            .pivot(egui::Align2::RIGHT_TOP)
            .fixed_pos(anchor)
            .show(ctx, |ui| {
                frame.show(ui, |ui| {
                    ui.label(egui::RichText::new("Свойства").strong());
                    for (mark, label) in db::MARKS {
                        let mut on = marks.iter().any(|m| m.as_str() == *mark);
                        if ui.checkbox(&mut on, *label).changed() {
                            changed = Some((*mark, on));
                        }
                    }
                });
            });
        if let Some((mark, on)) = changed {
            // CalDb перечитает отметки: могли сняться взаимоисключающие (EXCLUSIVE_MARKS).
            if let Err(e) = c.set_mark(device_key, event_id, mark, on) {
                eprintln!("calibration set_mark({device_key}, {event_id}, {mark}): {e}");
            }
        }
    }

    /// Кнопки «отобразить избранные / достоверные»: все замеры прибора с отметкой —
    /// на одном холсте. Прибор — тот, чей замер сейчас на графике. Кнопки —
    /// переключатели: повторное нажатие возвращает к одному замеру.
    fn overlay_toolbar(&mut self, ui: &mut egui::Ui) {
        let device = match &self.overlay {
            Some(o) => Some(o.device_key.clone()),
            None => self.target_cycle().map(|(src, _)| self.device_key(&src)),
        };
        // Анализ есть у прибора (подключён через агент) или уже в локальной БД.
        let analysis_ok = self.analysis_target().is_some() || self.analysis_local();
        let show_analysis = self.show_analysis;
        let mut toggle_group = false;
        let mut toggle_analysis = false;
        let mut ids_changed = false;
        ui.horizontal(|ui| {
            // Графики анализа mgaSerial (базовая, пики, ppm) — тоже переключатель.
            let resp = ui
                .add_enabled(
                    analysis_ok || show_analysis,
                    egui::Button::new("Анализ").selected(show_analysis),
                )
                .on_hover_text(
                    "базовая, пики и ppm этого цикла из mgaplot2.db (mgaSerial с --debug); \
                     для завершённого замера прибора, подключённого через агент; уже \
                     полученный анализ хранится в calibration.db и открывается оттуда",
                );
            if resp.clicked() {
                toggle_analysis = true;
            }
            ui.separator();
            // Группа — переключатель (нажатая кнопка подсвечена).
            let on = self.overlay.is_some();
            let resp = ui
                .add_enabled(device.is_some(), egui::Button::new("Показать группу").selected(on))
                .on_hover_text(
                    "все завершённые замеры из списка прибора — на одном холсте; которых нет в \
                     calibration.db, догружаются из прибора",
                );
            if resp.clicked() {
                toggle_group = true;
            }
            // Какие из них показывать — по отметкам и по чётности цикла (как radio в HTML).
            ui.radio_value(&mut self.group_mark, GroupMark::Valid, "Достоверные");
            ui.radio_value(&mut self.group_mark, GroupMark::Favorite, "Избранные");
            ui.radio_value(&mut self.group_mark, GroupMark::All, "Все");
            ui.separator();
            ui.radio_value(&mut self.overlay_parity, ParityFilter::Even, "Чётные");
            ui.radio_value(&mut self.overlay_parity, ParityFilter::Odd, "Нечётные");
            ui.radio_value(&mut self.overlay_parity, ParityFilter::All, "Все");
            // И по диапазону id замера (включительно; пустое поле — без границы).
            ui.separator();
            ui.label("id с");
            ids_changed |= id_edit(ui, &mut self.overlay_id_from);
            ui.label("по");
            ids_changed |= id_edit(ui, &mut self.overlay_id_to);
        });
        // Анимация — только в группе и когда показано больше одного замера.
        let mut toggle_anim = false;
        if self.overlay.is_some() && self.group_shown.get() > 1 {
            // Зазор в полстроки между рядами кнопок.
            ui.add_space(ui.spacing().interact_size.y * 0.5);
            ui.horizontal(|ui| {
                let resp = ui
                    .add(egui::Button::new("Анимация").selected(self.anim.is_some()))
                    .on_hover_text(
                        "показанные замеры по очереди, от самого старого к новому, один раз; \
                         потом снова вся группа; нажатие во время анимации — остановить",
                    );
                toggle_anim = resp.clicked();
                ui.add(
                    egui::Slider::new(&mut self.anim_delay_ms, 100.0..=1000.0)
                        .step_by(50.0)
                        .suffix(" мс")
                        .text("задержка"),
                );
                ui.radio_value(&mut self.anim_mode, AnimMode::One, "по одному");
                ui.radio_value(&mut self.anim_mode, AnimMode::Accumulate, "дорисовка");
            });
        }
        if toggle_anim {
            self.anim = match self.anim {
                Some(_) => None,
                None => Some(Anim {
                    step: 0,
                    at: Instant::now(),
                    paused: None,
                }),
            };
        }
        if ids_changed {
            // Диапазон id — между запусками (в calibration.db, settings).
            self.save_setting(SETTING_OVERLAY_ID_FROM, &self.overlay_id_from);
            self.save_setting(SETTING_OVERLAY_ID_TO, &self.overlay_id_to);
        }
        if toggle_analysis {
            // Анализ и наложение — разные виды центральной части: включён один.
            self.show_analysis = !self.show_analysis;
            if self.show_analysis {
                self.overlay = None;
            }
        }
        if toggle_group {
            self.anim = None;
            if self.overlay.is_some() {
                self.overlay = None;
            } else if let Some(dev) = device {
                self.overlay = Some(Overlay::new(dev));
                self.show_analysis = false;
            }
        }
    }

    /// Для какого замера можно показать анализ mgaSerial: показанный завершённый
    /// замер прибора, подключённого через агент. Замер из «Сохранённых» (под ключом
    /// прибора) — через подключённый сервер с этим ключом. (IP сервера, event_id).
    fn analysis_target(&self) -> Option<(String, i64)> {
        let (src, id) = self.target_cycle()?;
        let ip = if self.manager.server_state(&src).is_some() {
            src
        } else {
            self.manager.active_addrs().into_iter().find(|ip| {
                self.manager.server_state(ip).and_then(|s| s.key).as_deref() == Some(src.as_str())
            })?
        };
        let st = self.manager.server_state(&ip)?;
        (st.mode == Mode::Agent && st.connected && st.live_event != Some(id)).then_some((ip, id))
    }

    /// Поставить (`on`) или снять отметку `mark` у всех выделенных замеров.
    fn mark_selected(&mut self, mark: &str, on: bool) {
        if let Ok(mut c) = self.cal.lock() {
            for (dev, ev) in &self.multi_sel.items {
                if let Err(e) = c.set_mark(dev, *ev, mark, on) {
                    eprintln!("calibration set_mark({dev}, {ev}, {mark}): {e}");
                }
            }
        }
    }

    /// Окна калибровки: точка калибровки и время выхода газа.
    fn calib_windows(&mut self, ctx: &egui::Context) {
        if let Some(d) = self.peak_dialog.as_mut() {
            if !crate::calibui::peak_dialog(ctx, d, &self.cal) {
                self.peak_dialog = None;
            }
        }
        if let Some(d) = self.hold_dialog.as_mut() {
            if !crate::calibui::hold_dialog(ctx, d, &self.cal) {
                self.hold_dialog = None;
            }
        }
    }

    /// Страница «Настройки прибора» `key` на месте графиков: вкладки «Калибровка»
    /// (команды прибора, времена выхода и точки калибровки, чтение из прибора) и
    /// «Графики» (графики калибровки по газам).
    fn settings_panel(&mut self, ui: &mut egui::Ui, ctx: &egui::Context, key: &str, tab: SettingsTab) {
        let ip = self.agent_for_key(key);
        let st = ip.as_ref().and_then(|ip| self.manager.server_state(ip));
        let title = st.as_ref().and_then(|s| s.host.clone()).unwrap_or_else(|| key.to_string());
        let mut tab_now = tab;
        ui.horizontal(|ui| {
            ui.heading(format!("Настройки прибора {title}"));
            if ui.button("закрыть").on_hover_text("назад к графикам").clicked() {
                self.device_page = None;
            }
        });
        match (&ip, &st) {
            (Some(ip), Some(st)) => {
                ui.label(format!("подключён через агента: {ip}, ключ прибора {key}"));
                if let Some(c) = &st.cycle_len {
                    ui.weak(cycle_lengths_text(c));
                }
            }
            _ => {
                ui.colored_label(
                    WAIT_BG,
                    "прибор не подключён через агента — команды недоступны (калибровка в \
                     мониторе — доступна)",
                );
            }
        }
        ui.horizontal(|ui| {
            ui.selectable_value(&mut tab_now, SettingsTab::Calib, "Калибровка");
            ui.selectable_value(&mut tab_now, SettingsTab::Charts, "Графики");
        });
        ui.separator();

        let device = st.as_ref().and_then(|s| s.calib_download.clone());
        match tab_now {
            SettingsTab::Calib => {
                let status = crate::calibui::DeviceStatus {
                    connected: st.as_ref().map_or(false, |s| s.connected),
                    upload: st.as_ref().and_then(|s| s.calib_upload.as_ref()),
                    device: device.as_ref(),
                };
                let out = crate::calibui::calib_tab(ui, ctx, key, &self.cal, &status);
                if let Some(ip) = &ip {
                    if out.download {
                        self.manager.request_download(ip);
                    }
                    if out.upload {
                        self.upload_calibration(ip);
                    }
                }
            }
            SettingsTab::Charts => {
                crate::calibui::charts_tab(ui, key, &self.cal, device.as_ref(), self.line_width);
            }
        }
        // Вкладка — запоминается, пока открыты настройки этого прибора.
        if let Some((k, t)) = self.device_page.as_mut() {
            if k == key {
                *t = tab_now;
            }
        }
    }

    /// Подключённый через агента прибор с ключом `key` (или с таким IP): его IP.
    fn agent_for_key(&self, key: &str) -> Option<String> {
        self.manager.active_addrs().into_iter().find(|ip| {
            self.manager.server_state(ip).map_or(false, |s| {
                s.mode == Mode::Agent
                    && s.connected
                    && (ip == key || s.key.as_deref() == Some(key))
            })
        })
    }

    /// Загрузить калибровку прибора `ip` (времена выхода и точки из calibration.db) —
    /// через агента; итог — в `ServerState::calib_upload`.
    fn upload_calibration(&mut self, ip: &str) {
        let key = self.device_key(ip);
        let (holds, points) = crate::calibui::upload_data(&self.cal, &key);
        self.manager.request_upload(ip, holds, points);
    }

    /// Длина цикла (мс) для обрезки графиков — из gascalc.conf прибора `source` (IP
    /// или ключ прибора) по чётности цикла. Прибор не подключён или длины ещё не
    /// получены — без обрезки (`f64::INFINITY`).
    fn cycle_cut(&self, source: &str, parity: Option<&str>) -> f64 {
        cut_ms(self.cycle_lengths(source).as_ref(), parity)
    }

    /// Длины циклов прибора `source` (IP или ключ прибора), полученные от агента.
    fn cycle_lengths(&self, source: &str) -> Option<CycleLengths> {
        let st = self.manager.server_state(source).or_else(|| {
            self.manager.active_addrs().into_iter().find_map(|ip| {
                self.manager
                    .server_state(&ip)
                    .filter(|s| s.key.as_deref() == Some(source))
            })
        });
        st.and_then(|s| s.cycle_len)
    }

    /// Есть ли анализ показанного замера в локальной БД (по снимку, без запроса к БД).
    fn analysis_local(&self) -> bool {
        self.target_cycle().map_or(false, |(src, id)| {
            self.local
                .get(&self.device_key(&src))
                .map_or(false, |d| d.analyzed.contains(&id))
        })
    }

    /// Анализ замера из calibration.db (кэш в памяти; читается один раз). None — нет
    /// или не прочитался (тогда и не перечитываем каждый кадр).
    fn saved_analysis(&mut self, device_key: &str, id: i64) -> Option<Arc<AnalysisView>> {
        let k = (device_key.to_string(), id);
        if let Some(v) = self.analysis_cache.get(&k) {
            return v.clone();
        }
        if !self.local.get(device_key).map_or(false, |d| d.analyzed.contains(&id)) {
            return None;
        }
        let loaded = match self.cal.lock() {
            Ok(c) => db::load_saved_analysis(&c.conn, device_key, id),
            Err(_) => return None,
        };
        // Сохранён до появления corrected (старый формат) — не показываем: запрос у
        // прибора пришлёт новый.
        let view = match loaded {
            Ok(a) => a
                .filter(|a| !a.corrected.is_empty())
                .map(|a| Arc::new(AnalysisView::new(a))),
            Err(e) => {
                eprintln!("calibration load_saved_analysis({device_key},{id}): {e}");
                None
            }
        };
        self.analysis_cache.insert(k, view.clone());
        view
    }

    /// Графики анализа mgaSerial для показанного замера. Порядок: свежий ответ
    /// прибора (в этом сеансе) → сохранённый в calibration.db (в т.ч. без связи с
    /// прибором) → запрос у агента (один раз на замер) и ожидание ответа.
    fn analysis_panel(&mut self, ui: &mut egui::Ui) {
        let Some((src, id)) = self.target_cycle() else {
            ui.label("Замер не выбран.");
            return;
        };
        let key = self.device_key(&src);
        let remote = self.analysis_target().map(|(ip, _)| ip);
        let st = remote.as_ref().and_then(|ip| self.manager.server_state(ip));
        let fresh = st
            .as_ref()
            .and_then(|s| s.analysis.clone())
            .filter(|v| v.event_id == id);
        // Полный свежий анализ уже записан в БД — кэш в памяти тоже обновляем.
        if let Some(f) = fresh.as_ref().filter(|f| f.complete()) {
            self.analysis_cache.insert((key.clone(), id), Some(f.clone()));
        }
        let saved = self.saved_analysis(&key, id);
        // Неполный свежий ответ (ошибка, нет таблиц…) не заслоняет сохранённый.
        let (view, failed) = match (fresh, saved) {
            (Some(f), Some(s)) if !f.complete() => (Some(s), Some(f.summary())),
            (Some(f), _) => (Some(f), None),
            (None, s) => (s, None),
        };
        let sent = st
            .as_ref()
            .and_then(|s| s.sent.clone())
            .filter(|s| s.what == Asked::Analysis(id));
        let waiting = sent.as_ref().map_or(false, |s| s.state == ReqState::Waiting);

        if let Some(view) = view {
            ui.horizontal(|ui| match &remote {
                Some(ip) => {
                    if ui.button("обновить анализ").clicked() {
                        self.manager.request_analysis(ip, id);
                    }
                    if waiting {
                        ui.spinner();
                        ui.label("запрос у прибора…");
                    } else if let Some(f) = &failed {
                        ui.colored_label(DOT_RED, format!("обновить не удалось: {f}"));
                    }
                }
                None => {
                    ui.weak(
                        "из локальной базы (calibration.db); обновить — при подключении \
                         прибора через агент",
                    );
                }
            });
            // Дальше длины цикла (gascalc.conf прибора) не рисуем.
            let cut = self.cycle_cut(&key, view.parity());
            // Правый щелчок по заливке пика — окно точки калибровки этого газа.
            if let Some(pick) = crate::chroma::draw(ui, &view, self.line_width, self.label_size, cut) {
                self.peak_dialog = Some(crate::calibui::PeakDialog::new(
                    key.clone(),
                    pick.gas,
                    pick.area,
                    pick.event_id,
                    pick.pos,
                ));
            }
            return;
        }

        let Some(ip) = remote else {
            ui.label(
                "Анализа этого замера нет в локальной базе. Запросить его можно у прибора, \
                 подключённого через агент (для завершённого замера).",
            );
            return;
        };
        // Запрос — один раз на замер; ответ придёт в ServerState::analysis.
        let asked = (ip.clone(), id);
        if self.analysis_requested.as_ref() != Some(&asked) {
            self.manager.request_analysis(&ip, id);
            self.analysis_requested = Some(asked);
        }
        if sent.map_or(false, |s| s.state == ReqState::Lost) {
            ui.colored_label(DOT_RED, "нет ответа: связь прервалась");
            if ui.button("запросить снова").clicked() {
                self.analysis_requested = None;
            }
        } else {
            ui.horizontal(|ui| {
                ui.spinner();
                ui.label(format!("запрос анализа цикла {id} у прибора…"));
            });
        }
    }

    /// Наложение: по линии sns2 на замер, подпись замера — в легенде (щелчок по
    /// ней скрывает замер). У наложения своя память масштаба (id «overlay»).
    /// Поверх — времена выхода газов прибора (полоса ± дельта и метка с именем газа),
    /// в т.ч. вводимое сейчас в окне «время выхода газа». Правый щелчок — `Some(x, мс)`:
    /// открыть это окно.
    fn overlay_plot(&self, ui: &mut egui::Ui) -> Option<(f64, egui::Pos2)> {
        let ov = self.overlay.as_ref()?;
        let (ids, ip) = self.group_ids(&ov.device_key);
        let local = self.local.get(&ov.device_key);
        let guard = ov.items.lock().ok()?;
        // Отбор: отметки, диапазон id (неверно введённая граница не действует — поле
        // красное) и чётность (с неизвестной чётностью — только в «Все»).
        let from = id_bound(&self.overlay_id_from).ok().flatten();
        let to = id_bound(&self.overlay_id_to).ok().flatten();
        let mut wanted: Vec<i64> = ids
            .iter()
            .copied()
            .filter(|&id| self.group_mark.accepts(local, id))
            .filter(|&id| from.map_or(true, |f| id >= f))
            .filter(|&id| to.map_or(true, |t| id <= t))
            .collect();
        wanted.sort_unstable();
        let shown: Vec<&OverlayItem> = wanted
            .iter()
            .filter_map(|id| guard.get(id))
            .filter(|it| self.overlay_parity.accepts(it.parity.as_deref()))
            .collect();
        ui.label(format!(
            "группа прибора: показано {} из {} замеров списка, сигнал sns2 · правый щелчок — \
             время выхода газа",
            shown.len(),
            ids.len()
        ));
        // Строки состояния — всегда на месте и одной высоты (пустые, если нечего
        // сказать), чтобы график под ними не скакал.
        // 1) Ход загрузки: догрузка недостающих из прибора и чтение из calibration.db.
        let st = ip.as_ref().and_then(|ip| self.manager.server_state(ip));
        let total = ov.fetching.len();
        let reading = wanted
            .iter()
            .filter(|id| !guard.contains_key(*id) && local.map_or(false, |l| l.saved.contains(*id)))
            .count();
        status_line(ui, |ui| {
            if total > 0 {
                let done = st.as_ref().map_or(0, |s| {
                    ov.fetching.iter().filter(|id| s.prefetched.contains_key(*id)).count()
                });
                let empty = st.as_ref().map_or(0, |s| {
                    ov.fetching.iter().filter(|id| s.prefetched.get(*id) == Some(&false)).count()
                });
                let no_data = if empty > 0 {
                    format!(" (без данных: {empty})")
                } else {
                    String::new()
                };
                if done < total && st.as_ref().map_or(false, |s| s.connected) {
                    ui.spinner();
                    ui.label(format!("загрузка из прибора: {done} из {total}{no_data}"));
                } else if done < total {
                    ui.colored_label(
                        DOT_RED,
                        format!("загрузка из прибора прервана: {done} из {total}{no_data}"),
                    );
                } else {
                    ui.weak(format!("загружено из прибора: {done} из {total}{no_data}"));
                }
            }
            if reading > 0 {
                if total > 0 {
                    ui.separator();
                }
                ui.spinner();
                ui.label(format!("чтение из calibration.db: {reading}"));
            }
        });
        // 2) Анимация: какой кадр показан.
        let k = self.anim.as_ref().map(|a| a.step.min(shown.len().saturating_sub(1)));
        status_line(ui, |ui| {
            if let (Some(a), Some(k)) = (&self.anim, k) {
                if let Some(it) = shown.get(k) {
                    let paused = if a.paused.is_some() { " (пауза)" } else { "" };
                    ui.label(format!(
                        "анимация{paused}: {} из {} — {} · пробел или щелчок по графику — пауза",
                        k + 1,
                        shown.len(),
                        it.label
                    ));
                }
            }
        });
        self.group_shown.set(shown.len());
        if shown.is_empty() {
            if reading == 0 && wanted.is_empty() {
                ui.label("нет замеров с такими отметками, чётностью и id");
            }
            return None;
        }
        // Анимация: по одному — только текущий кадр, дорисовка — все до него.
        let frames: &[&OverlayItem] = match k {
            Some(k) => match self.anim_mode {
                AnimMode::One => &shown[k..=k],
                AnimMode::Accumulate => &shown[..=k],
            },
            None => &shown[..],
        };
        // Длины циклов прибора (gascalc.conf) — каждый замер обрезается по своей чётности.
        let lens = self.cycle_lengths(&ov.device_key);
        // Времена выхода газов прибора; газ, который сейчас правится в окне, — как введено.
        let mut holds: Vec<(usize, f64, f64)> = crate::calibui::load_holds(&self.cal, &ov.device_key)
            .iter()
            .filter_map(|h| Some((calib::gas_index(&h.gas)?, h.hold_s, h.delta_s)))
            .collect();
        if let Some(p) = self
            .hold_dialog
            .as_ref()
            .filter(|d| d.device_key == ov.device_key)
            .and_then(|d| d.preview())
        {
            holds.retain(|h| h.0 != p.0);
            holds.push(p);
        }
        // Подложка и полосы окон — под сеткой и линиями (как на графике анализа).
        let bg_idx = ui.painter().add(egui::Shape::Noop);
        let band_idx = ui.painter().add(egui::Shape::Noop);
        let resp = Plot::new("overlay")
            .show_background(false)
            .legend(Legend::default())
            .x_axis_formatter(axis_seconds)
            .include_x(0.0)
            .include_x(MIN_X)
            .include_y(0.0)
            .include_y(1.0)
            .set_margin_fraction(egui::Vec2::ZERO)
            .show_axes([true, false])
            .show_x(false)
            .show_y(false)
            .show(ui, |p| {
                let (x_min, x_max) = view_x(p);
                // Оси — как при запуске анимации (по всей группе): во время неё и после,
                // пока оператор сам не сдвинет график.
                if self.anim.is_some() && ov.frozen.get().is_none() {
                    ov.frozen.set(Some(p.plot_bounds()));
                }
                if let Some(b) = ov.frozen.get() {
                    p.set_plot_bounds(b);
                }
                for it in frames {
                    p.line(
                        Line::new(visible_points(
                            &it.sns2,
                            SNS2_RANGE,
                            x_min,
                            x_max,
                            cut_ms(lens.as_ref(), it.parity.as_deref()),
                        ))
                        .name(&it.label)
                        .width(self.line_width),
                    );
                }
            });
        // Щелчок по графику во время анимации — пауза / продолжить.
        if self.anim.is_some() && resp.response.clicked() {
            self.anim_click.set(true);
        }
        // Оператор сам двигает или масштабирует график (не во время анимации) — оси,
        // зафиксированные анимацией, больше не держим.
        if self.anim.is_none() && ov.frozen.get().is_some() {
            let r = &resp.response;
            let wheel = r.hovered()
                && ui.input(|i| i.smooth_scroll_delta != egui::Vec2::ZERO || i.zoom_delta() != 1.0);
            if r.dragged() || r.double_clicked() || wheel {
                ov.frozen.set(None);
            }
        }
        let frame = *resp.transform.frame();
        ui.painter().set(bg_idx, crate::chroma::plot_background(ui, frame));
        let color = |i: usize| crate::chroma::gas_color(calib::GASES[i]);
        let bands: Vec<crate::chroma::Band> = holds
            .iter()
            .map(|&(i, t, d)| (t * 1000.0, d * 1000.0, color(i)))
            .collect();
        ui.painter_at(frame)
            .set(band_idx, crate::chroma::band_shape(&resp.transform, &bands));
        let marks: Vec<(f64, String, egui::Color32)> = holds
            .iter()
            .map(|&(i, t, _)| (t * 1000.0, calib::GASES[i].to_string(), color(i)))
            .collect();
        crate::chroma::time_marks(ui, &resp.transform, &marks, self.label_size);

        // Правый щелчок (не протяжка — та увеличивает рамкой) — окно времени выхода.
        if resp.response.secondary_clicked() {
            let pos = resp.response.interact_pointer_pos().filter(|p| frame.contains(*p))?;
            return Some((resp.transform.value_from_position(pos).x, pos));
        }
        None
    }

    /// Цикл для отрисовки: выбранный пользователем или, если не выбран, последний.
    fn target_cycle(&self) -> Option<(String, i64)> {
        if let Some(sel) = &self.selected {
            return Some(sel.clone());
        }
        self.store
            .lock()
            .ok()
            .and_then(|s| s.cycles().last().map(|c| (c.source.clone(), c.event_id)))
    }
}

impl eframe::App for App {
    fn update(&mut self, ctx: &egui::Context, _frame: &mut eframe::Frame) {
        // Пробел во время анимации группы — пауза / продолжить. Забираем его до кнопок,
        // чтобы он не «нажал» кнопку в фокусе; если печатают в поле — не трогаем.
        if self.anim.is_some()
            && !ctx.wants_keyboard_input()
            && ctx.input_mut(|i| i.consume_key(egui::Modifiers::NONE, egui::Key::Space))
        {
            if let Some(a) = self.anim.as_mut() {
                a.toggle_pause();
            }
        }
        // Перерисовка управляется событиями: приёмник будит GUI при новых данных.
        self.side_panel(ctx);
        self.central_plot(ctx);
        self.calib_windows(ctx);
    }

    fn on_exit(&mut self, _gl: Option<&eframe::glow::Context>) {
        self.manager.shutdown_all();
    }
}

impl App {
    fn side_panel(&mut self, ctx: &egui::Context) {
        egui::SidePanel::left("controls")
            .resizable(true)
            .default_width(260.0)
            .show(ctx, |ui| {
                ui.add_space(4.0);

                ui.horizontal(|ui| {
                    ui.label("Режим:");
                    ui.selectable_value(&mut self.mode, Mode::Agent, "агент");
                    ui.selectable_value(&mut self.mode, Mode::Direct, "прямой");
                });

                ui.checkbox(&mut self.show_sns1, "sns1");
                ui.checkbox(&mut self.show_pressure, "pressure");
                let width = ui.add(
                    egui::Slider::new(&mut self.line_width, LINE_WIDTH_MIN..=LINE_WIDTH_MAX)
                        .step_by(0.5)
                        .text("толщина линий"),
                );
                if width.changed() {
                    self.save_setting(SETTING_LINE_WIDTH, &self.line_width.to_string());
                }
                let size = ui
                    .add(
                        egui::Slider::new(&mut self.label_size, LABEL_SIZE_MIN..=LABEL_SIZE_MAX)
                            .step_by(1.0)
                            .text("шрифт подписей анализа"),
                    )
                    .on_hover_text("имена газов и подписи пиков на графиках анализа mgaSerial");
                if size.changed() {
                    self.save_setting(SETTING_LABEL_SIZE, &self.label_size.to_string());
                }

                ui.label("Прибор (IP):");
                ui.horizontal(|ui| {
                    let resp = ui.add(
                        egui::TextEdit::singleline(&mut self.ip_input)
                            .hint_text("192.168.0.10")
                            .desired_width(150.0),
                    );
                    let submit =
                        resp.lost_focus() && ui.input(|i| i.key_pressed(egui::Key::Enter));
                    if ui.button("Подключить").clicked() || submit {
                        self.connect_input();
                    }
                });

                ui.add_space(6.0);
                ui.label("Приборы (клик — подключить/отключить):");
                // Агрегаторы из реестра + введённые вручную (запомнены в calibration.db)
                // + прочие подключённые — чтобы любой сервер можно было отключить отсюда.
                self.learn_manual_hosts();
                let (mut rows, registry, error, updated) = {
                    let d = self.devices.lock().unwrap();
                    let rows: Vec<DeviceRow> = d
                        .agents
                        .iter()
                        .map(|a| DeviceRow {
                            ip: a.ip.clone(),
                            host: a.host.clone(),
                            key: a.key.clone(),
                            manual: None,
                        })
                        .collect();
                    (rows, d.registry.clone(), d.error.clone(), d.updated)
                };
                for m in &self.manual {
                    match rows.iter_mut().find(|r| r.ip == m.ip) {
                        // Есть в реестре — имя оттуда, но подключать в запомненном режиме.
                        Some(r) => r.manual = Some(m.mode),
                        None => rows.push(DeviceRow {
                            ip: m.ip.clone(),
                            host: m.host.clone().unwrap_or_default(),
                            key: String::new(),
                            manual: Some(m.mode),
                        }),
                    }
                }
                for ip in self.manager.active_addrs() {
                    if !rows.iter().any(|r| r.ip == ip) {
                        rows.push(DeviceRow {
                            ip,
                            host: String::new(),
                            key: String::new(),
                            manual: None,
                        });
                    }
                }
                // Имя и ключ, которые сообщил подключённый агент, — если своих нет.
                for r in &mut rows {
                    if let Some(st) = self.manager.server_state(&r.ip) {
                        if r.host.is_empty() {
                            r.host = st.host.unwrap_or_default();
                        }
                        if r.key.is_empty() {
                            r.key = st.key.unwrap_or_default();
                        }
                    }
                }
                if let Some(e) = &error {
                    // Список ниже — последний полученный; в подсказке — насколько он стар.
                    let age = match updated {
                        Some(t) => format!("список получен {} с назад", t.elapsed().as_secs()),
                        None => "список ещё не получен".to_string(),
                    };
                    ui.colored_label(WAIT_BG, format!("реестр {registry} недоступен"))
                        .on_hover_text(format!("{e}\n{age}"));
                }
                if rows.is_empty() {
                    ui.label("  — нет приборов —");
                }
                let mut forget: Option<String> = None;
                // Таблицей: IP | имя | статус | настройки | × — колонки не «съезжают» от длины
                // текста.
                // Шестерёнка: (ключ прибора, IP, режим подключения).
                let mut open_settings: Option<(String, String, Mode)> = None;
                egui::Grid::new("devices")
                    .num_columns(5)
                    .striped(true)
                    .show(ui, |ui| {
                        for r in &rows {
                            let ip = r.ip.as_str();
                            let active = self.manager.is_active(ip);
                            // Свежесть данных: online, если что-то приходило за последние
                            // DATA_TIMEOUT, иначе wait. Неактивный сервер — без бейджа.
                            let last_data =
                                self.manager.server_state(ip).and_then(|s| s.last_data);
                            let online = last_data.map_or(false, |t| t.elapsed() < DATA_TIMEOUT);
                            let mut tip = if r.key.is_empty() {
                                "ключ прибора неизвестен".to_string()
                            } else {
                                format!("ключ прибора: {}", r.key)
                            };
                            match r.manual {
                                Some(Mode::Direct) => tip.push_str("\nвведён вручную, прямое подключение"),
                                Some(Mode::Agent) => tip.push_str("\nвведён вручную, через агент"),
                                None => {}
                            }
                            let host = if r.host.is_empty() { "—" } else { r.host.as_str() };

                            let ip_click = ui
                                .selectable_label(active, egui::RichText::new(ip).monospace())
                                .on_hover_text(&tip)
                                .clicked();
                            let host_click = ui
                                .selectable_label(active, host)
                                .on_hover_text(&tip)
                                .clicked();
                            if !active {
                                ui.label("");
                            } else if online {
                                status_pill(ui, "online", ONLINE_BG);
                            } else {
                                status_pill(ui, "wait", WAIT_BG);
                            }
                            // Настройки прибора (команды, калибровка) — вместо графиков.
                            let key = if r.key.is_empty() { self.device_key(ip) } else { r.key.clone() };
                            let selected = self.device_page.as_ref().map_or(false, |(k, _)| *k == key);
                            if gear_button(ui, selected)
                                .on_hover_text("настройки прибора: перечитать конфиги, калибровка")
                                .clicked()
                            {
                                open_settings =
                                    Some((key, ip.to_string(), r.manual.unwrap_or(Mode::Agent)));
                            }
                            if r.manual.is_some() {
                                let x = ui
                                    .small_button("×")
                                    .on_hover_text("убрать из списка (подключение не рвётся)");
                                if x.clicked() {
                                    forget = Some(r.ip.clone());
                                }
                            } else {
                                ui.label("");
                            }
                            ui.end_row();

                            if ip_click || host_click {
                                // Приборы реестра — агрегаторы: подключаемся как к агенту;
                                // введённые вручную — в запомненном режиме (отключение
                                // режим не учитывает).
                                self.manager.toggle(ip, r.manual.unwrap_or(Mode::Agent));
                            }

                            // Пока online — разбудить кадр к моменту истечения таймаута,
                            // чтобы бейдж сам сменился на wait без прихода новых данных.
                            if let Some(t) = last_data {
                                let age = t.elapsed();
                                if age < DATA_TIMEOUT {
                                    ctx.request_repaint_after(DATA_TIMEOUT - age);
                                }
                            }
                        }
                    });
                if let Some(ip) = forget {
                    self.forget_manual(&ip);
                }
                if let Some((key, ip, mode)) = open_settings {
                    // Шестерёнка — переключатель: тот же прибор — назад к графикам. Открываем
                    // настройки — заодно подключаемся к прибору (команды идут через агента).
                    let same = self.device_page.as_ref().map_or(false, |(k, _)| *k == key);
                    if same {
                        self.device_page = None;
                    } else {
                        if !self.manager.is_active(&ip) {
                            self.manager.connect(&ip, mode);
                        }
                        self.device_page = Some((key, SettingsTab::Calib));
                    }
                }

                ui.separator();
                ui.label("Замеры по приборам:");

                let shown = self.target_cycle();
                let active = self.manager.active_addrs();
                self.refresh_local();
                // Нажатия выполняем после списка (он заимствует self).
                let mut open_req: Option<SavedMeta> = None;
                let mut refresh_saved = false;
                // Агент: (IP, event_id, текущий ли); прямое подключение: (IP, event_id).
                let mut pick_agent: Option<(String, i64, bool)> = None;
                let mut pick_direct: Option<(String, i64)> = None;
                // Выделение замеров (Ctrl/Shift) — на время списка вынимаем из self (списки
                // его читают); отметка, выбранная в меню правой кнопки, — после списка.
                let mut sel = std::mem::take(&mut self.multi_sel);
                let mut mark_action: Option<(&'static str, bool)> = None;
                let not_local = sel
                    .items
                    .iter()
                    .filter(|(d, e)| !self.local.get(d).map_or(false, |l| l.saved.contains(e)))
                    .count();
                egui::ScrollArea::vertical().show(ui, |ui| {
                    if active.is_empty() {
                        ui.label("— нет подключённых приборов —");
                    }
                    for ip in &active {
                        ui.add_space(6.0);
                        let st = self.manager.server_state(ip);
                        let is_agent = matches!(st.as_ref().map(|s| s.mode), Some(Mode::Agent));
                        let tag = if is_agent { "агент" } else { "прямой" };
                        // Имя и ключ прибора — от агента (Init); у прямого подключения их нет.
                        let who = st.as_ref().and_then(|s| s.host.clone());
                        let title = match &who {
                            Some(h) => format!("прибор {ip} — {h} [{tag}]"),
                            None => format!("прибор {ip} [{tag}]"),
                        };
                        // Список замеров прибора сворачивается (треугольник или щелчок
                        // по названию); название и индикаторы видны всегда.
                        let fold_id = ui.make_persistent_id(("device_events", ip.as_str()));
                        let mut fold =
                            CollapsingState::load_with_default_open(ui.ctx(), fold_id, true);
                        let header = ui.horizontal(|ui| {
                            fold.show_toggle_button(ui, paint_default_icon);
                            let mut resp = ui.add(
                                egui::Label::new(egui::RichText::new(title).strong())
                                    .sense(egui::Sense::click()),
                            );
                            // В подсказке — ключ прибора и длины циклов из его gascalc.conf.
                            let mut tip: Vec<String> = Vec::new();
                            if let Some(k) = st.as_ref().and_then(|s| s.key.as_deref()) {
                                tip.push(format!("ключ прибора: {k}"));
                            }
                            if let Some(c) = st.as_ref().and_then(|s| s.cycle_len.as_ref()) {
                                tip.push(cycle_lengths_text(c));
                            }
                            if !tip.is_empty() {
                                resp = resp.on_hover_text(tip.join("\n"));
                            }
                            if resp.clicked() {
                                fold.set_open(!fold.is_open());
                            }
                        });
                        if let Some(st) = &st {
                            ui.horizontal(|ui| link_indicators(ui, ctx, st));
                            traffic_label(ui, st);
                        }

                        let dev_key = self.device_key(ip);
                        fold.show_body_indented(&header.response, ui, |ui| {
                            if is_agent {
                                // Список от агента (история + текущий).
                                let st = st.as_ref().unwrap();
                                if st.events.is_empty() {
                                    ui.label("— список пуст —");
                                    return;
                                }
                                // Цвет кружка текущего замера по свежести данных прибора.
                                let age = st.last_data.map_or(u64::MAX, |t| t.elapsed().as_secs());
                                let dot = if age < 15 {
                                    DOT_GREEN
                                } else if age < 30 {
                                    DOT_YELLOW
                                } else {
                                    DOT_RED
                                };
                                // Разбудить кадр к следующему порогу цвета (данные встали).
                                if let Some(t) = st.last_data {
                                    let a = t.elapsed();
                                    let next = if a < Duration::from_secs(15) {
                                        Some(Duration::from_secs(15) - a)
                                    } else if a < Duration::from_secs(30) {
                                        Some(Duration::from_secs(30) - a)
                                    } else {
                                        None
                                    };
                                    if let Some(d) = next {
                                        ctx.request_repaint_after(d);
                                    }
                                }
                                let rows: Vec<EventRow> = st
                                    .events
                                    .iter()
                                    .map(|ev| {
                                        let is_live = st.live_event == Some(ev.event_id);
                                        EventRow {
                                            when: minutes(&ev.time),
                                            event_id: ev.event_id,
                                            parity: parity_short(ev.parity.as_deref()),
                                            live: is_live.then_some(dot),
                                            icons: self.icons(&dev_key, ev.event_id),
                                            plot: false,
                                            tip: None,
                                            selected: shown.as_ref()
                                                == Some(&(ip.clone(), ev.event_id)),
                                        }
                                    })
                                    .collect();
                                let cols = EventCols { live: true, local: true, plot: false };
                                let table = fold_id.with("table");
                                match events_table(ui, table, cols, &rows, &dev_key, &mut sel, not_local) {
                                    TableAction::Open(i) => {
                                        let ev = &st.events[i];
                                        let is_live = st.live_event == Some(ev.event_id);
                                        pick_agent = Some((ip.clone(), ev.event_id, is_live));
                                    }
                                    TableAction::Mark(mark, on) => mark_action = Some((mark, on)),
                                    TableAction::None => {}
                                }
                            } else {
                                // Прямой режим: замеры из принятых данных.
                                let mut rows: Vec<EventRow> = Vec::new();
                                if let Ok(store) = self.store.lock() {
                                    for c in store.cycles().iter().filter(|c| &c.source == ip) {
                                        rows.push(EventRow {
                                            when: minutes(&c.started_at),
                                            event_id: c.event_id,
                                            parity: parity_short(c.parity.as_deref()),
                                            live: None,
                                            icons: self.icons(&dev_key, c.event_id),
                                            plot: false,
                                            tip: None,
                                            selected: shown.as_ref()
                                                == Some(&(ip.clone(), c.event_id)),
                                        });
                                    }
                                }
                                if rows.is_empty() {
                                    ui.label("— нет замеров —");
                                    return;
                                }
                                let cols = EventCols { live: false, local: true, plot: false };
                                let table = fold_id.with("table");
                                match events_table(ui, table, cols, &rows, &dev_key, &mut sel, not_local) {
                                    TableAction::Open(i) => {
                                        pick_direct = Some((ip.clone(), rows[i].event_id));
                                    }
                                    TableAction::Mark(mark, on) => mark_action = Some((mark, on)),
                                    TableAction::None => {}
                                }
                            }
                        });
                        fold.store(ui.ctx());
                    }

                    // Сохранённые в calibration.db: список прочитан при старте,
                    // точки замера подгружаются только при нажатии на него.
                    ui.add_space(10.0);
                    ui.separator();
                    egui::CollapsingHeader::new("Сохранённые замеры (calibration.db)")
                        .default_open(true)
                        .show(ui, |ui| {
                            ui.horizontal(|ui| {
                                ui.label(format!("{} шт.", self.saved.len()));
                                if ui.button("обновить список").clicked() {
                                    refresh_saved = true;
                                }
                            });
                            if let Some(e) = &self.saved_error {
                                ui.colored_label(WAIT_BG, e.as_str());
                            }
                            // По приборам (ключам). Подпись — имя и последний IP из
                            // таблицы devices; у замеров без ключа прибор — это IP.
                            let mut devices: Vec<&str> =
                                self.saved.iter().map(|m| m.device_key.as_str()).collect();
                            devices.sort_unstable();
                            devices.dedup();
                            for dev in devices {
                                let info = self.saved.iter().find(|m| m.device_key == dev);
                                let ip = info.and_then(|m| m.last_ip.as_deref());
                                let host = info.and_then(|m| m.host.as_deref()).unwrap_or("");
                                let (title, tip) = match ip {
                                    Some(ip) if !host.is_empty() => {
                                        (format!("прибор {host} — {ip}"), format!("ключ прибора: {dev}"))
                                    }
                                    Some(ip) => (format!("прибор {ip}"), format!("ключ прибора: {dev}")),
                                    None => (format!("прибор {dev}"), "без ключа прибора".to_string()),
                                };
                                let list: Vec<&SavedMeta> =
                                    self.saved.iter().filter(|m| m.device_key == dev).collect();
                                let resp = egui::CollapsingHeader::new(title).show(ui, |ui| {
                                    let rows: Vec<EventRow> = list
                                        .iter()
                                        .map(|m| EventRow {
                                            when: saved_when(m),
                                            event_id: m.event_id,
                                            parity: parity_short(m.parity.as_deref()),
                                            live: None,
                                            icons: self.icons(dev, m.event_id),
                                            plot: m.source.as_deref() == Some(db::SRC_PLOT),
                                            tip: Some(format!("сохранён {}", m.saved_at)),
                                            selected: shown.as_ref()
                                                == Some(&(m.device_key.clone(), m.event_id)),
                                        })
                                        .collect();
                                    // Здесь все замеры локальные — колонки «база» нет.
                                    let cols = EventCols { live: false, local: false, plot: true };
                                    let id = egui::Id::new(("saved_events", dev));
                                    match events_table(ui, id, cols, &rows, dev, &mut sel, not_local) {
                                        TableAction::Open(i) => open_req = Some(list[i].clone()),
                                        TableAction::Mark(mark, on) => mark_action = Some((mark, on)),
                                        TableAction::None => {}
                                    }
                                });
                                resp.header_response.on_hover_text(tip);
                            }
                        });
                });

                self.multi_sel = sel;
                if let Some((mark, on)) = mark_action {
                    self.mark_selected(mark, on);
                }
                if let Some((ip, event_id, is_live)) = pick_agent {
                    self.select_event(&ip, event_id, is_live, true, ctx);
                }
                if let Some(key) = pick_direct {
                    self.selected = Some(key);
                    self.overlay = None;
                    self.device_page = None;
                }
                if refresh_saved {
                    let (saved, error) = read_saved_list(&self.cal);
                    self.saved = saved;
                    self.saved_error = error;
                }
                if let Some(m) = open_req {
                    self.open_saved(m, ctx);
                }
            });
    }

    fn central_plot(&mut self, ctx: &egui::Context) {
        // Дебаунс наведения: пока курсор движется — не считаем значения и не
        // показываем тултип. «Замер» дольше HOVER_DELAY — включаем.
        let (pointer, now) = ctx.input(|i| (i.pointer.hover_pos(), i.time));
        if pointer != self.last_pointer_pos {
            self.last_pointer_pos = pointer;
            self.last_pointer_move = now;
        }
        let idle = now - self.last_pointer_move;
        let settled = pointer.is_some() && idle >= HOVER_DELAY;
        if pointer.is_some() && !settled {
            // Разбудить кадр, когда курсор замрёт, чтобы тултип появился без движения.
            ctx.request_repaint_after(std::time::Duration::from_secs_f64(
                (HOVER_DELAY - idle).max(0.0),
            ));
        }

        egui::CentralPanel::default().show(ctx, |ui| {
            // Страница прибора (настройки, калибровка) — вместо графиков.
            if let Some((key, tab)) = self.device_page.clone() {
                self.settings_panel(ui, ctx, &key, tab);
                return;
            }
            // Наложение отмеченных замеров прибора — кнопки-переключатели вверху.
            self.overlay_toolbar(ui);
            if self.overlay.is_some() {
                // Недостающие замеры группы — читать / догружать; правый щелчок на
                // наложении — окно времени выхода газа.
                self.group_update(ctx);
                self.anim_tick(ctx);
                if let Some((x_ms, pos)) = self.overlay_plot(ui) {
                    if let Some(key) = self.overlay.as_ref().map(|o| o.device_key.clone()) {
                        let saved = crate::calibui::load_holds(&self.cal, &key);
                        self.hold_dialog =
                            Some(crate::calibui::HoldDialog::new(key, x_ms, &saved, pos));
                    }
                }
                // Щелчок по графику во время анимации — пауза / продолжить.
                if self.anim_click.take() {
                    if let Some(a) = self.anim.as_mut() {
                        a.toggle_pause();
                    }
                }
                return;
            }
            if self.show_analysis {
                self.analysis_panel(ui);
                return;
            }

            // Для выбранного завершённого замера агента — повторная дозагрузка.
            if let Some((ip, id)) = self.selected.clone() {
                if let Some(st) = self.manager.server_state(&ip) {
                    if st.mode == Mode::Agent && st.live_event != Some(id) {
                        // Судьба запроса этого замера.
                        let sent = st.sent.as_ref().filter(|s| s.what == Asked::Get(id));
                        ui.horizontal(|ui| {
                            ui.label(format!("{ip} · замер {id} (завершён)"));
                            if ui.button("обновить загрузку").clicked() {
                                self.manager.request_event(&ip, id);
                            }
                            if let Some(s) = sent {
                                match s.state {
                                    ReqState::Waiting => {
                                        ui.spinner();
                                        ui.label(format!(
                                            "запрос отправлен {} с назад, ждём ответ…",
                                            s.at.elapsed().as_secs()
                                        ));
                                    }
                                    ReqState::Answered => {
                                        ui.label(s.detail.as_deref().unwrap_or("загружен"));
                                    }
                                    ReqState::Empty => {
                                        ui.colored_label(DOT_RED, "замер пуст");
                                    }
                                    ReqState::Lost => {
                                        ui.colored_label(DOT_RED, "нет ответа: связь прервалась");
                                    }
                                }
                            }
                        });
                        // Почему пуст — целиком, с переносом строк (текст можно выделить).
                        if let Some(s) = sent.filter(|s| s.state == ReqState::Empty) {
                            ui.colored_label(DOT_RED, s.detail.as_deref().unwrap_or(""));
                        }
                    }
                }
            }

            let Some((src, event_id)) = self.target_cycle() else {
                ui.centered_and_justified(|ui| ui.label("Нет данных — ожидание цикла…"));
                return;
            };

            let Ok(store) = self.store.lock() else {
                return;
            };
            let Some(cycle) = store
                .cycles()
                .iter()
                .find(|c| c.source == src && c.event_id == event_id)
            else {
                ui.centered_and_justified(|ui| ui.label("Нет данных для выбранного цикла"));
                return;
            };

            // Над графиком: чётность цикла и, для архивного замера из mgaplot2.db,
            // откуда он. Из таблицы plot данные сокращённые (подробности — в подсказке).
            if cycle.parity.is_some() || cycle.origin.is_some() {
                ui.horizontal(|ui| {
                    if let Some(word) = parity_word(cycle.parity.as_deref()) {
                        ui.label(egui::RichText::new(format!("Цикл {word}")).strong());
                    }
                    match cycle.origin.as_deref() {
                        Some(t) if t == db::SRC_PLOT => {
                            ui.colored_label(DOT_RED, "Сокращённые данные").on_hover_text(
                                "Замер из таблицы plot (mgaplot2.db): нет sns1 и sns1_temp, \
                                 отсчётов примерно вдвое меньше",
                            );
                        }
                        Some(t) => {
                            ui.colored_label(
                                DOT_GRAY,
                                format!("Архив: замер из таблицы {t} (mgaplot2.db)"),
                            );
                        }
                        None => {}
                    }
                });
            }

            // Все серии на одном холсте: каждую нормируем из её диапазона в общий
            // 0..1 («разные шкалы»). Y-числа и стандартный ридаут координат не
            // показываем — вместо них свой тултип с реальными значениями.
            let show_pressure = self.show_pressure;
            let show_sns1 = self.show_sns1;
            let line_width = self.line_width;
            // Дальше длины цикла (gascalc.conf) не рисуем — цикл там уже завершён.
            let cut = self.cycle_cut(&src, cycle.parity.as_deref());
            let resp = Plot::new("plot")
                .legend(Legend::default())
                .x_axis_formatter(axis_seconds)
                .include_x(0.0)
                .include_x(MIN_X)
                .include_y(0.0)
                .include_y(1.0)
                .set_margin_fraction(egui::Vec2::ZERO)
                .show_axes([true, false])
                .show_x(false)
                .show_y(false)
                .show(ui, |p| {
                    // Видимый диапазон X (сдвиг левее 0 запрещён, двойной щелчок —
                    // весь график). По нему прореживание: рисуем только точки в окне,
                    // и пока их меньше лимита — без прореживания (зум показывает
                    // реальные данные).
                    let (x_min, x_max) = view_x(p);

                    p.line(
                        Line::new(visible_points(&cycle.sns2, SNS2_RANGE, x_min, x_max, cut))
                            .color(COLOR_SNS2)
                            .name("sns2")
                            .width(line_width),
                    );
                    if show_sns1 {
                        p.line(
                            Line::new(visible_points(&cycle.sns1, SNS1_RANGE, x_min, x_max, cut))
                                .color(COLOR_SNS1)
                                .name("sns1")
                                .width(line_width),
                        );
                    }
                    p.line(
                        Line::new(visible_points(&cycle.sns2_temp, SNS2_TEMP_RANGE, x_min, x_max, cut))
                            .color(COLOR_SNS2_TEMP)
                            .name("sns2_temp")
                            .width(line_width),
                    );
                    p.line(
                        Line::new(visible_points(
                            &cycle.column_temp,
                            COLUMN_TEMP_RANGE,
                            x_min,
                            x_max,
                            cut,
                        ))
                        .color(COLOR_COLUMN_TEMP)
                        .name("column_temp")
                        .width(line_width),
                    );
                    if show_pressure {
                        p.line(
                            Line::new(visible_points(
                                &cycle.pressure,
                                PRESSURE_RANGE,
                                x_min,
                                x_max,
                                cut,
                            ))
                            .color(COLOR_PRESSURE)
                            .name("pressure")
                            .width(line_width),
                        );
                    }

                    // Наведение считаем только когда курсор «замер» (дебаунс) —
                    // при активном движении мыши пропускаем всю работу наведения.
                    if !settled {
                        return None;
                    }
                    // При наведении — ближайшие по X точки каждой серии: маркеры на
                    // холсте + данные для тултипа (реальные, не нормированные).
                    let Some(ptr) = p.pointer_coordinate() else {
                        return None;
                    };
                    let x = ptr.x;
                    let mut rows: Vec<String> = Vec::new();
                    let mut series: Vec<(&str, &VecDeque<Point>, (f64, f64), ValFmt)> = vec![
                        ("sns2", &cycle.sns2, SNS2_RANGE, ValFmt::Signal),
                        ("sns2_temp", &cycle.sns2_temp, SNS2_TEMP_RANGE, ValFmt::Temp),
                        ("column_temp", &cycle.column_temp, COLUMN_TEMP_RANGE, ValFmt::Temp),
                    ];
                    if show_sns1 {
                        series.push(("sns1", &cycle.sns1, SNS1_RANGE, ValFmt::Signal));
                    }
                    if show_pressure {
                        series.push(("pressure", &cycle.pressure, PRESSURE_RANGE, ValFmt::Plain));
                    }
                    for (name, buf, range, how) in series {
                        // За длиной цикла точек на графике нет — и в подсказке тоже.
                        if let Some([px, val]) = nearest(buf, x.min(cut)).filter(|p| p[0] <= cut) {
                            rows.push(format!("{name}: {}", how.show(val)));
                            p.points(
                                Points::new(vec![[px, norm(val, range)]])
                                    .radius(4.0_f32)
                                    .color(egui::Color32::from_rgb(40, 40, 40)),
                            );
                        }
                    }
                    if rows.is_empty() {
                        return None;
                    }
                    p.vline(VLine::new(x).color(egui::Color32::from_gray(120)));
                    Some((x, rows))
                });

            let plot_rect = resp.response.rect;
            if let Some((x, rows)) = resp.inner {
                resp.response.on_hover_ui_at_pointer(|ui| {
                    ui.strong(format!("время: {} сек", seconds(x)));
                    for row in rows {
                        ui.label(row);
                    }
                });
            }
            drop(store);

            // Свойства показанного завершённого замера — блоком на холсте, под легендой.
            let legend_rows = 3 + usize::from(show_sns1) + usize::from(show_pressure);
            let key = self.device_key(&src);
            self.marks_block(ctx, plot_rect, legend_rows, &key, event_id);
        });
    }
}

/// Видимый диапазон X графика. Панорамирование левее 0 запрещено: окно сдвигается
/// к нулю (стена слева), ширина сохраняется. Двойной щелчок — весь график:
/// границы снова по данным, а серии, скрытые щелчком по легенде, остаются скрытыми.
pub(crate) fn view_x(p: &mut egui_plot::PlotUi) -> (f64, f64) {
    let b = p.plot_bounds();
    if p.response().double_clicked() {
        p.set_auto_bounds(egui::Vec2b::new(true, true));
        return (b.min()[0].max(0.0), b.max()[0]);
    }
    let (mut x_min, mut x_max) = (b.min()[0], b.max()[0]);
    if x_min < 0.0 {
        let width = x_max - x_min;
        x_min = 0.0;
        x_max = width;
        p.set_plot_bounds(PlotBounds::from_min_max(
            [x_min, b.min()[1]],
            [x_max, b.max()[1]],
        ));
    }
    (x_min, x_max)
}

/// Нормирует одно значение из диапазона (lo, hi) в 0..1.
fn norm(v: f64, range: (f64, f64)) -> f64 {
    let (lo, hi) = range;
    (v - lo) / (hi - lo).abs().max(f64::EPSILON)
}

/// Нормированные точки серии в пределах видимого окна X `[x_min, x_max]` (+ по одной
/// точке за каждым краем, чтобы линия доходила до границ экрана).
///
/// Прореживание зависит от зума (по числу точек **в окне**): пока их меньше
/// `MAX_RENDER_POINTS` — рисуем все. Иначе — покорзиночно min/max по значению, что
/// сохраняет пики и не рисует длинных прямых мимо экстремумов. Первую и последнюю
/// видимые точки включаем всегда. Выход **строго возрастает по X**: если в буфере
/// вдруг оказалась точка «назад», сегмент в обратную сторону не добавляем — это
/// убирает артефакт «линия от последней точки к первой». Буфер отсортирован по X,
/// края окна ищем бинарным поиском.
///
/// `x_cut` — длина цикла (gascalc.conf, мс): точки дальше неё не рисуются вовсе
/// (цикл там уже завершён); `f64::INFINITY` — без обрезки.
pub(crate) fn visible_points(
    buf: &VecDeque<Point>,
    range: (f64, f64),
    x_min: f64,
    x_max: f64,
    x_cut: f64,
) -> PlotPoints {
    // Точки до длины цикла включительно — индексы `..end`.
    let end = buf.partition_point(|p| p[0] <= x_cut);
    if end == 0 {
        return PlotPoints::from(Vec::new());
    }
    let lo = buf.partition_point(|p| p[0] < x_min).saturating_sub(1).min(end - 1);
    let hi = (buf.partition_point(|p| p[0] <= x_max) + 1).min(end);
    if lo >= hi {
        return PlotPoints::from(Vec::new());
    }
    let count = hi - lo;

    let mut out: Vec<[f64; 2]> = Vec::with_capacity(MAX_RENDER_POINTS + 4);
    // Добавляет точку, только если её X строго больше предыдущего — гарантия
    // монотонности выхода (никаких сегментов в обратную сторону).
    let push_sorted = |out: &mut Vec<[f64; 2]>, p: Point| {
        if out.last().map_or(true, |l| p[0] > l[0]) {
            out.push([p[0], norm(p[1], range)]);
        }
    };

    if count <= MAX_RENDER_POINTS {
        for i in lo..hi {
            push_sorted(&mut out, buf[i]);
        }
    } else {
        // Корзины по индексу; в каждой — экстремумы по значению (сохраняем пики).
        let buckets = (MAX_RENDER_POINTS / 2).max(1);
        push_sorted(&mut out, buf[lo]); // первая видимая точка — всегда
        for b in 0..buckets {
            let start = lo + b * count / buckets;
            let end = lo + (b + 1) * count / buckets;
            if start >= end {
                continue;
            }
            let (mut i_min, mut i_max) = (start, start);
            for i in start..end {
                if buf[i][1] < buf[i_min][1] {
                    i_min = i;
                }
                if buf[i][1] > buf[i_max][1] {
                    i_max = i;
                }
            }
            // В порядке возрастания X (по индексу), чтобы не было разворота.
            let (a, c) = if i_min <= i_max { (i_min, i_max) } else { (i_max, i_min) };
            push_sorted(&mut out, buf[a]);
            if c != a {
                push_sorted(&mut out, buf[c]);
            }
        }
        push_sorted(&mut out, buf[hi - 1]); // последняя видимая точка — всегда
    }

    PlotPoints::from(out)
}

/// Ближайшая по X точка серии (сырое значение, не нормированное).
/// Бинарный поиск: `cycle_time` внутри цикла монотонно растёт, поэтому буфер
/// отсортирован по X — O(log n) вместо перебора всего буфера на каждом кадре.
fn nearest(buf: &VecDeque<Point>, x: f64) -> Option<Point> {
    if buf.is_empty() {
        return None;
    }
    let i = buf.partition_point(|p| p[0] < x); // первый элемент с X >= цели
    let lo = if i > 0 { Some(buf[i - 1]) } else { None };
    let hi = if i < buf.len() { Some(buf[i]) } else { None };
    match (lo, hi) {
        (Some(a), Some(b)) => Some(if (x - a[0]).abs() <= (b[0] - x).abs() { a } else { b }),
        (Some(a), None) => Some(a),
        (None, Some(b)) => Some(b),
        (None, None) => None,
    }
}

/// Формат значения для тултипа: крупные сигналы — без дроби, мелкие — с двумя знаками.
fn fmt_val(v: f64) -> String {
    if v.abs() >= 1000.0 {
        format!("{v:.0}")
    } else {
        format!("{v:.2}")
    }
}

/// Время цикла (мс) в целых секундах.
pub(crate) fn seconds(ms: f64) -> String {
    format!("{:.0}", ms / 1000.0)
}

/// Сигнал (отсчёты АЦП) в миллионах отсчётов, два знака после запятой.
pub(crate) fn signal(v: f64) -> String {
    // Округляем сами; «+ 0.0» превращает -0.0 в 0.0 — без «-0.00» у малых значений.
    format!("{:.2}", (v / 10_000.0).round() / 100.0 + 0.0)
}

/// Подпись оси времени: мс → целые секунды. Если шаг сетки меньше секунды
/// (сильный зум), подписываются только целые секунды — без повторов «50 50 51».
pub(crate) fn axis_seconds(mark: GridMark, _range: &RangeInclusive<f64>) -> String {
    on_step(mark, 1000.0).map(seconds).unwrap_or_default()
}

/// Подпись оси сигнала: / 1 000 000, два знака. Если шаг сетки меньше 0,01
/// (10 000 отсчётов), подписываются только кратные 0,01 — без повторов «0.00 0.00».
pub(crate) fn axis_signal(mark: GridMark, _range: &RangeInclusive<f64>) -> String {
    on_step(mark, 10_000.0).map(signal).unwrap_or_default()
}

/// Значение отметки сетки, если её стоит подписывать при шаге подписи `unit`:
/// сетка не мельче `unit` — любая, мельче — только кратные `unit`.
pub(crate) fn on_step(mark: GridMark, unit: f64) -> Option<f64> {
    let k = mark.value / unit;
    (mark.step_size >= unit || (k - k.round()).abs() < 1e-6).then_some(mark.value)
}

/// Как показывать значение серии в тултипе.
#[derive(Clone, Copy)]
enum ValFmt {
    /// Сигнал АЦП: / 1 000 000, два знака.
    Signal,
    /// Температура, °C.
    Temp,
    /// Как есть.
    Plain,
}

impl ValFmt {
    fn show(self, v: f64) -> String {
        match self {
            ValFmt::Signal => signal(v),
            ValFmt::Temp => format!("{} °C", fmt_val(v)),
            ValFmt::Plain => fmt_val(v),
        }
    }
}

/// Список сохранённых замеров из calibration.db (и ошибка, если не прочитался).
fn read_saved_list(cal: &Mutex<CalDb>) -> (Vec<SavedMeta>, Option<String>) {
    match cal.lock() {
        Ok(c) => match db::load_saved_list(&c.conn, SAVED_LIMIT) {
            Ok(list) => (list, None),
            Err(e) => (Vec::new(), Some(format!("список не прочитан: {e}"))),
        },
        Err(_) => (Vec::new(), Some("БД calibration недоступна".to_string())),
    }
}

/// Время начала сохранённого замера до минут; дата — из saved_at, если в
/// started_at её нет.
fn saved_when(m: &SavedMeta) -> String {
    if m.started_at.contains('-') {
        minutes(&m.started_at)
    } else {
        let date = m.saved_at.get(..10).unwrap_or("");
        format!("{date} {}", minutes(&m.started_at))
    }
}

/// Строка таблицы замеров.
struct EventRow {
    /// Время начала до минут (у архивных — с датой).
    when: String,
    event_id: i64,
    /// «чёт» / «нечёт»; пусто — чётность неизвестна.
    parity: &'static str,
    /// Кружок текущего (идущего) замера, цвет — свежесть данных; None — не текущий.
    live: Option<egui::Color32>,
    icons: Icons,
    /// Из таблицы plot mgaplot2.db — сокращённые данные.
    plot: bool,
    /// Подсказка к строке.
    tip: Option<String>,
    selected: bool,
}

/// Какие колонки есть у таблицы замеров, кроме времени, id и чётности.
#[derive(Clone, Copy)]
struct EventCols {
    /// Кружок текущего замера.
    live: bool,
    /// Значок «есть в локальной базе».
    local: bool,
    /// Пометка «plot».
    plot: bool,
}

/// Выделение замеров в списках — как в ОС: щелчок — один, Ctrl — добавить/убрать,
/// Shift — диапазон от опорного в той же таблице. Для отметок по правой кнопке.
#[derive(Default)]
struct MultiSel {
    /// Выделенные замеры: (ключ прибора, event_id).
    items: HashSet<(String, i64)>,
    /// Опорный замер для Shift: (таблица, event_id).
    anchor: Option<(egui::Id, i64)>,
}

impl MultiSel {
    fn contains(&self, dev: &str, event_id: i64) -> bool {
        self.items.contains(&(dev.to_string(), event_id))
    }

    /// Выделить только этот замер (он же — опорный).
    fn single(&mut self, table: egui::Id, dev: &str, event_id: i64) {
        self.items.clear();
        self.items.insert((dev.to_string(), event_id));
        self.anchor = Some((table, event_id));
    }

    /// Ctrl+щелчок: добавить или убрать замер (он — новый опорный).
    fn toggle(&mut self, table: egui::Id, dev: &str, event_id: i64) {
        let k = (dev.to_string(), event_id);
        if !self.items.remove(&k) {
            self.items.insert(k);
        }
        self.anchor = Some((table, event_id));
    }

    /// Shift+щелчок по строке `i`: все строки от опорной до неё (опорный — прежний);
    /// опорного в этой таблице нет — как обычный щелчок.
    fn range(&mut self, table: egui::Id, dev: &str, rows: &[EventRow], i: usize) {
        let from = self
            .anchor
            .filter(|(t, _)| *t == table)
            .and_then(|(_, ev)| rows.iter().position(|r| r.event_id == ev));
        match from {
            Some(a) => {
                self.items.clear();
                for r in &rows[a.min(i)..=a.max(i)] {
                    self.items.insert((dev.to_string(), r.event_id));
                }
            }
            None => self.single(table, dev, rows[i].event_id),
        }
    }
}

/// Что сделано в таблице замеров.
enum TableAction {
    None,
    /// Обычный щелчок по строке — открыть замер.
    Open(usize),
    /// Меню правой кнопки: поставить (`true`) или снять отметку у выделенных.
    Mark(&'static str, bool),
}

/// Меню правой кнопки у выделенных замеров: отметки. `not_local` — сколько из них нет
/// в calibration.db (в наложении появятся после загрузки).
fn mark_menu(ui: &mut egui::Ui, n: usize, not_local: usize) -> Option<(&'static str, bool)> {
    ui.weak(format!("выделено замеров: {n}"));
    const ITEMS: [(&str, bool, &str); 4] = [
        ("valid", true, "отметить достоверными"),
        ("favorite", true, "отметить избранными"),
        ("valid", false, "снять «достоверный»"),
        ("favorite", false, "снять «избранный»"),
    ];
    let mut out = None;
    for (k, (mark, on, text)) in ITEMS.iter().enumerate() {
        if k == 2 {
            ui.separator();
        }
        if ui.button(*text).clicked() {
            out = Some((*mark, *on));
            ui.close_menu();
        }
    }
    if not_local > 0 {
        ui.separator();
        ui.weak(format!(
            "не скачано в calibration.db: {not_local} — в наложении появятся после загрузки"
        ));
    }
    out
}

/// Таблица замеров: время | id | цикл | значки. У каждого значка своё место 12×12
/// (нет значка — пусто), поэтому ни подписи, ни соседние значки не сдвигаются.
/// Щелчок по текстовой ячейке — открыть замер; Ctrl/Shift — выделить несколько (`sel`,
/// `dev` — ключ прибора таблицы); правая кнопка — меню отметок выделенных.
#[allow(clippy::too_many_arguments)]
fn events_table(
    ui: &mut egui::Ui,
    id: egui::Id,
    cols: EventCols,
    rows: &[EventRow],
    dev: &str,
    sel: &mut MultiSel,
    not_local: usize,
) -> TableAction {
    let mut action = TableAction::None;
    egui::Grid::new(id)
        .striped(true)
        .min_col_width(0.0)
        .spacing(egui::vec2(8.0, 2.0))
        .show(ui, |ui| {
            let head = |ui: &mut egui::Ui, text: &str| {
                ui.label(egui::RichText::new(text).small().weak());
            };
            head(ui, "время");
            head(ui, "id");
            head(ui, "цикл");
            if cols.plot {
                head(ui, "");
            }
            head(ui, "");
            ui.end_row();
            for (i, r) in rows.iter().enumerate() {
                let marked = r.selected || sel.contains(dev, r.event_id);
                let texts = [
                    egui::RichText::new(r.when.as_str()),
                    egui::RichText::new(r.event_id.to_string()).monospace(),
                    egui::RichText::new(r.parity),
                ];
                let cells: Vec<egui::Response> = texts
                    .into_iter()
                    .map(|text| {
                        let resp = ui.selectable_label(marked, text);
                        match &r.tip {
                            Some(t) => resp.on_hover_text(t.as_str()),
                            None => resp,
                        }
                    })
                    .collect();
                if cols.plot {
                    if r.plot {
                        ui.label("plot")
                            .on_hover_text("сокращённые данные: из таблицы plot mgaplot2.db");
                    } else {
                        ui.label("");
                    }
                }
                ui.horizontal(|ui| icon_slots(ui, cols, r.live, r.icons));
                ui.end_row();

                if cells.iter().any(|c| c.clicked()) {
                    let m = ui.input(|inp| inp.modifiers);
                    if m.shift {
                        sel.range(id, dev, rows, i);
                    } else if m.command {
                        sel.toggle(id, dev, r.event_id);
                    } else {
                        sel.single(id, dev, r.event_id);
                        action = TableAction::Open(i);
                    }
                }
                // Правая кнопка по невыделенному — выделение сменяется на него (как в ОС).
                if cells.iter().any(|c| c.secondary_clicked()) && !sel.contains(dev, r.event_id) {
                    sel.single(id, dev, r.event_id);
                }
                for c in &cells {
                    c.context_menu(|ui| {
                        if let Some((mark, on)) = mark_menu(ui, sel.items.len(), not_local) {
                            action = TableAction::Mark(mark, on);
                        }
                    });
                }
            }
        });
    action
}

/// Значки замера на постоянных местах: [● текущий] [база] ★ ✓ ✗.
fn icon_slots(ui: &mut egui::Ui, cols: EventCols, live: Option<egui::Color32>, icons: Icons) {
    ui.spacing_mut().item_spacing.x = 3.0;
    if cols.live {
        slot(ui, live.is_some(), "текущий замер (цвет — свежесть данных)", |ui| {
            status_dot(ui, live.unwrap_or(DOT_GRAY))
        });
    }
    if cols.local {
        slot(ui, icons.local, LOCAL_HINT, db_icon);
    }
    slot(ui, icons.favorite, "избранный", |ui| star(ui, STAR_GOLD));
    slot(ui, icons.valid, "достоверный", |ui| check(ui, CHECK_GREEN));
    slot(ui, icons.reject, "брак", |ui| cross(ui, CROSS_RED));
}

/// Место под значок — всегда 12×12; сам значок рисуется, если `on`.
fn slot(
    ui: &mut egui::Ui,
    on: bool,
    tip: &str,
    draw: impl FnOnce(&mut egui::Ui) -> egui::Response,
) {
    if on {
        draw(ui).on_hover_text(tip);
    } else {
        let _ = ui.allocate_exact_size(egui::vec2(12.0, 12.0), egui::Sense::hover());
    }
}

/// Индикаторы сервера: связь, приём данных и (у агента) отправка запроса.
/// Подробности — во всплывающей подсказке.
fn link_indicators(ui: &mut egui::Ui, ctx: &egui::Context, st: &ServerState) {
    // Связь: TCP-соединение есть / нет (идёт переподключение).
    let (c, tip) = if st.connected {
        (DOT_GREEN, "соединение есть".to_string())
    } else {
        (DOT_RED, "нет соединения — переподключение".to_string())
    };
    indicator(ui, "связь", c, &tip);

    // Приём: байты идут / тишина / давно нет. Будим кадр к следующему порогу,
    // чтобы цвет сменился и без новых данных.
    let rx_age = st.last_rx.map(|t| t.elapsed());
    let (c, tip) = match rx_age {
        Some(a) if a < RX_ACTIVE => (DOT_GREEN, "данные идут".to_string()),
        Some(a) if a < DATA_TIMEOUT => (DOT_YELLOW, format!("последние данные {} с назад", a.as_secs())),
        Some(a) => (DOT_RED, format!("нет данных {} с", a.as_secs())),
        None => (DOT_GRAY, "данных ещё не было".to_string()),
    };
    indicator(ui, "приём", c, &tip);
    match rx_age {
        Some(a) if a < RX_ACTIVE => ctx.request_repaint_after(RX_ACTIVE - a),
        Some(a) if a < DATA_TIMEOUT => ctx.request_repaint_after(DATA_TIMEOUT - a),
        _ => {}
    }

    // Запрос (только агент): ждём ответ / ответ получен / пусто / связь оборвалась.
    if st.mode == Mode::Agent {
        let (c, tip) = match &st.sent {
            Some(s) => {
                let what = s.what.label();
                let ago = s.at.elapsed().as_secs();
                let detail = s.detail.as_deref().unwrap_or("");
                match s.state {
                    ReqState::Waiting => (DOT_YELLOW, format!("{what}: отправлен {ago} с назад, ждём ответ")),
                    ReqState::Answered => (DOT_GREEN, format!("{what}: ответ получен (отправлен {ago} с назад) {detail}")),
                    ReqState::Empty => (DOT_RED, format!("{what}: пусто — {detail}")),
                    ReqState::Lost => (DOT_RED, format!("{what}: нет ответа — связь прервалась")),
                }
            }
            None => (DOT_GRAY, "запросов ещё не было".to_string()),
        };
        indicator(ui, "запрос", c, &tip);
    }
}

/// Скорость приёма от прибора по сети (то, что идёт по проводу — у агента это
/// уже сжатое); в подсказке — после распаковки, степень сжатия и итог.
fn traffic_label(ui: &mut egui::Ui, st: &ServerState) {
    let mut tip = format!("по сети за последнюю секунду: принято {}", fmt_rate(st.rx_rate));
    if st.mode == Mode::Agent {
        tip += &format!("\nпосле распаковки: {}", fmt_rate(st.rx_plain_rate));
        if st.rx_rate > 0.0 {
            tip += &format!(" (сжатие ×{:.1})", st.rx_plain_rate / st.rx_rate);
        }
    }
    tip += &format!("\nвсего принято с включения: {}", fmt_bytes(st.rx_total));
    // В скобках — сколько принято с подключения (за сеанс монитора).
    ui.label(format!("трафик: вх {} ({})", fmt_rate(st.rx_rate), fmt_bytes(st.rx_total)))
        .on_hover_text(tip);
}

/// Кнопка-шестерёнка «настройки прибора» (рисуется painter'ом: в шрифте символа может
/// не быть). `selected` — настройки этого прибора открыты: кнопка подсвечена.
fn gear_button(ui: &mut egui::Ui, selected: bool) -> egui::Response {
    use std::f32::consts::TAU;
    let (rect, resp) = ui.allocate_exact_size(egui::vec2(18.0, 18.0), egui::Sense::click());
    let painter = ui.painter();
    if selected || resp.hovered() {
        let fill = if selected {
            ui.visuals().selection.bg_fill
        } else {
            ui.visuals().widgets.hovered.weak_bg_fill
        };
        painter.rect_filled(rect, 3.0, fill);
    }
    let color = if selected || resp.hovered() {
        ui.visuals().strong_text_color()
    } else {
        egui::Color32::from_gray(100)
    };
    let c = rect.center();
    // Восемь зубцов-трапеций и кольцо поверх.
    for k in 0..8 {
        let a = k as f32 * TAU / 8.0;
        let dir = egui::vec2(a.cos(), a.sin());
        let side = egui::vec2(-dir.y, dir.x);
        let tooth = vec![
            c + dir * 4.0 + side * 1.8,
            c + dir * 7.0 + side * 1.3,
            c + dir * 7.0 - side * 1.3,
            c + dir * 4.0 - side * 1.8,
        ];
        painter.add(egui::Shape::convex_polygon(tooth, color, egui::Stroke::NONE));
    }
    painter.circle_stroke(c, 3.6, egui::Stroke::new(2.6_f32, color));
    resp
}

/// Байт/с → «12.3 КБ/с».
fn fmt_rate(bytes_per_sec: f64) -> String {
    format!("{:.1} КБ/с", bytes_per_sec / 1024.0)
}

/// Байты → «850.0 КБ» / «12.4 МБ».
fn fmt_bytes(bytes: u64) -> String {
    let kb = bytes as f64 / 1024.0;
    if kb < 1024.0 {
        format!("{kb:.1} КБ")
    } else {
        format!("{:.1} МБ", kb / 1024.0)
    }
}

/// Кружок + подпись; подробности — во всплывающей подсказке.
fn indicator(ui: &mut egui::Ui, label: &str, color: egui::Color32, tip: &str) {
    ui.horizontal(|ui| {
        ui.spacing_mut().item_spacing.x = 2.0;
        status_dot(ui, color);
        ui.label(label);
    })
    .response
    .on_hover_text(tip);
}

/// Светлая тема с заметными кнопками: в стандартной светлой теме egui кнопки почти
/// сливаются с фоном — делаем фон темнее, добавляем рамку и поля побольше.
/// Рамка `inactive.bg_stroke` заодно чётче обводит поля ввода и галочки.
pub fn apply_style(ctx: &egui::Context) {
    let mut visuals = egui::Visuals::light();
    let w = &mut visuals.widgets;
    w.inactive.weak_bg_fill = egui::Color32::from_gray(214);
    w.inactive.bg_stroke = egui::Stroke::new(1.0_f32, egui::Color32::from_gray(140));
    w.hovered.weak_bg_fill = egui::Color32::from_gray(196);
    w.hovered.bg_stroke = egui::Stroke::new(1.0_f32, egui::Color32::from_gray(80));
    w.active.weak_bg_fill = egui::Color32::from_gray(176);
    w.active.bg_stroke = egui::Stroke::new(1.0_f32, egui::Color32::from_gray(60));
    ctx.set_visuals(visuals);
    ctx.style_mut(|s| s.spacing.button_padding = egui::vec2(10.0, 4.0));
}

/// Чётность цикла коротко — в таблице замеров: «чёт» / «нечёт» / пусто.
fn parity_short(parity: Option<&str>) -> &'static str {
    match parity {
        Some(p) if p == db::PARITY_EVEN => "чёт",
        Some(p) if p == db::PARITY_ODD => "нечёт",
        _ => "",
    }
}

/// Длины циклов прибора для подсказки.
fn cycle_lengths_text(c: &CycleLengths) -> String {
    if let Some(e) = &c.error {
        return format!("длины циклов не прочитаны: {e}");
    }
    let s = |v: Option<f64>| v.map_or("не задана".to_string(), |v| format!("{v} с"));
    format!(
        "длина цикла (gascalc.conf): нечётный {}, чётный {} — дальше графики не рисуются",
        s(c.odd_s),
        s(c.even_s)
    )
}

/// Длина цикла данной чётности, мс; длин нет — без обрезки (`f64::INFINITY`).
fn cut_ms(lens: Option<&CycleLengths>, parity: Option<&str>) -> f64 {
    lens.and_then(|c| c.limit_ms(parity)).unwrap_or(f64::INFINITY)
}

/// Строка состояния постоянной высоты: появление и исчезновение текста или крутилки не
/// сдвигает то, что ниже.
fn status_line(ui: &mut egui::Ui, add: impl FnOnce(&mut egui::Ui)) {
    let h = ui.spacing().interact_size.y;
    let w = ui.available_width();
    ui.allocate_ui_with_layout(
        egui::vec2(w, h),
        egui::Layout::left_to_right(egui::Align::Center),
        |ui| {
            ui.set_min_height(h);
            add(ui);
        },
    );
}

/// Граница фильтра по id из поля ввода: пусто — без границы, Err — не число.
fn id_bound(s: &str) -> Result<Option<i64>, std::num::ParseIntError> {
    let s = s.trim();
    if s.is_empty() {
        return Ok(None);
    }
    s.parse().map(Some)
}

/// Поле ввода границы id: узкое; не число — текст красный. true — текст изменён.
fn id_edit(ui: &mut egui::Ui, text: &mut String) -> bool {
    let bad = id_bound(text).is_err();
    let mut edit = egui::TextEdit::singleline(text).desired_width(56.0).hint_text("—");
    if bad {
        edit = edit.text_color(CROSS_RED);
    }
    let hint = if bad {
        "не число — граница не действует"
    } else {
        "id замера, включительно; пусто — без границы"
    };
    ui.add(edit).on_hover_text(hint).changed()
}

/// Чётность цикла словом — для надписи над графиком.
fn parity_word(parity: Option<&str>) -> Option<&'static str> {
    match parity {
        Some(p) if p == db::PARITY_EVEN => Some("чётный"),
        Some(p) if p == db::PARITY_ODD => Some("нечётный"),
        _ => None,
    }
}

/// Значки замера в списках.
#[derive(Clone, Copy, Default)]
struct Icons {
    /// Есть в локальной БД (calibration.db).
    local: bool,
    favorite: bool,
    valid: bool,
    reject: bool,
}

/// Цилиндр «база данных» (рисуется painter'ом): корпус, светлая крышка и дуга
/// между «дисками». Корпус (прямоугольник + нижний полуэллипс) и крышка выпуклые —
/// заливаются как есть; обход — по часовой стрелке, как у звёздочки.
fn db_icon(ui: &mut egui::Ui) -> egui::Response {
    use std::f32::consts::PI;
    let (rect, resp) = ui.allocate_exact_size(egui::vec2(12.0, 12.0), egui::Sense::hover());
    let r = rect.shrink2(egui::vec2(1.5, 0.5));
    let (cx, rx, ry) = (r.center().x, r.width() / 2.0, 1.8_f32);
    let (top, bottom) = (r.top() + ry, r.bottom() - ry);
    // Нижний полуэллипс на уровне `cy` — справа налево (ось y вниз).
    let arc = |cy: f32| -> Vec<egui::Pos2> {
        (0..=12)
            .map(|i| {
                let a = PI * i as f32 / 12.0;
                egui::pos2(cx + rx * a.cos(), cy + ry * a.sin())
            })
            .collect()
    };
    let mut body = vec![egui::pos2(cx - rx, top), egui::pos2(cx + rx, top)];
    body.extend(arc(bottom));
    let cap: Vec<egui::Pos2> = (0..24)
        .map(|i| {
            let a = 2.0 * PI * i as f32 / 24.0;
            egui::pos2(cx + rx * a.cos(), top + ry * a.sin())
        })
        .collect();
    let painter = ui.painter();
    painter.add(egui::Shape::convex_polygon(body, DB_BLUE, egui::Stroke::NONE));
    painter.add(egui::Shape::convex_polygon(cap, DB_CAP, egui::Stroke::NONE));
    painter.add(egui::Shape::line(arc((top + bottom) / 2.0), egui::Stroke::new(1.0_f32, DB_CAP)));
    resp
}

/// Галочка (рисуется painter'ом, как и остальные значки).
fn check(ui: &mut egui::Ui, color: egui::Color32) -> egui::Response {
    let (rect, resp) = ui.allocate_exact_size(egui::vec2(12.0, 12.0), egui::Sense::hover());
    let r = rect.shrink(2.0);
    let points = vec![
        egui::pos2(r.left(), r.center().y),
        egui::pos2(r.left() + r.width() * 0.38, r.bottom()),
        egui::pos2(r.right(), r.top()),
    ];
    ui.painter().add(egui::Shape::line(points, egui::Stroke::new(2.0_f32, color)));
    resp
}

/// Крестик.
fn cross(ui: &mut egui::Ui, color: egui::Color32) -> egui::Response {
    let (rect, resp) = ui.allocate_exact_size(egui::vec2(12.0, 12.0), egui::Sense::hover());
    let r = rect.shrink(2.5);
    let stroke = egui::Stroke::new(2.0_f32, color);
    ui.painter().line_segment([r.left_top(), r.right_bottom()], stroke);
    ui.painter().line_segment([r.right_top(), r.left_bottom()], stroke);
    resp
}

/// Пятиконечная звёздочка (рисуется painter'ом: в шрифте символа может не быть).
/// Звезда невыпуклая, поэтому заливается выпуклыми частями: пятиугольник + 5 лучей.
fn star(ui: &mut egui::Ui, color: egui::Color32) -> egui::Response {
    use std::f32::consts::{FRAC_PI_2, PI};
    let (rect, resp) = ui.allocate_exact_size(egui::vec2(12.0, 12.0), egui::Sense::hover());
    let c = rect.center();
    // Вершины через одну: внешние (кончики лучей) и внутренние, от верхнего луча
    // по часовой стрелке (ось y вниз).
    let vertex = |k: usize, r: f32| {
        let a = -FRAC_PI_2 + k as f32 * PI / 5.0;
        c + egui::vec2(a.cos() * r, a.sin() * r)
    };
    let outer: Vec<egui::Pos2> = (0..5).map(|i| vertex(2 * i, 5.8)).collect();
    let inner: Vec<egui::Pos2> = (0..5).map(|i| vertex(2 * i + 1, 2.4)).collect();
    let painter = ui.painter();
    painter.add(egui::Shape::convex_polygon(inner.clone(), color, egui::Stroke::NONE));
    for i in 0..5 {
        let tip = vec![inner[(i + 4) % 5], outer[i], inner[i]];
        painter.add(egui::Shape::convex_polygon(tip, color, egui::Stroke::NONE));
    }
    resp
}

/// Небольшой цветной кружок-индикатор (рисуется painter'ом, а не символом шрифта).
fn status_dot(ui: &mut egui::Ui, color: egui::Color32) -> egui::Response {
    let (rect, resp) = ui.allocate_exact_size(egui::vec2(12.0, 12.0), egui::Sense::hover());
    ui.painter().circle_filled(rect.center(), 5.0, color);
    resp
}

/// Бейдж состояния: белый текст на цветном фоне со скруглением «почти овал».
fn status_pill(ui: &mut egui::Ui, text: &str, bg: egui::Color32) {
    egui::Frame::none()
        .fill(bg)
        .rounding(egui::Rounding::same(9.0))
        .inner_margin(egui::Margin::symmetric(8.0, 2.0))
        .show(ui, |ui| {
            ui.label(egui::RichText::new(text).color(egui::Color32::WHITE));
        });
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn id_bound_parses_fields() {
        assert_eq!(id_bound(""), Ok(None));
        assert_eq!(id_bound("  "), Ok(None));
        assert_eq!(id_bound(" 181 "), Ok(Some(181)));
        assert!(id_bound("18a").is_err());
    }

    /// Обрезка по длине цикла: точек дальше неё нет, в т.ч. «соседней за краем».
    #[test]
    fn visible_points_cut() {
        let buf: VecDeque<Point> = (0..10).map(|i| [i as f64 * 100.0, 0.5]).collect();
        let xs = |p: PlotPoints| p.points().iter().map(|q| q.x).collect::<Vec<_>>();
        let all = visible_points(&buf, (0.0, 1.0), 0.0, 1000.0, f64::INFINITY);
        assert_eq!(xs(all).len(), 10);
        let cut = visible_points(&buf, (0.0, 1.0), 0.0, 1000.0, 450.0);
        assert_eq!(xs(cut), [0.0, 100.0, 200.0, 300.0, 400.0]);
        assert!(xs(visible_points(&buf, (0.0, 1.0), 0.0, 1000.0, -1.0)).is_empty());
    }

    #[test]
    fn axis_labels() {
        assert_eq!(seconds(50_039.0), "50");
        assert_eq!(signal(-2_047_956.0), "-2.05");
        assert_eq!(signal(-3_000.0), "0.00");
        let r = 0.0..=1.0;
        let mark = |value, step_size| GridMark { value, step_size };
        // Сетка 10 с — подписана каждая отметка; сетка 0,5 с — только целые секунды.
        assert_eq!(axis_seconds(mark(20_000.0, 10_000.0), &r), "20");
        assert_eq!(axis_seconds(mark(20_500.0, 500.0), &r), "");
        assert_eq!(axis_seconds(mark(21_000.0, 500.0), &r), "21");
        // Сигнал: сетка 0,5 — подписи; сетка 0,005 — только кратные 0,01.
        assert_eq!(axis_signal(mark(-1_500_000.0, 500_000.0), &r), "-1.50");
        assert_eq!(axis_signal(mark(5_000.0, 5_000.0), &r), "");
        assert_eq!(axis_signal(mark(10_000.0, 5_000.0), &r), "0.01");
    }
}
