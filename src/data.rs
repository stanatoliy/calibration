use std::collections::{HashMap, VecDeque};

use broadcast_monitor::proto::ChunkPoint;
use broadcast_monitor::timefmt::START_FMT;

/// Один распарсенный замер из UDP-датаграммы RDPOLL.
///
/// Имена полей совпадают с JSON, поэтому структуру можно десериализовать напрямую.
/// Берём только то, что нужно для графиков; остальные поля JSON игнорируются.
#[derive(serde::Deserialize, Clone, Debug)]
pub struct Sample {
    /// id измерительного цикла; -1 — идёт прогрев (цикла ещё нет).
    pub event_id: i64,
    /// Время внутри цикла (хроматограммы), мс — ось X графиков.
    pub cycle_time: i64,
    /// Сырой сигнал детектора 1 (по умолчанию на графике не рисуется).
    #[serde(default)]
    pub sns1: i64,
    /// Сырой сигнал детектора 2 (отсчёты АЦП) — сигнал хроматограммы.
    #[serde(default)]
    pub sns2: i64,
    /// Температура нагревателя сенсора 2, °C (null пока неизвестна).
    #[serde(default)]
    pub sns2_temp: Option<f64>,
    /// Температура термостата колонки, °C (null пока неизвестна).
    #[serde(default)]
    pub column_temp: Option<f64>,
    /// Давление (по умолчанию на графике не рисуется).
    #[serde(default)]
    pub pressure: Option<f64>,
    /// Чётность цикла прибора из телеметрии ("odd" / "even"); None — пока неизвестна.
    #[serde(default)]
    pub cycle_parity: Option<String>,
}

/// Точка графика: [cycle_time (мс), значение].
pub type Point = [f64; 2];

/// Данные одного измерительного цикла. Цикл уникален по паре (источник, event_id),
/// чтобы циклы разных серверов не сливались.
pub struct EventCycle {
    /// Сервер-источник (IP), с которого пришли данные цикла.
    pub source: String,
    pub event_id: i64,
    /// Локальное время первого замера цикла, «ГГГГ-ММ-ДД ЧЧ:ММ» (`START_FMT`).
    pub started_at: String,
    /// Архивный замер — из какой таблицы mgaplot2.db (`db::SRC_SENSORS` /
    /// `db::SRC_PLOT`); None — живой или неизвестно. Показывается над графиком.
    pub origin: Option<String>,
    /// Чётность цикла (`db::PARITY_*`): из телеметрии или от агента; None — неизвестна.
    pub parity: Option<String>,
    pub sns1: VecDeque<Point>,
    pub sns2: VecDeque<Point>,
    pub sns2_temp: VecDeque<Point>,
    pub column_temp: VecDeque<Point>,
    pub pressure: VecDeque<Point>,
}

impl EventCycle {
    fn new(source: String, event_id: i64) -> Self {
        Self::with_time(
            source,
            event_id,
            chrono::Local::now().format(START_FMT).to_string(),
        )
    }

    fn with_time(source: String, event_id: i64, started_at: String) -> Self {
        Self {
            source,
            event_id,
            started_at,
            origin: None,
            parity: None,
            sns1: VecDeque::new(),
            sns2: VecDeque::new(),
            sns2_temp: VecDeque::new(),
            column_temp: VecDeque::new(),
            pressure: VecDeque::new(),
        }
    }

    fn clear_points(&mut self) {
        self.sns1.clear();
        self.sns2.clear();
        self.sns2_temp.clear();
        self.column_temp.clear();
        self.pressure.clear();
    }
}

/// Хранилище принятых данных, сгруппированных по `event_id`.
/// Делится между потоком-приёмником и GUI через `Arc<Mutex<…>>`.
pub struct DataStore {
    /// Циклы в порядке первого появления; самые старые вытесняются.
    cycles: Vec<EventCycle>,
    max_cycles: usize,
    max_points_per_series: usize,
}

impl DataStore {
    pub fn new(max_cycles: usize, max_points_per_series: usize) -> Self {
        Self {
            cycles: Vec::new(),
            max_cycles,
            max_points_per_series,
        }
    }

    /// Добавить замер в цикл сервера `source` (создаёт цикл при необходимости).
    /// Цикл ищется по паре (source, event_id) — event_id уникален внутри сервера.
    pub fn push(&mut self, source: &str, s: &Sample) {
        // Ось X — время внутри цикла, cycle_time (мс).
        let x = s.cycle_time as f64;

        let idx = match self
            .cycles
            .iter()
            .position(|c| c.event_id == s.event_id && c.source == source)
        {
            Some(i) => i,
            None => {
                // Вытесняем самый старый цикл при переполнении.
                if self.cycles.len() >= self.max_cycles {
                    self.cycles.remove(0);
                }
                self.cycles.push(EventCycle::new(source.to_string(), s.event_id));
                self.cycles.len() - 1
            }
        };

        let cap = self.max_points_per_series;
        let c = &mut self.cycles[idx];
        // Чётность цикла приходит в отсчётах телеметрии (когда известна).
        if let Some(p) = &s.cycle_parity {
            if c.parity.as_ref() != Some(p) {
                c.parity = Some(p.clone());
            }
        }
        // Гард монотонности: внутри цикла cycle_time строго растёт. Точку с
        // cycle_time не больше последнего отбрасываем — это дубликат (повторный
        // бэкафилл агента при реконнекте) или возврат назад. Иначе линия рисуется
        // «от конца в самое начало». sns2 есть в каждом отсчёте — берём его за эталон.
        if let Some(last) = c.sns2.back() {
            if x <= last[0] {
                return;
            }
        }
        push_capped(&mut c.sns2, [x, s.sns2 as f64], cap);
        push_capped(&mut c.sns1, [x, s.sns1 as f64], cap);
        if let Some(v) = s.sns2_temp {
            push_capped(&mut c.sns2_temp, [x, v], cap);
        }
        if let Some(v) = s.column_temp {
            push_capped(&mut c.column_temp, [x, v], cap);
        }
        if let Some(v) = s.pressure {
            push_capped(&mut c.pressure, [x, v], cap);
        }
    }

    pub fn cycles(&self) -> &[EventCycle] {
        &self.cycles
    }

    /// Замер в памяти и в нём есть точки (а не только что созданный пустой цикл).
    pub fn has_points(&self, source: &str, event_id: i64) -> bool {
        self.cycles
            .iter()
            .any(|c| c.source == source && c.event_id == event_id && !c.sns2.is_empty())
    }

    /// Подготовить цикл к загрузке из агента: создать/очистить его серии.
    /// Вызывается перед запросом Get, чтобы порции легли «с чистого листа».
    pub fn begin_load(&mut self, source: &str, event_id: i64, started_at: String) {
        if let Some(c) = self
            .cycles
            .iter_mut()
            .find(|c| c.source == source && c.event_id == event_id)
        {
            c.clear_points();
            c.origin = None;
            c.parity = None;
            if !started_at.is_empty() {
                c.started_at = started_at;
            }
        } else {
            if self.cycles.len() >= self.max_cycles {
                self.cycles.remove(0);
            }
            self.cycles
                .push(EventCycle::with_time(source.to_string(), event_id, started_at));
        }
    }

    /// Отметить, откуда архивный замер. У замера из таблицы plot нет sns1 — нули,
    /// записанные при загрузке, убираем, чтобы на графике не было ложной линии.
    pub fn set_origin(&mut self, source: &str, event_id: i64, origin: Option<String>) {
        if let Some(c) = self
            .cycles
            .iter_mut()
            .find(|c| c.source == source && c.event_id == event_id)
        {
            if origin.as_deref() == Some(broadcast_monitor::db::SRC_PLOT) {
                c.sns1.clear();
            }
            c.origin = origin;
        }
    }

    /// Чётность цикла (от агента — для архивного и сохранённого замера).
    pub fn set_parity(&mut self, source: &str, event_id: i64, parity: Option<String>) {
        if let Some(c) = self
            .cycles
            .iter_mut()
            .find(|c| c.source == source && c.event_id == event_id)
        {
            if parity.is_some() {
                c.parity = parity;
            }
        }
    }

    pub fn cycle_parity(&self, source: &str, event_id: i64) -> Option<String> {
        self.cycles
            .iter()
            .find(|c| c.source == source && c.event_id == event_id)
            .and_then(|c| c.parity.clone())
    }

    pub fn cycle_origin(&self, source: &str, event_id: i64) -> Option<String> {
        self.cycles
            .iter()
            .find(|c| c.source == source && c.event_id == event_id)
            .and_then(|c| c.origin.clone())
    }

    pub fn cycle_started_at(&self, source: &str, event_id: i64) -> Option<String> {
        self.cycles
            .iter()
            .find(|c| c.source == source && c.event_id == event_id)
            .map(|c| c.started_at.clone())
    }

    /// Собрать выровненные строки замера для сохранения в БД.
    /// Базой служит серия sns2 (есть в каждом отсчёте), температуры подбираются
    /// по совпадению cycle_time.
    pub fn cycle_points(&self, source: &str, event_id: i64) -> Option<Vec<ChunkPoint>> {
        let c = self
            .cycles
            .iter()
            .find(|c| c.source == source && c.event_id == event_id)?;
        let tmap: HashMap<i64, f64> = c.sns2_temp.iter().map(|p| (p[0] as i64, p[1])).collect();
        let cmap: HashMap<i64, f64> = c.column_temp.iter().map(|p| (p[0] as i64, p[1])).collect();
        let pmap: HashMap<i64, f64> = c.pressure.iter().map(|p| (p[0] as i64, p[1])).collect();
        let s1map: HashMap<i64, f64> = c.sns1.iter().map(|p| (p[0] as i64, p[1])).collect();
        Some(
            c.sns2
                .iter()
                .map(|p| {
                    let ct = p[0] as i64;
                    ChunkPoint {
                        cycle_time: ct,
                        sns1: s1map.get(&ct).copied().unwrap_or(0.0) as i64,
                        sns2: p[1] as i64,
                        sns2_temp: tmap.get(&ct).copied(),
                        column_temp: cmap.get(&ct).copied(),
                        pressure: pmap.get(&ct).copied(),
                    }
                })
                .collect(),
        )
    }
}

/// Добавить точку в кольцевой буфер, вытеснив самую старую при переполнении.
fn push_capped(buf: &mut VecDeque<Point>, p: Point, cap: usize) {
    if buf.len() == cap {
        buf.pop_front();
    }
    buf.push_back(p);
}
