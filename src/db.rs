//! Доступ к sqlite-БД mgaplot2.db (только чтение) и запись своей БД calibration.

use std::collections::{HashMap, HashSet};
use std::io::{Read, Write};

use flate2::read::DeflateDecoder;
use flate2::write::DeflateEncoder;
use flate2::Compression;

use rusqlite::types::ValueRef;
use rusqlite::{params, Connection, OpenFlags, OptionalExtension};

use crate::analysis::{Analysis, AnalysisPeak, AnalysisStatus, Pt};
use crate::proto::{ChunkPoint, EventMeta};
use crate::sample::Sample;

/// Открыть mgaplot2.db только на чтение. mgaSerial пишет в неё постоянно (WAL):
/// ждём занятую БД до нескольких секунд и не держим долгих чтений.
pub fn open_ro(path: &str) -> rusqlite::Result<Connection> {
    let conn = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    conn.busy_timeout(std::time::Duration::from_secs(5))?;
    Ok(conn)
}

/// Чётность цикла (как в телеметрии mgaSerial): `eventslist.variant` 0 — "odd"
/// (нечётный цикл прибора), 1 — "even" (чётный); NULL — неизвестна.
pub const PARITY_ODD: &str = "odd";
pub const PARITY_EVEN: &str = "even";

fn variant_parity(variant: Option<i64>) -> Option<String> {
    match variant {
        Some(0) => Some(PARITY_ODD.to_string()),
        Some(1) => Some(PARITY_EVEN.to_string()),
        _ => None,
    }
}

/// Время из mgaplot2.db (UTC, «ГГГГ-ММ-ДД ЧЧ:ММ:СС[.ддд]») → местное «ГГГГ-ММ-ДД ЧЧ:ММ»,
/// как у живых замеров. Не разобралось — как есть.
pub fn utc_to_local(ts: &str) -> String {
    let base = ts.trim().get(..19).unwrap_or(ts.trim()).replace('T', " ");
    match chrono::NaiveDateTime::parse_from_str(&base, "%Y-%m-%d %H:%M:%S") {
        Ok(naive) => naive
            .and_utc()
            .with_timezone(&chrono::Local)
            .format(crate::timefmt::START_FMT)
            .to_string(),
        Err(_) => ts.to_string(),
    }
}

/// Последние `limit` событий из `eventslist` (новые первыми): event_id = id,
/// time = ts (UTC → местное), чётность — из `variant` (если колонка есть).
pub fn load_event_list(conn: &Connection, limit: usize) -> rusqlite::Result<Vec<EventMeta>> {
    let sql = if has_column(conn, "eventslist", "variant")? {
        "SELECT id, ts, variant FROM eventslist ORDER BY id DESC LIMIT ?1"
    } else {
        "SELECT id, ts, NULL FROM eventslist ORDER BY id DESC LIMIT ?1"
    };
    let mut stmt = conn.prepare(sql)?;
    let rows = stmt.query_map([limit as i64], |row| {
        Ok(EventMeta {
            event_id: row.get(0)?,
            time: utc_to_local(&row.get::<_, Option<String>>(1)?.unwrap_or_default()),
            origin: "db".to_string(),
            parity: variant_parity(row.get(2)?),
        })
    })?;
    rows.collect()
}

// ─────────────────── Анализ хроматограммы (mgaSerial с --debug) ───────────────────

/// Массив точек `[[t, v], …]` из JSON-текста ячейки — одним вызовом разбора.
/// NULL, пусто или не разобралось — пустой.
fn json_points(v: ValueRef<'_>) -> Vec<Pt> {
    match v {
        ValueRef::Text(t) | ValueRef::Blob(t) => serde_json::from_slice(t).unwrap_or_default(),
        _ => Vec::new(),
    }
}

/// Сырой сигнал цикла из `plot` (t ≥ `from`, если задано), по порядку записи.
fn plot_signal(conn: &Connection, event_id: i64, from: Option<f64>) -> rusqlite::Result<Vec<Pt>> {
    if !table_exists(conn, "plot")? {
        return Ok(Vec::new());
    }
    let mut stmt = conn.prepare(
        "SELECT time_offset, value FROM plot WHERE event_id = ?1 AND time_offset >= ?2 ORDER BY id",
    )?;
    let rows = stmt.query_map(params![event_id, from.unwrap_or(f64::MIN)], |r| {
        Ok([
            number(r.get_ref(0)?).unwrap_or(0.0),
            number(r.get_ref(1)?).unwrap_or(0.0),
        ])
    })?;
    rows.collect()
}

/// Анализ цикла `event_id` из mgaplot2.db: строка analysis_runs, её analysis_peaks и
/// сырой сигнал из plot — как есть, ничего не вычисляется. Таблиц нет (mgaSerial не
/// обновлён), они пустые (запущен без `--debug`) или по циклу строки нет — об этом
/// говорит статус, а рисуется только сырой сигнал. `corrected IS NULL` (строка в
/// старом формате, в т.ч. колонки ещё нет) — статус Outdated, цикл не рисуется.
/// При temp_unstable пиков нет — их и не читаем.
pub fn load_analysis(conn: &Connection, event_id: i64) -> rusqlite::Result<Analysis> {
    let mut a = Analysis {
        event_id,
        ..Default::default()
    };
    if !table_exists(conn, "analysis_runs")? || !table_exists(conn, "analysis_peaks")? {
        a.status = AnalysisStatus::NoTables;
        a.raw = plot_signal(conn, event_id, None)?;
        return Ok(a);
    }
    // Колонки corrected нет — mgaSerial старый: как corrected IS NULL.
    let corrected = if has_column(conn, "analysis_runs", "corrected")? {
        "corrected"
    } else {
        "NULL"
    };
    // Строк на цикл может быть несколько (офлайн-переанализ) — берём последнюю.
    let sql = format!(
        "SELECT variant, temp_unstable, t_start_ms, baseline, h2_model, {corrected},
                live, truefind, vp, drift, baseline_start_ms, h2_foot
         FROM analysis_runs WHERE event_id = ?1 ORDER BY rowid DESC LIMIT 1"
    );
    let run = conn
        .query_row(&sql, [event_id], |r| {
            let has_corrected = !matches!(r.get_ref(5)?, ValueRef::Null);
            Ok((
                Analysis {
                    event_id,
                    variant: number(r.get_ref(0)?).map(|v| v as i64),
                    temp_unstable: number(r.get_ref(1)?).map_or(false, |v| v != 0.0),
                    t_start_ms: number(r.get_ref(2)?),
                    baseline: json_points(r.get_ref(3)?),
                    h2_model: json_points(r.get_ref(4)?),
                    corrected: json_points(r.get_ref(5)?),
                    live: number(r.get_ref(6)?).map(|v| v != 0.0),
                    truefind: number(r.get_ref(7)?).map(|v| v as i64),
                    vp: number(r.get_ref(8)?).map(|v| v as i64),
                    drift: number(r.get_ref(9)?),
                    baseline_start_ms: number(r.get_ref(10)?),
                    h2_foot: number(r.get_ref(11)?),
                    ..Default::default()
                },
                has_corrected,
            ))
        })
        .optional()?;
    let Some((mut run, has_corrected)) = run else {
        let any: bool =
            conn.query_row("SELECT EXISTS(SELECT 1 FROM analysis_runs)", [], |r| r.get(0))?;
        a.status = if any {
            AnalysisStatus::NoRun
        } else {
            AnalysisStatus::Empty
        };
        a.raw = plot_signal(conn, event_id, None)?;
        return Ok(a);
    };
    if !has_corrected {
        // Старый формат: цикл не рисуем — ни сигнала, ни пиков не читаем.
        return Ok(Analysis {
            event_id,
            status: AnalysisStatus::Outdated,
            variant: run.variant,
            ..Default::default()
        });
    }
    run.raw = plot_signal(conn, event_id, run.t_start_ms)?;
    if !run.temp_unstable {
        run.peaks = load_peaks(conn, event_id)?;
    }
    Ok(run)
}

/// Пики цикла по газам. Если строк одного газа несколько (переанализ) — последняя.
/// Колонок подписи (label, label_ms, label_y) у старого mgaSerial нет — подписей нет.
fn load_peaks(conn: &Connection, event_id: i64) -> rusqlite::Result<Vec<AnalysisPeak>> {
    let label = if has_column(conn, "analysis_peaks", "label")? {
        "label, label_ms, label_y"
    } else {
        "NULL, NULL, NULL"
    };
    let mut stmt = conn.prepare(&format!(
        "SELECT gas, hold_time_ms, apex_ms, apex_height, region, {label},
                method, hold_delta_ms, left_ms, right_ms, area, ppm, sigma_ms
         FROM analysis_peaks WHERE event_id = ?1 ORDER BY rowid"
    ))?;
    let rows = stmt.query_map([event_id], |r| {
        Ok(AnalysisPeak {
            gas: r.get::<_, Option<String>>(0)?.unwrap_or_default(),
            hold_time_ms: number(r.get_ref(1)?),
            apex_ms: number(r.get_ref(2)?),
            apex_height: number(r.get_ref(3)?),
            region: json_points(r.get_ref(4)?),
            label: r.get::<_, Option<String>>(5)?,
            label_ms: number(r.get_ref(6)?),
            label_y: number(r.get_ref(7)?),
            method: r.get::<_, Option<String>>(8)?.unwrap_or_default(),
            hold_delta_ms: number(r.get_ref(9)?),
            left_ms: number(r.get_ref(10)?),
            right_ms: number(r.get_ref(11)?),
            area: number(r.get_ref(12)?),
            ppm: number(r.get_ref(13)?),
            sigma_ms: number(r.get_ref(14)?),
        })
    })?;
    let mut peaks: Vec<AnalysisPeak> = Vec::new();
    for row in rows {
        let p = row?;
        match peaks.iter_mut().find(|x| x.gas == p.gas) {
            Some(old) => *old = p,
            None => peaks.push(p),
        }
    }
    Ok(peaks)
}

/// Чётность завершённого цикла из `eventslist.variant`. None — неизвестна: цикл
/// идёт, ещё не успела записаться (перечитать позже) или колонки нет.
pub fn event_parity(conn: &Connection, event_id: i64) -> rusqlite::Result<Option<String>> {
    if !has_column(conn, "eventslist", "variant")? {
        return Ok(None);
    }
    let mut stmt = conn.prepare("SELECT variant FROM eventslist WHERE id = ?1")?;
    let mut rows = stmt.query([event_id])?;
    match rows.next()? {
        Some(r) => Ok(variant_parity(r.get(0)?)),
        None => Ok(None),
    }
}

/// Число из ячейки любого типа: SQLite не следит за типом колонки, и `value`
/// может оказаться и REAL, и INTEGER, и TEXT. NULL и не-число — None.
fn number(v: ValueRef<'_>) -> Option<f64> {
    match v {
        ValueRef::Integer(i) => Some(i as f64),
        ValueRef::Real(f) => Some(f),
        ValueRef::Text(t) => std::str::from_utf8(t).ok()?.trim().parse().ok(),
        ValueRef::Null | ValueRef::Blob(_) => None,
    }
}

/// Точки одного замера из mgaplot2.db.
///
/// mgaSerial хранил отсчёты по-разному (сверено с копией БД прибора от 2026-08-18):
///   • `plot` (с середины июля 2026, события 181+): строка на отсчёт —
///     time_offset (мс от начала цикла), value (sns2), sensor_temp (sns2_temp),
///     pressure, column_temp; sns1 и sns1_temp там нет;
///   • `sensors` (раньше): EAV — строка на (param, value), отсчёт начинается со
///     строки param='cycle_time'. mgaSerial держит там последние ~5 млн строк,
///     более старые события оттуда удалены.
/// Берём из `sensors` (там полные данные), а если там пусто — из `plot`
/// (сокращённые). Возвращает точки и таблицу, из которой они взяты (`SRC_*`).
/// Индексов по event_id в этих таблицах нет: запрос просматривает таблицу
/// целиком (sensors на 5 млн строк — заметно дольше, чем plot).
pub fn load_event_points(
    conn: &Connection,
    event_id: i64,
) -> rusqlite::Result<(Vec<Sample>, &'static str)> {
    if table_exists(conn, SRC_SENSORS)? {
        let from_sensors = load_sensor_points(conn, event_id)?;
        if !from_sensors.is_empty() {
            return Ok((from_sensors, SRC_SENSORS));
        }
    }
    if table_exists(conn, SRC_PLOT)? {
        return Ok((load_plot_points(conn, event_id)?, SRC_PLOT));
    }
    Ok((Vec::new(), SRC_SENSORS))
}

/// Архивный замер из таблицы `sensors` mgaplot2.db: полные данные.
pub const SRC_SENSORS: &str = "sensors";
/// Архивный замер из таблицы `plot` mgaplot2.db: сокращённые данные — без sns1
/// и sns1_temp, отсчётов примерно вдвое меньше.
pub const SRC_PLOT: &str = "plot";

fn table_exists(conn: &Connection, name: &str) -> rusqlite::Result<bool> {
    conn.query_row(
        "SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name = ?1",
        [name],
        |r| r.get::<_, i64>(0),
    )
    .map(|n| n > 0)
}

/// Отсчёты из `plot`: одна строка — один отсчёт.
fn load_plot_points(conn: &Connection, event_id: i64) -> rusqlite::Result<Vec<Sample>> {
    let mut stmt = conn.prepare(
        "SELECT time_offset, value, sensor_temp, pressure, column_temp FROM plot
         WHERE event_id = ?1 ORDER BY id",
    )?;
    let rows = stmt.query_map([event_id], |r| {
        Ok(Sample {
            event_id,
            cycle_time: number(r.get_ref(0)?).unwrap_or(0.0) as i64,
            sns1: 0,
            sns2: number(r.get_ref(1)?).unwrap_or(0.0) as i64,
            sns1_temp: None,
            sns2_temp: number(r.get_ref(2)?),
            column_temp: number(r.get_ref(4)?),
            pressure: number(r.get_ref(3)?),
            cycle_parity: None,
        })
    })?;
    rows.collect()
}

/// Отсчёты из `sensors` (EAV): строки группируются по появлению `param='cycle_time'`
/// (начало нового отсчёта), остальные параметры приклеиваются к текущему отсчёту.
fn load_sensor_points(conn: &Connection, event_id: i64) -> rusqlite::Result<Vec<Sample>> {
    let mut stmt = conn.prepare("SELECT param, value FROM sensors WHERE event_id = ?1 ORDER BY id")?;
    let rows = stmt.query_map([event_id], |row| {
        Ok((row.get::<_, String>(0)?, number(row.get_ref(1)?)))
    })?;

    let mut out: Vec<Sample> = Vec::new();
    let mut cur: Option<Sample> = None;
    for r in rows {
        let (param, value) = r?;
        match param.as_str() {
            "cycle_time" => {
                if let Some(s) = cur.take() {
                    out.push(s);
                }
                cur = Some(Sample {
                    event_id,
                    cycle_time: value.unwrap_or(0.0) as i64,
                    sns1: 0,
                    sns2: 0,
                    sns1_temp: None,
                    sns2_temp: None,
                    column_temp: None,
                    pressure: None,
                    cycle_parity: None,
                });
            }
            "sns1" => {
                if let Some(s) = cur.as_mut() {
                    s.sns1 = value.unwrap_or(0.0) as i64;
                }
            }
            "sns2" => {
                if let Some(s) = cur.as_mut() {
                    s.sns2 = value.unwrap_or(0.0) as i64;
                }
            }
            "sns1_temp" => {
                if let Some(s) = cur.as_mut() {
                    s.sns1_temp = value;
                }
            }
            "sns2_temp" => {
                if let Some(s) = cur.as_mut() {
                    s.sns2_temp = value;
                }
            }
            "column_temp" => {
                if let Some(s) = cur.as_mut() {
                    s.column_temp = value;
                }
            }
            "pressure" => {
                if let Some(s) = cur.as_mut() {
                    s.pressure = value;
                }
            }
            _ => {}
        }
    }
    if let Some(s) = cur.take() {
        out.push(s);
    }
    Ok(out)
}

/// Что лежит в mgaplot2.db по событию — для пояснения оператору, почему замер
/// не восстановился: строк в `plot` и в `sensors` (с разбивкой по `param`).
pub fn diagnose_event(conn: &Connection, event_id: i64) -> rusqlite::Result<String> {
    let mut parts = Vec::new();
    for table in ["plot", "sensors"] {
        if !table_exists(conn, table)? {
            parts.push(format!("{table}: нет таблицы"));
            continue;
        }
        let n: i64 = conn.query_row(
            &format!("SELECT COUNT(*) FROM {table} WHERE event_id = ?1"),
            [event_id],
            |r| r.get(0),
        )?;
        parts.push(format!("{table}: {n} строк"));
        if table == "sensors" && n > 0 {
            let mut stmt = conn.prepare(
                "SELECT param, COUNT(*) FROM sensors WHERE event_id = ?1 GROUP BY param ORDER BY 2 DESC",
            )?;
            let params = stmt
                .query_map([event_id], |r| Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)?)))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            parts.push(format!("параметры sensors {params:?}"));
        }
    }
    Ok(parts.join(", "))
}

// ─────────────────────────── БД calibration ───────────────────────────
//
// Две части:
//   • devices — известные приборы: ключ прибора (mgakey) → последний IP и имя хоста;
//   • measurements + points — замеры, привязанные к прибору: (device_key, event_id).
// У прибора без ключа (прямое подключение к mgaSerial, замеры старых версий)
// device_key — его IP.

/// Открыть (создав при необходимости) БД calibration со своей схемой.
pub fn open_calibration(path: &str) -> rusqlite::Result<Connection> {
    let conn = Connection::open(path)?;
    init_calibration(&conn)?;
    Ok(conn)
}

/// Схема calibration и миграция старых БД.
fn init_calibration(conn: &Connection) -> rusqlite::Result<()> {
    conn.execute_batch(
        "CREATE TABLE IF NOT EXISTS devices(
            device_key TEXT PRIMARY KEY,
            last_ip    TEXT,
            host       TEXT,
            last_seen  TEXT
        );
        CREATE TABLE IF NOT EXISTS measurements(
            device_key TEXT    NOT NULL,
            event_id   INTEGER NOT NULL,
            started_at TEXT,
            saved_at   TEXT,
            PRIMARY KEY(device_key, event_id)
        );
        CREATE TABLE IF NOT EXISTS points(
            device_key  TEXT    NOT NULL,
            event_id    INTEGER NOT NULL,
            cycle_time  INTEGER NOT NULL,
            sns1        INTEGER,
            sns2        INTEGER,
            sns2_temp   REAL,
            column_temp REAL,
            pressure    REAL
        );",
    )?;
    // Старые БД: колонка server (IP) → device_key. Переименование — правка схемы,
    // данные не копируются (мгновенно и на большой БД); старые замеры остаются
    // под своим IP — ключа у них не было.
    for table in ["measurements", "points"] {
        if has_column(conn, table, "server")? {
            conn.execute_batch(&format!(
                "ALTER TABLE {table} RENAME COLUMN server TO device_key"
            ))?;
        }
    }
    // Колонки, добавленные позже. Ошибку «duplicate column» игнорируем — значит есть.
    let _ = conn.execute("ALTER TABLE points ADD COLUMN pressure REAL", []);
    let _ = conn.execute("ALTER TABLE points ADD COLUMN sns1 INTEGER", []);
    // Откуда замер: таблица mgaplot2.db (sensors / plot) для архивных, NULL — живой.
    let _ = conn.execute("ALTER TABLE measurements ADD COLUMN source TEXT", []);
    // Чётность цикла (db::PARITY_*), NULL — неизвестна.
    let _ = conn.execute("ALTER TABLE measurements ADD COLUMN parity TEXT", []);
    conn.execute_batch(
        "CREATE INDEX IF NOT EXISTS idx_points ON points(device_key, event_id);
         -- Свойства замера (MARKS), отмеченные оператором. Отдельная таблица:
         -- перезапись замера (повторная загрузка) отметки не трогает.
         CREATE TABLE IF NOT EXISTS marks(
             device_key TEXT    NOT NULL,
             event_id   INTEGER NOT NULL,
             mark       TEXT    NOT NULL,
             PRIMARY KEY(device_key, event_id, mark)
         );
         -- Настройки монитора (толщина линий и т.п.): ключ → значение.
         CREATE TABLE IF NOT EXISTS settings(
             key   TEXT PRIMARY KEY,
             value TEXT
         );
         -- Серверы, введённые оператором вручную (IP и режим подключения).
         CREATE TABLE IF NOT EXISTS manual_servers(
             ip       TEXT PRIMARY KEY,
             mode     TEXT NOT NULL,
             added_at TEXT,
             host     TEXT
         );
         -- Точки калибровки прибора «площадь → ppm» (из анализа), сколько угодно на газ.
         CREATE TABLE IF NOT EXISTS calib_points(
             id         INTEGER PRIMARY KEY AUTOINCREMENT,
             device_key TEXT    NOT NULL,
             gas        TEXT    NOT NULL,
             area       REAL    NOT NULL,
             ppm        REAL    NOT NULL,
             event_id   INTEGER,
             created_at TEXT
         );
         -- Времена выхода газов прибора и полуширина окна, с (по одной паре на газ).
         CREATE TABLE IF NOT EXISTS hold_times(
             device_key TEXT NOT NULL,
             gas        TEXT NOT NULL,
             hold_s     REAL NOT NULL,
             delta_s    REAL NOT NULL,
             updated_at TEXT,
             PRIMARY KEY(device_key, gas)
         );
         -- Анализы mgaSerial, полученные от агента: `Analysis` в JSON, сжатый deflate.
         CREATE TABLE IF NOT EXISTS analyses(
             device_key TEXT    NOT NULL,
             event_id   INTEGER NOT NULL,
             saved_at   TEXT,
             data       BLOB    NOT NULL,
             PRIMARY KEY(device_key, event_id)
         );",
    )
}

/// Свойства замера, которые оператор отмечает в мониторе: ключ в БД и подпись.
/// Список можно менять: в БД хранятся ключи, отметки со свойствами, которых
/// больше нет в списке, не показываются, но и не теряются.
pub const MARKS: &[(&str, &str)] = &[
    ("favorite", "избранный"),
    ("valid", "достоверный"),
    ("reject", "брак"),
];

/// Группы взаимоисключающих свойств (ключи `MARKS`): отметка одного из группы
/// снимает остальные; снять все можно.
pub const EXCLUSIVE_MARKS: &[&[&str]] = &[&["valid", "reject"]];

/// Отмеченные свойства замера (ключи `MARKS`).
pub fn load_marks(conn: &Connection, device_key: &str, event_id: i64) -> rusqlite::Result<Vec<String>> {
    let mut stmt =
        conn.prepare("SELECT mark FROM marks WHERE device_key = ?1 AND event_id = ?2 ORDER BY mark")?;
    let rows = stmt.query_map(params![device_key, event_id], |r| r.get(0))?;
    rows.collect()
}

/// Отметить свойство замера (`on`) или снять отметку.
pub fn set_mark(
    conn: &Connection,
    device_key: &str,
    event_id: i64,
    mark: &str,
    on: bool,
) -> rusqlite::Result<()> {
    const DELETE: &str = "DELETE FROM marks WHERE device_key = ?1 AND event_id = ?2 AND mark = ?3";
    let tx = conn.unchecked_transaction()?;
    if on {
        // Взаимоисключающие свойства: отметка одного снимает остальные из группы.
        for group in EXCLUSIVE_MARKS.iter().filter(|g| g.contains(&mark)) {
            for other in group.iter().filter(|m| **m != mark) {
                tx.execute(DELETE, params![device_key, event_id, other])?;
            }
        }
        tx.execute(
            "INSERT OR IGNORE INTO marks(device_key, event_id, mark) VALUES(?1, ?2, ?3)",
            params![device_key, event_id, mark],
        )?;
    } else {
        tx.execute(DELETE, params![device_key, event_id, mark])?;
    }
    tx.commit()
}

/// Что лежит в локальной БД по одному прибору: сохранённые замеры и их отметки.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct DeviceLocal {
    /// event_id сохранённых замеров.
    pub saved: HashSet<i64>,
    /// event_id замеров с сохранённым анализом mgaSerial.
    pub analyzed: HashSet<i64>,
    /// event_id → отметки (ключи `MARKS`).
    pub marks: HashMap<i64, Vec<String>>,
}

impl DeviceLocal {
    pub fn has_mark(&self, event_id: i64, mark: &str) -> bool {
        self.marks
            .get(&event_id)
            .map_or(false, |m| m.iter().any(|x| x == mark))
    }
}

/// БД calibration монитора и её содержимое в памяти (что сохранено, какие
/// отметки) — чтобы без запроса к БД на каждом кадре рисовать значки в списках и
/// открывать замер из локальной БД вместо запроса к прибору.
pub struct CalDb {
    pub conn: Connection,
    /// Ключ прибора → сохранённые замеры и отметки.
    devices: HashMap<String, DeviceLocal>,
    /// Растёт при каждом изменении — окну, чтобы брать снимок только когда надо.
    version: u64,
}

impl CalDb {
    pub fn open(path: &str) -> rusqlite::Result<Self> {
        let conn = open_calibration(path)?;
        let mut devices: HashMap<String, DeviceLocal> = HashMap::new();
        {
            let mut stmt = conn.prepare("SELECT device_key, event_id FROM measurements")?;
            let rows = stmt.query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)?)))?;
            for row in rows {
                let (key, id) = row?;
                devices.entry(key).or_default().saved.insert(id);
            }
            let mut stmt =
                conn.prepare("SELECT device_key, event_id, mark FROM marks ORDER BY mark")?;
            let rows = stmt.query_map([], |r| {
                Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)?, r.get::<_, String>(2)?))
            })?;
            for row in rows {
                let (key, id, mark) = row?;
                devices.entry(key).or_default().marks.entry(id).or_default().push(mark);
            }
            let mut stmt = conn.prepare("SELECT device_key, event_id FROM analyses")?;
            let rows = stmt.query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)?)))?;
            for row in rows {
                let (key, id) = row?;
                devices.entry(key).or_default().analyzed.insert(id);
            }
        }
        Ok(Self {
            conn,
            devices,
            version: 0,
        })
    }

    /// Есть ли замер в локальной БД.
    pub fn has(&self, device_key: &str, event_id: i64) -> bool {
        self.devices
            .get(device_key)
            .map_or(false, |d| d.saved.contains(&event_id))
    }

    /// Отметки замера (ключи `MARKS`).
    pub fn marks_of(&self, device_key: &str, event_id: i64) -> Vec<String> {
        self.devices
            .get(device_key)
            .and_then(|d| d.marks.get(&event_id).cloned())
            .unwrap_or_default()
    }

    /// Номер версии содержимого: меняется при каждой записи.
    pub fn version(&self) -> u64 {
        self.version
    }

    /// Копия содержимого — для значков в списках окна.
    pub fn snapshot(&self) -> HashMap<String, DeviceLocal> {
        self.devices.clone()
    }

    /// `save_measurement` + учёт в памяти.
    pub fn save_measurement(
        &mut self,
        device_key: &str,
        event_id: i64,
        info: &SavedInfo,
        points: &[ChunkPoint],
    ) -> rusqlite::Result<()> {
        save_measurement(&mut self.conn, device_key, event_id, info, points)?;
        self.devices
            .entry(device_key.to_string())
            .or_default()
            .saved
            .insert(event_id);
        self.version += 1;
        Ok(())
    }

    /// `save_analysis` + учёт в памяти.
    pub fn save_analysis(&mut self, device_key: &str, analysis: &Analysis) -> rusqlite::Result<()> {
        save_analysis(&self.conn, device_key, analysis)?;
        self.devices
            .entry(device_key.to_string())
            .or_default()
            .analyzed
            .insert(analysis.event_id);
        self.version += 1;
        Ok(())
    }

    /// `set_mark` + учёт в памяти (отметки перечитываются из БД: могли сняться
    /// взаимоисключающие).
    pub fn set_mark(&mut self, device_key: &str, event_id: i64, mark: &str, on: bool) -> rusqlite::Result<()> {
        set_mark(&self.conn, device_key, event_id, mark, on)?;
        let marks = load_marks(&self.conn, device_key, event_id)?;
        let dev = self.devices.entry(device_key.to_string()).or_default();
        if marks.is_empty() {
            dev.marks.remove(&event_id);
        } else {
            dev.marks.insert(event_id, marks);
        }
        self.version += 1;
        Ok(())
    }
}

fn has_column(conn: &Connection, table: &str, column: &str) -> rusqlite::Result<bool> {
    let mut stmt = conn.prepare(&format!("PRAGMA table_info({table})"))?;
    let names = stmt
        .query_map([], |r| r.get::<_, String>(1))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    Ok(names.iter().any(|n| n == column))
}

/// Прибор на связи: запомнить для его ключа последний IP и имя хоста
/// (пустое имя прежнее не затирает).
pub fn upsert_device(conn: &Connection, key: &str, ip: &str, host: &str) -> rusqlite::Result<()> {
    let now = chrono::Local::now().format("%Y-%m-%d %H:%M:%S").to_string();
    conn.execute(
        "INSERT INTO devices(device_key, last_ip, host, last_seen) VALUES(?1, ?2, ?3, ?4)
         ON CONFLICT(device_key) DO UPDATE SET
             last_ip   = excluded.last_ip,
             host      = COALESCE(NULLIF(excluded.host, ''), devices.host),
             last_seen = excluded.last_seen",
        params![key, ip, host, now],
    )?;
    Ok(())
}

/// Известный прибор (строка `devices`).
#[derive(Clone, Debug, PartialEq)]
pub struct KnownDevice {
    pub key: String,
    pub last_ip: String,
    pub host: String,
    pub last_seen: String,
}

/// Все известные приборы, по ключу.
pub fn load_devices(conn: &Connection) -> rusqlite::Result<Vec<KnownDevice>> {
    let mut stmt = conn.prepare(
        "SELECT device_key, last_ip, host, last_seen FROM devices ORDER BY device_key",
    )?;
    let rows = stmt.query_map([], |r| {
        Ok(KnownDevice {
            key: r.get(0)?,
            last_ip: r.get::<_, Option<String>>(1)?.unwrap_or_default(),
            host: r.get::<_, Option<String>>(2)?.unwrap_or_default(),
            last_seen: r.get::<_, Option<String>>(3)?.unwrap_or_default(),
        })
    })?;
    rows.collect()
}

/// Сведения о сохранённом замере (кроме точек).
#[derive(Clone, Debug, Default, PartialEq)]
pub struct SavedInfo {
    /// Время начала: местное «ГГГГ-ММ-ДД ЧЧ:ММ» (у старых записей — как сохранено).
    pub started_at: String,
    /// Откуда архивный замер: `SRC_SENSORS` / `SRC_PLOT`; None — живой.
    pub source: Option<String>,
    /// Чётность цикла: `PARITY_ODD` / `PARITY_EVEN`; None — неизвестна.
    pub parity: Option<String>,
}

/// Сохранить завершённый замер прибора `device_key` (перезаписывает
/// существующий с тем же ключом и event_id).
pub fn save_measurement(
    conn: &mut Connection,
    device_key: &str,
    event_id: i64,
    info: &SavedInfo,
    points: &[ChunkPoint],
) -> rusqlite::Result<()> {
    let saved_at = chrono::Local::now().format("%Y-%m-%d %H:%M:%S").to_string();
    let tx = conn.transaction()?;
    tx.execute(
        "DELETE FROM points WHERE device_key=?1 AND event_id=?2",
        params![device_key, event_id],
    )?;
    tx.execute(
        "INSERT OR REPLACE INTO measurements(device_key,event_id,started_at,saved_at,source,parity)
         VALUES(?1,?2,?3,?4,?5,?6)",
        params![device_key, event_id, info.started_at, saved_at, info.source, info.parity],
    )?;
    {
        let mut stmt = tx.prepare(
            "INSERT INTO points(device_key,event_id,cycle_time,sns1,sns2,sns2_temp,column_temp,pressure)
             VALUES(?1,?2,?3,?4,?5,?6,?7,?8)",
        )?;
        for p in points {
            stmt.execute(params![
                device_key,
                event_id,
                p.cycle_time,
                p.sns1,
                p.sns2,
                p.sns2_temp,
                p.column_temp,
                p.pressure
            ])?;
        }
    }
    tx.commit()
}

/// Сохранённый замер (строка `measurements` + сведения о приборе) — для списка
/// в мониторе.
#[derive(Clone, Debug, PartialEq)]
pub struct SavedMeta {
    /// Ключ прибора (или IP — у замеров без ключа).
    pub device_key: String,
    pub event_id: i64,
    /// Время начала, как сохранено: «ГГГГ-ММ-ДД ЧЧ:ММ»; у старых живых замеров —
    /// только «ЧЧ:ММ:СС», у архивных — `ts` из mgaplot2.db (с долями секунд).
    pub started_at: String,
    /// Когда записан, «ГГГГ-ММ-ДД ЧЧ:ММ:СС».
    pub saved_at: String,
    /// Из `devices`: последний IP и имя хоста (None — прибор без ключа).
    pub last_ip: Option<String>,
    pub host: Option<String>,
    /// Откуда архивный замер: `SRC_SENSORS` / `SRC_PLOT`; None — живой.
    pub source: Option<String>,
    /// Чётность цикла: `PARITY_ODD` / `PARITY_EVEN`; None — неизвестна.
    pub parity: Option<String>,
}

/// Последние `limit` сохранённых замеров, новые первыми — по event_id, как в списке
/// прибора (а не по времени сохранения). Только список — точки читаются отдельно
/// (`load_saved_points`), когда замер открывают.
pub fn load_saved_list(conn: &Connection, limit: usize) -> rusqlite::Result<Vec<SavedMeta>> {
    let mut stmt = conn.prepare(
        "SELECT m.device_key, m.event_id, m.started_at, m.saved_at, d.last_ip, d.host, m.source,
                m.parity
         FROM measurements m LEFT JOIN devices d ON d.device_key = m.device_key
         ORDER BY m.event_id DESC, m.device_key LIMIT ?1",
    )?;
    let rows = stmt.query_map([limit as i64], |r| {
        Ok(SavedMeta {
            device_key: r.get(0)?,
            event_id: r.get(1)?,
            started_at: r.get::<_, Option<String>>(2)?.unwrap_or_default(),
            saved_at: r.get::<_, Option<String>>(3)?.unwrap_or_default(),
            last_ip: r.get(4)?,
            host: r.get(5)?,
            source: r.get(6)?,
            parity: r.get(7)?,
        })
    })?;
    rows.collect()
}

/// Сохранённые замеры прибора с отметкой `mark` (ключ `MARKS`), по возрастанию
/// event_id — для наложения на одном холсте. last_ip/host не заполняются.
pub fn load_marked(conn: &Connection, device_key: &str, mark: &str) -> rusqlite::Result<Vec<SavedMeta>> {
    let mut stmt = conn.prepare(
        "SELECT m.device_key, m.event_id, m.started_at, m.saved_at, m.source, m.parity
         FROM measurements m
         JOIN marks k ON k.device_key = m.device_key AND k.event_id = m.event_id
         WHERE m.device_key = ?1 AND k.mark = ?2
         ORDER BY m.event_id",
    )?;
    let rows = stmt.query_map(params![device_key, mark], |r| {
        Ok(SavedMeta {
            device_key: r.get(0)?,
            event_id: r.get(1)?,
            started_at: r.get::<_, Option<String>>(2)?.unwrap_or_default(),
            saved_at: r.get::<_, Option<String>>(3)?.unwrap_or_default(),
            last_ip: None,
            host: None,
            source: r.get(4)?,
            parity: r.get(5)?,
        })
    })?;
    rows.collect()
}

/// Сведения о сохранённом замере; None — замера нет.
pub fn saved_info(
    conn: &Connection,
    device_key: &str,
    event_id: i64,
) -> rusqlite::Result<Option<SavedInfo>> {
    let mut stmt = conn.prepare(
        "SELECT started_at, source, parity FROM measurements WHERE device_key = ?1 AND event_id = ?2",
    )?;
    let mut rows = stmt.query(params![device_key, event_id])?;
    match rows.next()? {
        Some(r) => Ok(Some(SavedInfo {
            started_at: r.get::<_, Option<String>>(0)?.unwrap_or_default(),
            source: r.get(1)?,
            parity: r.get(2)?,
        })),
        None => Ok(None),
    }
}

/// Настройка монитора из calibration.db; None — не задана.
pub fn get_setting(conn: &Connection, key: &str) -> rusqlite::Result<Option<String>> {
    let mut stmt = conn.prepare("SELECT value FROM settings WHERE key = ?1")?;
    let mut rows = stmt.query([key])?;
    match rows.next()? {
        Some(r) => r.get(0),
        None => Ok(None),
    }
}

/// Сохранить настройку монитора.
pub fn set_setting(conn: &Connection, key: &str, value: &str) -> rusqlite::Result<()> {
    conn.execute(
        "INSERT INTO settings(key, value) VALUES(?1, ?2)
         ON CONFLICT(key) DO UPDATE SET value = excluded.value",
        params![key, value],
    )?;
    Ok(())
}

/// Режим подключения введённого вручную сервера (как хранится в БД).
pub const MODE_AGENT: &str = "agent";
pub const MODE_DIRECT: &str = "direct";

/// Введённый вручную сервер.
#[derive(Clone, Debug, PartialEq)]
pub struct ManualServer {
    pub ip: String,
    /// Режим подключения: `MODE_AGENT` / `MODE_DIRECT`.
    pub mode: String,
    /// Имя хоста: запомненное от агента, а если его нет — последнее известное для
    /// этого IP из `devices`; None — неизвестно.
    pub host: Option<String>,
}

/// Введённые вручную серверы в порядке добавления.
pub fn load_manual_servers(conn: &Connection) -> rusqlite::Result<Vec<ManualServer>> {
    let mut stmt = conn.prepare(
        "SELECT m.ip, m.mode,
                COALESCE(NULLIF(m.host, ''),
                         (SELECT d.host FROM devices d
                          WHERE d.last_ip = m.ip AND d.host IS NOT NULL AND d.host <> ''
                          ORDER BY d.last_seen DESC LIMIT 1))
         FROM manual_servers m ORDER BY m.rowid",
    )?;
    let rows = stmt.query_map([], |r| {
        Ok(ManualServer {
            ip: r.get(0)?,
            mode: r.get(1)?,
            host: r.get(2)?,
        })
    })?;
    rows.collect()
}

/// Запомнить имя хоста введённого вручную сервера (узнали от агента).
pub fn set_manual_host(conn: &Connection, ip: &str, host: &str) -> rusqlite::Result<()> {
    conn.execute("UPDATE manual_servers SET host = ?2 WHERE ip = ?1", params![ip, host])?;
    Ok(())
}

/// Запомнить введённый вручную сервер (повтор — обновляет режим).
pub fn save_manual_server(conn: &Connection, ip: &str, mode: &str) -> rusqlite::Result<()> {
    let now = chrono::Local::now().format("%Y-%m-%d %H:%M:%S").to_string();
    conn.execute(
        "INSERT INTO manual_servers(ip, mode, added_at) VALUES(?1, ?2, ?3)
         ON CONFLICT(ip) DO UPDATE SET mode = excluded.mode",
        params![ip, mode, now],
    )?;
    Ok(())
}

/// Убрать сервер из введённых вручную.
pub fn remove_manual_server(conn: &Connection, ip: &str) -> rusqlite::Result<()> {
    conn.execute("DELETE FROM manual_servers WHERE ip = ?1", [ip])?;
    Ok(())
}

/// Сохранить анализ mgaSerial замера (повтор — заменяет): `Analysis` в JSON,
/// сжатый deflate (сырой сигнал — десятки тысяч точек).
pub fn save_analysis(
    conn: &Connection,
    device_key: &str,
    analysis: &Analysis,
) -> rusqlite::Result<()> {
    let blob = (|| -> std::io::Result<Vec<u8>> {
        let json = serde_json::to_vec(analysis)?;
        let mut enc = DeflateEncoder::new(Vec::new(), Compression::default());
        enc.write_all(&json)?;
        enc.finish()
    })()
    .map_err(|e| rusqlite::Error::ToSqlConversionFailure(Box::new(e)))?;
    let now = chrono::Local::now().format("%Y-%m-%d %H:%M:%S").to_string();
    conn.execute(
        "INSERT INTO analyses(device_key, event_id, saved_at, data) VALUES(?1, ?2, ?3, ?4)
         ON CONFLICT(device_key, event_id) DO UPDATE
         SET saved_at = excluded.saved_at, data = excluded.data",
        params![device_key, analysis.event_id, now, blob],
    )?;
    Ok(())
}

/// Сохранённый анализ mgaSerial замера; None — не сохранялся.
pub fn load_saved_analysis(
    conn: &Connection,
    device_key: &str,
    event_id: i64,
) -> rusqlite::Result<Option<Analysis>> {
    let blob: Option<Vec<u8>> = conn
        .query_row(
            "SELECT data FROM analyses WHERE device_key = ?1 AND event_id = ?2",
            params![device_key, event_id],
            |r| r.get(0),
        )
        .optional()?;
    let Some(blob) = blob else {
        return Ok(None);
    };
    // Битая запись — ошибка преобразования колонки data.
    let bad = |e: Box<dyn std::error::Error + Send + Sync>| {
        rusqlite::Error::FromSqlConversionFailure(0, rusqlite::types::Type::Blob, e)
    };
    let mut json = Vec::new();
    DeflateDecoder::new(blob.as_slice())
        .read_to_end(&mut json)
        .map_err(|e| bad(Box::new(e)))?;
    serde_json::from_slice(&json).map(Some).map_err(|e| bad(Box::new(e)))
}

/// Точка калибровки из calibration.db.
#[derive(Clone, Debug, PartialEq)]
pub struct CalibRow {
    pub id: i64,
    pub gas: String,
    pub area: f64,
    pub ppm: f64,
    /// На каком цикле снята.
    pub event_id: Option<i64>,
    pub created_at: String,
}

fn now_text() -> String {
    chrono::Local::now().format("%Y-%m-%d %H:%M:%S").to_string()
}

/// Добавить точку калибровки прибора (газ, площадь пика → ppm); возвращает её id.
pub fn add_calib_point(
    conn: &Connection,
    device_key: &str,
    gas: &str,
    area: f64,
    ppm: f64,
    event_id: Option<i64>,
) -> rusqlite::Result<i64> {
    conn.execute(
        "INSERT INTO calib_points(device_key, gas, area, ppm, event_id, created_at)
         VALUES(?1, ?2, ?3, ?4, ?5, ?6)",
        params![device_key, gas, area, ppm, event_id, now_text()],
    )?;
    Ok(conn.last_insert_rowid())
}

/// Точки калибровки прибора — по газу, затем по площади.
pub fn load_calib_points(conn: &Connection, device_key: &str) -> rusqlite::Result<Vec<CalibRow>> {
    let mut stmt = conn.prepare(
        "SELECT id, gas, area, ppm, event_id, created_at FROM calib_points
         WHERE device_key = ?1 ORDER BY gas, area",
    )?;
    let rows = stmt.query_map([device_key], |r| {
        Ok(CalibRow {
            id: r.get(0)?,
            gas: r.get(1)?,
            area: r.get(2)?,
            ppm: r.get(3)?,
            event_id: r.get(4)?,
            created_at: r.get::<_, Option<String>>(5)?.unwrap_or_default(),
        })
    })?;
    rows.collect()
}

/// Изменить площадь и ppm точки калибровки.
pub fn update_calib_point(conn: &Connection, id: i64, area: f64, ppm: f64) -> rusqlite::Result<()> {
    conn.execute(
        "UPDATE calib_points SET area = ?2, ppm = ?3 WHERE id = ?1",
        params![id, area, ppm],
    )?;
    Ok(())
}

/// Удалить точку калибровки.
pub fn delete_calib_point(conn: &Connection, id: i64) -> rusqlite::Result<()> {
    conn.execute("DELETE FROM calib_points WHERE id = ?1", [id])?;
    Ok(())
}

/// Время выхода газа и окно из calibration.db, с.
#[derive(Clone, Debug, PartialEq)]
pub struct HoldRow {
    pub gas: String,
    pub hold_s: f64,
    pub delta_s: f64,
}

/// Задать время выхода газа прибора и полуширину окна (повтор — заменяет).
pub fn set_hold_time(
    conn: &Connection,
    device_key: &str,
    gas: &str,
    hold_s: f64,
    delta_s: f64,
) -> rusqlite::Result<()> {
    conn.execute(
        "INSERT INTO hold_times(device_key, gas, hold_s, delta_s, updated_at)
         VALUES(?1, ?2, ?3, ?4, ?5)
         ON CONFLICT(device_key, gas) DO UPDATE
         SET hold_s = excluded.hold_s, delta_s = excluded.delta_s,
             updated_at = excluded.updated_at",
        params![device_key, gas, hold_s, delta_s, now_text()],
    )?;
    Ok(())
}

/// Убрать время выхода газа прибора.
pub fn delete_hold_time(conn: &Connection, device_key: &str, gas: &str) -> rusqlite::Result<()> {
    conn.execute(
        "DELETE FROM hold_times WHERE device_key = ?1 AND gas = ?2",
        params![device_key, gas],
    )?;
    Ok(())
}

/// Времена выхода газов прибора (по времени выхода).
pub fn load_hold_times(conn: &Connection, device_key: &str) -> rusqlite::Result<Vec<HoldRow>> {
    let mut stmt = conn.prepare(
        "SELECT gas, hold_s, delta_s FROM hold_times WHERE device_key = ?1 ORDER BY hold_s",
    )?;
    let rows = stmt.query_map([device_key], |r| {
        Ok(HoldRow {
            gas: r.get(0)?,
            hold_s: r.get(1)?,
            delta_s: r.get(2)?,
        })
    })?;
    rows.collect()
}

/// Заменить калибровку прибора в мониторе калибровкой из прибора: времена выхода и
/// точки — только присланные (прежние удаляются). Одной транзакцией.
pub fn replace_calibration(
    conn: &Connection,
    device_key: &str,
    holds: &[crate::calib::GasHold],
    points: &[crate::calib::CalibPoint],
) -> rusqlite::Result<()> {
    let tx = conn.unchecked_transaction()?;
    tx.execute("DELETE FROM hold_times WHERE device_key = ?1", [device_key])?;
    tx.execute("DELETE FROM calib_points WHERE device_key = ?1", [device_key])?;
    for h in holds {
        set_hold_time(&tx, device_key, &h.gas, h.hold_s, h.delta_s)?;
    }
    for p in points {
        add_calib_point(&tx, device_key, &p.gas, p.area, p.ppm, None)?;
    }
    tx.commit()
}

/// Точки сохранённого замера в порядке записи.
pub fn load_saved_points(
    conn: &Connection,
    device_key: &str,
    event_id: i64,
) -> rusqlite::Result<Vec<ChunkPoint>> {
    let mut stmt = conn.prepare(
        "SELECT cycle_time, sns1, sns2, sns2_temp, column_temp, pressure FROM points
         WHERE device_key = ?1 AND event_id = ?2 ORDER BY rowid",
    )?;
    let rows = stmt.query_map(params![device_key, event_id], |r| {
        Ok(ChunkPoint {
            cycle_time: r.get(0)?,
            // В старых БД колонок sns1 не было — там NULL.
            sns1: r.get::<_, Option<i64>>(1)?.unwrap_or(0),
            sns2: r.get::<_, Option<i64>>(2)?.unwrap_or(0),
            sns2_temp: r.get(3)?,
            column_temp: r.get(4)?,
            pressure: r.get(5)?,
        })
    })?;
    rows.collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn info(started: &str, source: Option<&str>) -> SavedInfo {
        SavedInfo {
            started_at: started.to_string(),
            source: source.map(str::to_string),
            parity: None,
        }
    }

    fn point(ct: i64, sns2: i64, t: Option<f64>) -> ChunkPoint {
        ChunkPoint {
            cycle_time: ct,
            sns1: -ct,
            sns2,
            sns2_temp: t,
            column_temp: Some(16.0),
            pressure: None,
        }
    }

    /// Замеры по ключу прибора и по IP (без ключа): список — новые первыми, со
    /// сведениями о приборе; точки читаются как записаны.
    #[test]
    fn saved_list_and_points_roundtrip() {
        let mut conn = open_calibration(":memory:").unwrap();
        let a = vec![point(0, -2_047_986, None), point(70, 5, Some(375.03))];
        let b = vec![point(0, 1, Some(360.0)), point(70, 2, Some(360.5)), point(140, 3, None)];
        upsert_device(&conn, "7KQ2M9XH4TB0WRZE", "10.1.0.5", "mga-1").unwrap();
        save_measurement(&mut conn, "7KQ2M9XH4TB0WRZE", 213, &info("12:00:00", Some(SRC_PLOT)), &a).unwrap();
        let even = SavedInfo {
            parity: Some(PARITY_EVEN.to_string()),
            ..info("12:50:00", None)
        };
        save_measurement(&mut conn, "7KQ2M9XH4TB0WRZE", 214, &even, &b).unwrap();
        save_measurement(&mut conn, "192.168.55.102", 300, &info("13:00:00", None), &a).unwrap();

        let list = load_saved_list(&conn, 10).unwrap();
        let keys: Vec<(&str, i64)> = list.iter().map(|m| (m.device_key.as_str(), m.event_id)).collect();
        assert_eq!(
            keys,
            [("192.168.55.102", 300), ("7KQ2M9XH4TB0WRZE", 214), ("7KQ2M9XH4TB0WRZE", 213)]
        );
        assert_eq!(list[1].last_ip.as_deref(), Some("10.1.0.5"));
        assert_eq!(list[1].host.as_deref(), Some("mga-1"));
        assert_eq!(list[0].last_ip, None, "у замера без ключа прибора нет");
        assert_eq!(list[2].source.as_deref(), Some(SRC_PLOT), "откуда архивный замер — сохраняется");
        assert_eq!(list[1].source, None);
        assert_eq!(list[1].parity.as_deref(), Some(PARITY_EVEN), "чётность сохраняется");
        assert_eq!(list[2].parity, None);
        assert_eq!(saved_info(&conn, "7KQ2M9XH4TB0WRZE", 214).unwrap(), Some(even));
        assert_eq!(list[2].started_at, "12:00:00");
        assert_eq!(load_saved_list(&conn, 1).unwrap().len(), 1);
        // Порядок — по замерам (новые первыми), а не по времени сохранения: старый
        // замер, скачанный последним, остаётся на своём месте.
        conn.execute(
            "UPDATE measurements SET saved_at = '2099-01-01 00:00:00' WHERE event_id = 213",
            [],
        )
        .unwrap();
        let ids: Vec<i64> = load_saved_list(&conn, 10).unwrap().iter().map(|m| m.event_id).collect();
        assert_eq!(ids, [300, 214, 213]);

        assert_eq!(load_saved_points(&conn, "7KQ2M9XH4TB0WRZE", 213).unwrap(), a);
        assert_eq!(load_saved_points(&conn, "7KQ2M9XH4TB0WRZE", 214).unwrap(), b);
        assert!(load_saved_points(&conn, "10.1.0.9", 213).unwrap().is_empty());
    }

    /// CalDb знает, что лежит в БД (и после записи, и после повторного открытия);
    /// свойства замера отмечаются, снимаются и переживают перезапись замера.
    #[test]
    fn caldb_index_and_marks() {
        let dir = std::env::temp_dir().join(format!("caldb-test-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("calibration.db");
        let _ = std::fs::remove_file(&path);
        let path = path.to_str().unwrap();

        let mut cal = CalDb::open(path).unwrap();
        assert!(!cal.has("K1", 213));
        cal.save_measurement("K1", 213, &info("2026-08-13 03:23", Some(SRC_PLOT)), &[point(0, 1, None)])
            .unwrap();
        assert!(cal.has("K1", 213));
        assert!(!cal.has("K1", 214) && !cal.has("K2", 213));
        assert_eq!(cal.snapshot()["K1"].saved, HashSet::from([213]));
        let v0 = cal.version();

        // Анализ mgaSerial: сохранение, чтение, замена при повторе, учёт в памяти.
        let mut a = Analysis {
            event_id: 213,
            variant: Some(1),
            raw: (0..2000).map(|i| [i as f64 * 7.0, -2_047_956.0 + i as f64]).collect(),
            ..Default::default()
        };
        assert_eq!(load_saved_analysis(&cal.conn, "K1", 213).unwrap(), None);
        cal.save_analysis("K1", &a).unwrap();
        assert_eq!(load_saved_analysis(&cal.conn, "K1", 213).unwrap().as_ref(), Some(&a));
        a.temp_unstable = true;
        cal.save_analysis("K1", &a).unwrap();
        assert_eq!(load_saved_analysis(&cal.conn, "K1", 213).unwrap().as_ref(), Some(&a));
        assert_eq!(cal.snapshot()["K1"].analyzed, HashSet::from([213]));
        assert!(cal.version() > v0);
        let v0 = cal.version();
        assert_eq!(
            saved_info(&cal.conn, "K1", 213).unwrap(),
            Some(info("2026-08-13 03:23", Some(SRC_PLOT)))
        );
        assert_eq!(saved_info(&cal.conn, "K1", 999).unwrap(), None);

        cal.set_mark("K1", 213, "favorite", true).unwrap();
        cal.set_mark("K1", 213, "reject", true).unwrap();
        cal.set_mark("K1", 213, "reject", true).unwrap(); // повтор — без ошибки
        assert!(cal.version() > v0, "изменение видно окну по версии");
        assert!(cal.snapshot()["K1"].has_mark(213, "reject"));
        // «достоверный» и «брак» взаимоисключающие; «избранный» не затрагивается.
        cal.set_mark("K1", 213, "valid", true).unwrap();
        assert_eq!(load_marks(&cal.conn, "K1", 213).unwrap(), ["favorite", "valid"]);
        assert_eq!(cal.marks_of("K1", 213), ["favorite", "valid"], "в памяти — как в БД");
        cal.set_mark("K1", 213, "reject", true).unwrap();
        assert_eq!(load_marks(&cal.conn, "K1", 213).unwrap(), ["favorite", "reject"]);
        assert_eq!(cal.marks_of("K1", 213), ["favorite", "reject"]);
        cal.set_mark("K1", 213, "reject", false).unwrap();

        // Выборка для наложения: только замеры этого прибора с этой отметкой.
        cal.save_measurement("K1", 214, &info("2026-08-13 04:53", None), &[point(0, 3, None)]).unwrap();
        cal.save_measurement("K2", 213, &info("2026-08-13 03:23", None), &[point(0, 4, None)]).unwrap();
        set_mark(&cal.conn, "K1", 214, "favorite", true).unwrap();
        set_mark(&cal.conn, "K2", 213, "favorite", true).unwrap();
        set_mark(&cal.conn, "K1", 214, "valid", true).unwrap();
        let fav: Vec<i64> = load_marked(&cal.conn, "K1", "favorite").unwrap().iter().map(|m| m.event_id).collect();
        assert_eq!(fav, [213, 214]);
        let valid = load_marked(&cal.conn, "K1", "valid").unwrap();
        assert_eq!((valid.len(), valid[0].event_id, valid[0].started_at.as_str()), (1, 214, "2026-08-13 04:53"));
        set_mark(&cal.conn, "K1", 214, "favorite", false).unwrap();
        set_mark(&cal.conn, "K1", 214, "valid", false).unwrap();
        // Перезапись замера (повторная загрузка) отметки не трогает.
        cal.save_measurement("K1", 213, &info("2026-08-13 03:23", None), &[point(0, 2, None)]).unwrap();
        drop(cal);

        let cal = CalDb::open(path).unwrap();
        assert!(cal.has("K1", 213), "список сохранённых читается при открытии");
        assert_eq!(load_marks(&cal.conn, "K1", 213).unwrap(), ["favorite"]);
        assert_eq!(cal.marks_of("K1", 213), ["favorite"], "отметки читаются при открытии");
        assert!(load_marks(&cal.conn, "K1", 214).unwrap().is_empty());
        assert!(cal.marks_of("K1", 214).is_empty());
        assert!(cal.snapshot()["K1"].analyzed.contains(&213), "анализы читаются при открытии");
        drop(cal);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// Калибровка прибора: точки — сколько угодно на газ, удаляются по id; время выхода —
    /// одно на газ (повтор заменяет).
    #[test]
    fn calibration_points_and_hold_times() {
        let conn = open_calibration(":memory:").unwrap();
        let a = add_calib_point(&conn, "K1", "CO", 4.2e8, 25.0, Some(1427)).unwrap();
        add_calib_point(&conn, "K1", "CO", 2.1e8, 12.0, None).unwrap();
        add_calib_point(&conn, "K1", "CH4", 1.9e9, 100.0, Some(1427)).unwrap();
        add_calib_point(&conn, "K2", "CO", 1.0, 1.0, None).unwrap();
        let pts = load_calib_points(&conn, "K1").unwrap();
        let got: Vec<(&str, f64)> = pts.iter().map(|p| (p.gas.as_str(), p.area)).collect();
        assert_eq!(got, [("CH4", 1.9e9), ("CO", 2.1e8), ("CO", 4.2e8)]);
        assert_eq!(pts[2].event_id, Some(1427));
        delete_calib_point(&conn, a).unwrap();
        assert_eq!(load_calib_points(&conn, "K1").unwrap().len(), 2);
        let co = load_calib_points(&conn, "K1").unwrap()[1].id;
        update_calib_point(&conn, co, 2.5e8, 13.0).unwrap();
        let p = load_calib_points(&conn, "K1").unwrap();
        assert_eq!((p[1].area, p[1].ppm), (2.5e8, 13.0));

        set_hold_time(&conn, "K1", "CO", 130.0, 15.6).unwrap();
        set_hold_time(&conn, "K1", "H2", 101.0, 12.0).unwrap();
        set_hold_time(&conn, "K1", "CO", 140.0, 16.8).unwrap();
        let h = load_hold_times(&conn, "K1").unwrap();
        assert_eq!(h.iter().map(|x| (x.gas.as_str(), x.hold_s)).collect::<Vec<_>>(), [("H2", 101.0), ("CO", 140.0)]);
        delete_hold_time(&conn, "K1", "H2").unwrap();
        assert_eq!(load_hold_times(&conn, "K1").unwrap().len(), 1);
        assert!(load_hold_times(&conn, "K2").unwrap().is_empty());

        // Перенос калибровки из прибора: у K1 — ровно присланное, K2 не тронут.
        use crate::calib::{CalibPoint, GasHold};
        let holds = [GasHold { gas: "C2H2".into(), hold_s: 2100.0, delta_s: 330.0 }];
        let points = [CalibPoint { gas: "CH4".into(), area: 1e6, ppm: 50.0 }];
        replace_calibration(&conn, "K1", &holds, &points).unwrap();
        let h = load_hold_times(&conn, "K1").unwrap();
        assert_eq!((h.len(), h[0].gas.as_str(), h[0].delta_s), (1, "C2H2", 330.0));
        let p = load_calib_points(&conn, "K1").unwrap();
        assert_eq!((p.len(), p[0].gas.as_str(), p[0].event_id), (1, "CH4", None));
        assert_eq!(load_calib_points(&conn, "K2").unwrap().len(), 1);
    }

    /// Прибор сменил IP — в devices последний; пустое имя прежнее не затирает.
    #[test]
    fn device_keeps_last_ip() {
        let conn = open_calibration(":memory:").unwrap();
        upsert_device(&conn, "K1", "10.1.0.5", "mga-1").unwrap();
        upsert_device(&conn, "K1", "10.1.0.7", "").unwrap();
        upsert_device(&conn, "K2", "10.1.0.9", "mga-2").unwrap();
        let d = load_devices(&conn).unwrap();
        assert_eq!(d.len(), 2);
        assert_eq!((d[0].key.as_str(), d[0].last_ip.as_str(), d[0].host.as_str()), ("K1", "10.1.0.7", "mga-1"));
        assert_eq!(d[1].last_ip, "10.1.0.9");

        // Настройки монитора: нет — None, запись, перезапись.
        assert_eq!(get_setting(&conn, "line_width").unwrap(), None);
        set_setting(&conn, "line_width", "2.5").unwrap();
        set_setting(&conn, "line_width", "3").unwrap();
        assert_eq!(get_setting(&conn, "line_width").unwrap().as_deref(), Some("3"));

        // Введённые вручную серверы: порядок добавления, повтор — новый режим, удаление.
        save_manual_server(&conn, "192.168.55.102", MODE_DIRECT).unwrap();
        save_manual_server(&conn, "10.1.0.9", MODE_AGENT).unwrap();
        save_manual_server(&conn, "192.168.55.102", MODE_AGENT).unwrap();
        let manual = load_manual_servers(&conn).unwrap();
        let got: Vec<(&str, &str, Option<&str>)> = manual
            .iter()
            .map(|m| (m.ip.as_str(), m.mode.as_str(), m.host.as_deref()))
            .collect();
        // Имя 10.1.0.9 — из devices (K2 выше), у 192.168.55.102 пока неизвестно.
        assert_eq!(
            got,
            [("192.168.55.102", MODE_AGENT, None), ("10.1.0.9", MODE_AGENT, Some("mga-2"))]
        );
        // Запомненное от агента имя важнее devices.
        set_manual_host(&conn, "10.1.0.9", "mga-2b").unwrap();
        assert_eq!(load_manual_servers(&conn).unwrap()[1].host.as_deref(), Some("mga-2b"));
        remove_manual_server(&conn, "192.168.55.102").unwrap();
        assert_eq!(load_manual_servers(&conn).unwrap().len(), 1);
    }

    /// Архив mgaplot2.db (как мы его понимаем): отсчёты собираются по строкам
    /// cycle_time, значения любого типа (в т.ч. текстом) читаются как числа.
    #[test]
    fn archive_points_from_sensors() {
        // Схема таблиц — как в mgaplot2.db прибора.
        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch(
            "CREATE TABLE sensors(id INTEGER PRIMARY KEY AUTOINCREMENT,
                 ts DATETIME DEFAULT CURRENT_TIMESTAMP, event_id INTEGER NOT NULL DEFAULT -1,
                 param TEXT NOT NULL, value REAL);
             CREATE TABLE plot(id INTEGER PRIMARY KEY AUTOINCREMENT, event_id integer NOT NULL,
                 time_offset integer NOT NULL, value INTEGER not null, sensor_temp REAL,
                 pressure INTEGER, column_temp REAL, event_time DATETIME DEFAULT CURRENT_TIMESTAMP);
             INSERT INTO sensors(event_id, param, value) VALUES
                 (5, 'cycle_time', 70), (5, 'sns2', '-12'), (5, 'sns2_temp', 375.03),
                 (5, 'unknown', 1), (5, 'cycle_time', 140.0), (5, 'sns2', 7),
                 (5, 'pressure', ' 266431 '), (6, 'cycle_time', 0);
             INSERT INTO plot(event_id, time_offset, value, sensor_temp, pressure, column_temp) VALUES
                 (200, 0, -2047956, 375.0, 0, 15.98), (200, 148, -2047957, 374.72, 0, 16.0),
                 (5, 0, 1, 375.0, 0, 16.0);",
        )
        .unwrap();
        // Событие есть в обеих таблицах — берётся sensors (полные данные);
        // значения любого типа.
        let (pts, src) = load_event_points(&conn, 5).unwrap();
        assert_eq!(src, SRC_SENSORS);
        assert_eq!(pts.len(), 2);
        assert_eq!((pts[0].cycle_time, pts[0].sns2, pts[0].sns2_temp), (70, -12, Some(375.03)));
        assert_eq!((pts[1].cycle_time, pts[1].sns2, pts[1].pressure), (140, 7, Some(266431.0)));

        // Новое событие — из plot.
        let (pts, src) = load_event_points(&conn, 200).unwrap();
        assert_eq!(src, SRC_PLOT);
        assert_eq!(pts.len(), 2);
        assert_eq!((pts[1].cycle_time, pts[1].sns2), (148, -2047957));
        assert_eq!((pts[1].sns2_temp, pts[1].column_temp, pts[1].pressure), (Some(374.72), Some(16.0), Some(0.0)));
        assert_eq!((pts[0].sns1, pts[0].sns1_temp), (0, None));

        assert!(load_event_points(&conn, 99).unwrap().0.is_empty());
        assert_eq!(diagnose_event(&conn, 99).unwrap(), "plot: 0 строк, sensors: 0 строк");
        let d = diagnose_event(&conn, 5).unwrap();
        assert!(d.starts_with("plot: 1 строк, sensors: 7 строк"), "{d}");
        assert!(d.contains("(\"cycle_time\", 2)"), "{d}");

        // БД без таблицы plot (старый mgaSerial) — тоже читается.
        let old = Connection::open_in_memory().unwrap();
        old.execute_batch(
            "CREATE TABLE sensors(id INTEGER PRIMARY KEY, event_id INTEGER, param TEXT, value REAL);
             INSERT INTO sensors(event_id, param, value) VALUES (1, 'cycle_time', 10), (1, 'sns2', 3);",
        )
        .unwrap();
        assert_eq!(load_event_points(&old, 1).unwrap(), (load_sensor_points(&old, 1).unwrap(), SRC_SENSORS));
        assert!(diagnose_event(&old, 2).unwrap().starts_with("plot: нет таблицы"));
    }

    /// Чётность и время из eventslist: variant 0 → нечётный, 1 → чётный, NULL —
    /// неизвестна; без колонки variant (старый mgaSerial) — тоже неизвестна. ts — UTC,
    /// в списке — местное время до минут.
    #[test]
    fn eventslist_parity_and_time() {
        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch(
            "CREATE TABLE eventslist(id INTEGER PRIMARY KEY AUTOINCREMENT,
                 ts DATETIME DEFAULT CURRENT_TIMESTAMP, variant INTEGER);
             INSERT INTO eventslist(id, ts, variant) VALUES
                 (212, '2026-08-13 01:02:53.811', 0), (213, '2026-08-13 02:33:12.933', 1),
                 (214, '2026-08-13 04:03:32.229', NULL);",
        )
        .unwrap();
        let list = load_event_list(&conn, 10).unwrap();
        let got: Vec<(i64, Option<&str>)> =
            list.iter().map(|e| (e.event_id, e.parity.as_deref())).collect();
        assert_eq!(got, [(214, None), (213, Some(PARITY_EVEN)), (212, Some(PARITY_ODD))]);
        let local = chrono::NaiveDateTime::parse_from_str("2026-08-13 04:03:32", "%Y-%m-%d %H:%M:%S")
            .unwrap()
            .and_utc()
            .with_timezone(&chrono::Local)
            .format(crate::timefmt::START_FMT)
            .to_string();
        assert_eq!(list[0].time, local, "ts (UTC) → местное время");
        assert_eq!(event_parity(&conn, 213).unwrap().as_deref(), Some(PARITY_EVEN));
        assert_eq!(event_parity(&conn, 214).unwrap(), None, "ещё не записана");
        assert_eq!(event_parity(&conn, 999).unwrap(), None);
        assert_eq!(utc_to_local("не время"), "не время");

        let old = Connection::open_in_memory().unwrap();
        old.execute_batch(
            "CREATE TABLE eventslist(id INTEGER PRIMARY KEY, ts DATETIME);
             INSERT INTO eventslist VALUES (1, '2026-08-13 01:02:53');",
        )
        .unwrap();
        assert_eq!(load_event_list(&old, 10).unwrap()[0].parity, None);
        assert_eq!(event_parity(&old, 1).unwrap(), None);
    }

    /// Анализ из mgaplot2.db: нет таблиц / пустые / нет строки цикла — статус и
    /// только сырой сигнал; corrected NULL или колонки нет — Outdated; temp_unstable —
    /// без пиков; иначе всё как в базе, повтор газа (переанализ) — последняя строка.
    #[test]
    fn analysis_from_mgaplot() {
        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch(
            "CREATE TABLE plot(id INTEGER PRIMARY KEY AUTOINCREMENT, event_id integer NOT NULL,
                 time_offset integer NOT NULL, value INTEGER not null, sensor_temp REAL,
                 pressure INTEGER, column_temp REAL, event_time DATETIME);
             INSERT INTO plot(event_id, time_offset, value) VALUES
                 (7, 0, 5), (7, 49900, 6), (7, 50000, 110), (7, 50100, 130), (8, 50000, 1);",
        )
        .unwrap();
        // Таблиц анализа ещё нет — mgaSerial не обновлён: только сырой сигнал (весь).
        let a = load_analysis(&conn, 7).unwrap();
        assert_eq!(a.status, AnalysisStatus::NoTables);
        assert_eq!(a.raw.len(), 4);

        // Таблицы в старом формате (без corrected и подписей).
        conn.execute_batch(
            "CREATE TABLE analysis_runs(event_id INTEGER, ts DATETIME, variant INTEGER,
                 live INTEGER, truefind INTEGER, vp INTEGER, temp_unstable INTEGER, drift REAL,
                 t_start_ms INTEGER, baseline_start_ms INTEGER, baseline TEXT,
                 h2_foot REAL, h2_model TEXT);
             CREATE TABLE analysis_peaks(event_id INTEGER, gas TEXT, method TEXT,
                 hold_time_ms INTEGER, hold_delta_ms INTEGER, left_ms INTEGER, right_ms INTEGER,
                 apex_ms INTEGER, apex_height REAL, area REAL, ppm REAL, sigma_ms REAL,
                 region TEXT);",
        )
        .unwrap();
        // Таблицы пустые — запущен без --debug.
        assert_eq!(load_analysis(&conn, 7).unwrap().status, AnalysisStatus::Empty);

        conn.execute_batch(
            "INSERT INTO analysis_runs VALUES
                 (7, '2026-10-01 10:00:00', 1, 1, 0, 1, 0, 0.5, 50000, 50100,
                  '[[50000, 100], [50100, 101.5]]', 100.0, '[[50100, 105]]');
             INSERT INTO analysis_peaks VALUES
                 (7, 'CO', 'none', 51000, 400, NULL, NULL, 51000, 0, 0, 0, NULL, '[]');",
        )
        .unwrap();
        // Колонки corrected нет — старый формат: цикл не рисуется, нужен переанализ.
        let a = load_analysis(&conn, 7).unwrap();
        assert_eq!(a.status, AnalysisStatus::Outdated);
        assert!(a.raw.is_empty() && a.peaks.is_empty());

        // Новый формат: corrected и подписи пиков.
        conn.execute_batch(
            "ALTER TABLE analysis_runs ADD COLUMN corrected TEXT;
             ALTER TABLE analysis_peaks ADD COLUMN label TEXT;
             ALTER TABLE analysis_peaks ADD COLUMN label_ms INTEGER;
             ALTER TABLE analysis_peaks ADD COLUMN label_y REAL;",
        )
        .unwrap();
        // Строка без corrected (NULL) — тоже старый формат.
        assert_eq!(load_analysis(&conn, 7).unwrap().status, AnalysisStatus::Outdated);

        conn.execute_batch(
            "UPDATE analysis_runs SET corrected = '[[50000, 10], [50100, 23.5]]' WHERE event_id = 7;
             INSERT INTO analysis_runs(event_id, variant, temp_unstable, t_start_ms, baseline,
                                       corrected)
                 VALUES (8, 0, 1, 50000, '[[50000, 1]]', '[[50000, 0]]');
             INSERT INTO analysis_peaks(event_id, gas, hold_time_ms, apex_ms, apex_height, area,
                                        region, label, label_ms, label_y) VALUES
                 (7, 'H2', 50100, 50100, 23.5, 900, '[[50000, 10], [50100, 23.5]]',
                  NULL, NULL, NULL),
                 (7, 'H2', 50100, 50100, 24.0, 1200, '[[50000, 10], [50100, 24]]',
                  'H2: 2.0', 50100, 30),
                 (8, 'H2', 1, 1, 1, 1, '[]', NULL, NULL, NULL);",
        )
        .unwrap();
        // Строки по циклу 9 нет — анализа не было.
        assert_eq!(load_analysis(&conn, 9).unwrap().status, AnalysisStatus::NoRun);

        let a = load_analysis(&conn, 7).unwrap();
        assert_eq!(a.status, AnalysisStatus::Ok);
        assert_eq!(a.variant, Some(1));
        assert_eq!(a.raw, vec![[50_000.0, 110.0], [50_100.0, 130.0]], "сигнал с t_start_ms");
        // Линии — как в базе, без отбора по baseline_start_ms.
        assert_eq!(a.baseline, vec![[50_000.0, 100.0], [50_100.0, 101.5]]);
        assert_eq!(a.h2_model, vec![[50_100.0, 105.0]]);
        assert_eq!(a.corrected, vec![[50_000.0, 10.0], [50_100.0, 23.5]]);
        let gases: Vec<&str> = a.peaks.iter().map(|p| p.gas.as_str()).collect();
        assert_eq!(gases, ["CO", "H2"]);
        let h2 = &a.peaks[1];
        assert_eq!(h2.area, Some(1200.0), "повтор газа — последняя строка");
        assert_eq!(h2.region, vec![[50_000.0, 10.0], [50_100.0, 24.0]]);
        assert_eq!(
            (h2.label.as_deref(), h2.label_ms, h2.label_y),
            (Some("H2: 2.0"), Some(50_100.0), Some(30.0))
        );
        assert_eq!(a.peaks[0].label, None, "подписи нет — NULL");
        assert!(a.peaks[0].region.is_empty());

        // Отбракован по температуре: линии есть, пиков нет.
        let b = load_analysis(&conn, 8).unwrap();
        assert!(b.temp_unstable);
        assert!(b.peaks.is_empty());
        assert_eq!((b.baseline.len(), b.corrected.len()), (1, 1));
        assert!(b.h2_model.is_empty(), "h2_model NULL — линии нет");
    }

    /// Старая БД (замеры по колонке server = IP) открывается: колонка становится
    /// device_key, данные на месте.
    #[test]
    fn migrates_server_column() {
        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch(
            "CREATE TABLE measurements(server TEXT NOT NULL, event_id INTEGER NOT NULL,
                 started_at TEXT, saved_at TEXT, PRIMARY KEY(server, event_id));
             CREATE TABLE points(server TEXT NOT NULL, event_id INTEGER NOT NULL,
                 cycle_time INTEGER NOT NULL, sns2 INTEGER, sns2_temp REAL, column_temp REAL);
             CREATE INDEX idx_points ON points(server, event_id);
             INSERT INTO measurements VALUES('10.1.0.5', 1, '10:00:00', '2026-07-01 10:50:00');
             INSERT INTO points VALUES('10.1.0.5', 1, 70, -5, 375.0, 16.0);",
        )
        .unwrap();
        init_calibration(&conn).unwrap();
        // Повторное открытие уже мигрированной БД ничего не ломает.
        init_calibration(&conn).unwrap();

        assert!(has_column(&conn, "measurements", "device_key").unwrap());
        assert!(!has_column(&conn, "points", "server").unwrap());
        let list = load_saved_list(&conn, 10).unwrap();
        assert_eq!((list[0].device_key.as_str(), list[0].event_id), ("10.1.0.5", 1));
        let pts = load_saved_points(&conn, "10.1.0.5", 1).unwrap();
        assert_eq!(pts.len(), 1);
        assert_eq!((pts[0].cycle_time, pts[0].sns1, pts[0].sns2), (70, 0, -5));
        assert_eq!(pts[0].pressure, None);
    }
}
