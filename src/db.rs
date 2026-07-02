//! Доступ к sqlite-БД mgaplot2.db (только чтение) и запись своей БД calibration.

use rusqlite::{params, Connection, OpenFlags};

use crate::proto::{ChunkPoint, EventMeta};
use crate::sample::Sample;

/// Открыть существующую БД только на чтение.
pub fn open_ro(path: &str) -> rusqlite::Result<Connection> {
    Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY)
}

/// Последние `limit` событий из `eventslist` (новые первыми).
/// Схема: eventslist(id INTEGER PK, ts DATETIME) → event_id = id, time = ts.
pub fn load_event_list(conn: &Connection, limit: usize) -> rusqlite::Result<Vec<EventMeta>> {
    let mut stmt = conn.prepare("SELECT id, ts FROM eventslist ORDER BY id DESC LIMIT ?1")?;
    let rows = stmt.query_map([limit as i64], |row| {
        Ok(EventMeta {
            event_id: row.get(0)?,
            time: row.get::<_, Option<String>>(1)?.unwrap_or_default(),
            origin: "db".to_string(),
        })
    })?;
    rows.collect()
}

/// Точки одного замера из `sensors`.
///
/// ⚠️ ПРЕДПОЛОЖЕНИЕ ПО СХЕМЕ ЗАПИСИ (уточняется):
/// `sensors` — EAV: одна строка на (param, value) одного отсчёта. Здесь отсчёты
/// группируются по появлению строки с `param='cycle_time'` (она считается
/// началом нового отсчёта), а `sns2/sns2_temp/column_temp` приклеиваются к
/// текущему отсчёту. Если имена param другие или cycle_time не пишется как param —
/// поправить названия ниже.
pub fn load_event_points(conn: &Connection, event_id: i64) -> rusqlite::Result<Vec<Sample>> {
    let mut stmt = conn.prepare("SELECT param, value FROM sensors WHERE event_id = ?1 ORDER BY id")?;
    let rows = stmt.query_map([event_id], |row| {
        Ok((row.get::<_, String>(0)?, row.get::<_, Option<f64>>(1)?))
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
                    sns2_temp: None,
                    column_temp: None,
                    pressure: None,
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

/// Диагностика реконструкции: сколько строк у события в `sensors` и какие `param`
/// с их количеством. Нужна, чтобы понять, почему замер не восстанавливается
/// (например, нет строк `cycle_time`, которые служат разделителем отсчётов).
pub fn diagnose_event(conn: &Connection, event_id: i64) -> rusqlite::Result<(i64, Vec<(String, i64)>)> {
    let total: i64 = conn.query_row(
        "SELECT COUNT(*) FROM sensors WHERE event_id = ?1",
        [event_id],
        |r| r.get(0),
    )?;
    let mut stmt = conn.prepare(
        "SELECT param, COUNT(*) FROM sensors WHERE event_id = ?1 GROUP BY param ORDER BY 2 DESC",
    )?;
    let params = stmt
        .query_map([event_id], |r| Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)?)))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    Ok((total, params))
}

// ─────────────────────────── БД calibration (запись) ───────────────────────────

/// Открыть (создав при необходимости) БД calibration со своей схемой.
/// Замеры привязаны к серверу: ключ (server, event_id) — event_id не сквозной.
pub fn open_calibration(path: &str) -> rusqlite::Result<Connection> {
    let conn = Connection::open(path)?;
    conn.execute_batch(
        "CREATE TABLE IF NOT EXISTS measurements(
            server     TEXT    NOT NULL,
            event_id   INTEGER NOT NULL,
            started_at TEXT,
            saved_at   TEXT,
            PRIMARY KEY(server, event_id)
        );
        CREATE TABLE IF NOT EXISTS points(
            server      TEXT    NOT NULL,
            event_id    INTEGER NOT NULL,
            cycle_time  INTEGER NOT NULL,
            sns1        INTEGER,
            sns2        INTEGER,
            sns2_temp   REAL,
            column_temp REAL,
            pressure    REAL
        );
        CREATE INDEX IF NOT EXISTS idx_points ON points(server, event_id);",
    )?;
    // Миграция старых БД (таблицы без новых колонок). Ошибку «duplicate column»
    // игнорируем — значит колонка уже есть.
    let _ = conn.execute("ALTER TABLE points ADD COLUMN pressure REAL", []);
    let _ = conn.execute("ALTER TABLE points ADD COLUMN sns1 INTEGER", []);
    Ok(conn)
}

/// Сохранить завершённый замер (перезаписывает существующий с тем же ключом).
pub fn save_measurement(
    conn: &mut Connection,
    server: &str,
    event_id: i64,
    started_at: &str,
    points: &[ChunkPoint],
) -> rusqlite::Result<()> {
    let saved_at = chrono::Local::now().format("%Y-%m-%d %H:%M:%S").to_string();
    let tx = conn.transaction()?;
    tx.execute(
        "DELETE FROM points WHERE server=?1 AND event_id=?2",
        params![server, event_id],
    )?;
    tx.execute(
        "INSERT OR REPLACE INTO measurements(server,event_id,started_at,saved_at) VALUES(?1,?2,?3,?4)",
        params![server, event_id, started_at, saved_at],
    )?;
    {
        let mut stmt = tx.prepare(
            "INSERT INTO points(server,event_id,cycle_time,sns1,sns2,sns2_temp,column_temp,pressure)
             VALUES(?1,?2,?3,?4,?5,?6,?7,?8)",
        )?;
        for p in points {
            stmt.execute(params![
                server,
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
