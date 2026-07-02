//! Протокол poll_agent ⇄ harg-monitor поверх TCP (порт 3491).
//!
//! Построчный JSON. На одном соединении смешаны два потока, клиент различает их
//! по полям:
//!   • «сырые» Sample-строки (есть `event_id`+`cycle_time`, нет `resp`) —
//!     автопересылка текущего замера, как у mgaSerial (без запроса);
//!   • Response-строки (есть `resp`) — ответы на запросы (список событий,
//!     исторический замер порциями).

use serde::{Deserialize, Serialize};

/// Запрос клиента к агенту.
#[derive(Deserialize, Serialize, Clone, Debug)]
#[serde(tag = "req", rename_all = "snake_case")]
pub enum Request {
    /// Список доступных событий (ОЗУ агента + последние из БД).
    Events,
    /// Прислать все данные конкретного замера порциями (Chunk… + Done).
    Get { event_id: i64 },
}

/// Ответ агента на запрос.
#[derive(Deserialize, Serialize, Clone, Debug)]
#[serde(tag = "resp", rename_all = "snake_case")]
pub enum Response {
    Events { events: Vec<EventMeta> },
    Chunk { event_id: i64, points: Vec<ChunkPoint> },
    Done { event_id: i64 },
}

/// Метаданные события для списка.
#[derive(Deserialize, Serialize, Clone, Debug)]
pub struct EventMeta {
    pub event_id: i64,
    /// Время начала (для ОЗУ — локальное ЧЧ:ММ:СС, для БД — `ts` как есть).
    pub time: String,
    /// "ram" — в памяти агента, "db" — только в БД.
    pub origin: String,
}

/// Одна точка замера в ответе на Get.
#[derive(Deserialize, Serialize, Clone, Debug)]
pub struct ChunkPoint {
    pub cycle_time: i64,
    pub sns1: i64,
    pub sns2: i64,
    pub sns2_temp: Option<f64>,
    pub column_temp: Option<f64>,
    pub pressure: Option<f64>,
}
