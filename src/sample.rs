use serde::{Deserialize, Serialize};

/// Один распарсенный замер из RDPOLL (формат mgaSerial: одна JSON-строка).
/// Сериализуется обратно для «сырой» пересылки клиентам как mgaSerial.
#[derive(Deserialize, Serialize, Clone, Debug)]
pub struct Sample {
    /// id измерительного цикла; -1 — прогрев (не сохраняем как хроматограмму).
    pub event_id: i64,
    /// Время внутри цикла (хроматограммы), мс.
    pub cycle_time: i64,
    /// Сырой сигнал детектора 1 (по умолчанию на графике не рисуется).
    #[serde(default)]
    pub sns1: i64,
    #[serde(default)]
    pub sns2: i64,
    #[serde(default)]
    pub sns2_temp: Option<f64>,
    #[serde(default)]
    pub column_temp: Option<f64>,
    /// Давление (по умолчанию на графике не рисуется).
    #[serde(default)]
    pub pressure: Option<f64>,
}
