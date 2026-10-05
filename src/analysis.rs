//! Данные анализа хроматограммы цикла, которые mgaSerial с ключом `--debug` пишет
//! в mgaplot2.db (`analysis_runs` / `analysis_peaks`), плюс сырой сигнал из `plot`.
//!
//! Все линии, точки и подписи лежат в базе ровно в том виде, в каком их надо
//! нарисовать: ни агент, ни монитор ничего не вычисляют — только читают и рисуют.
//! Поля «справочно» читаются, но не рисуются.
//!
//! Время — `time_offset` цикла, мс (ось X); значения — в единицах сигнала (ось Y).

use serde::{Deserialize, Serialize};

/// Точка `[x, y]`.
pub type Pt = [f64; 2];

/// Что с анализом цикла.
#[derive(Serialize, Deserialize, Clone, Copy, Debug, PartialEq, Eq, Default)]
#[serde(rename_all = "snake_case")]
pub enum AnalysisStatus {
    /// Анализ есть.
    #[default]
    Ok,
    /// В mgaplot2.db нет таблиц analysis_runs / analysis_peaks — mgaSerial не обновлён.
    NoTables,
    /// Таблицы есть, но пустые — mgaSerial запущен без `--debug`.
    Empty,
    /// По этому циклу строки analysis_runs нет — анализа не было: рисуется только
    /// сырой сигнал.
    NoRun,
    /// `corrected IS NULL` — строка в старом формате: цикл не рисуется, нужен
    /// переанализ (`mgaSerial --analyze {event_id} --debug`).
    Outdated,
    /// Не удалось прочитать (текст — в `Analysis::error`).
    Error,
}

/// Анализ одного цикла (строка analysis_runs + её analysis_peaks + сырой сигнал) —
/// как записан в mgaplot2.db.
#[derive(Serialize, Deserialize, Clone, Debug, Default, PartialEq)]
pub struct Analysis {
    pub event_id: i64,
    pub status: AnalysisStatus,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    /// 0 — нечётный цикл прибора, 1 — чётный.
    pub variant: Option<i64>,
    /// 1 — прогон отбракован: пиков нет.
    pub temp_unstable: bool,
    /// С какого времени взят сырой сигнал.
    pub t_start_ms: Option<f64>,
    /// Линия сырого сигнала (`plot`, t ≥ t_start_ms; без анализа — весь).
    pub raw: Vec<Pt>,
    /// Линия базовой для сырого графика (`analysis_runs.baseline`).
    pub baseline: Vec<Pt>,
    /// Линия модели пика H2 для сырого графика (`analysis_runs.h2_model`); пусто —
    /// NULL, её нет.
    pub h2_model: Vec<Pt>,
    /// Линия скорректированного графика (`analysis_runs.corrected`).
    #[serde(default)]
    pub corrected: Vec<Pt>,
    pub peaks: Vec<AnalysisPeak>,
    /// Справочно (не рисуется): live, truefind, vp, drift, baseline_start_ms, h2_foot.
    #[serde(default)]
    pub live: Option<bool>,
    #[serde(default)]
    pub truefind: Option<i64>,
    #[serde(default)]
    pub vp: Option<i64>,
    #[serde(default)]
    pub drift: Option<f64>,
    #[serde(default)]
    pub baseline_start_ms: Option<f64>,
    #[serde(default)]
    pub h2_foot: Option<f64>,
}

/// Строка analysis_peaks — газ, анализировавшийся в цикле.
#[derive(Serialize, Deserialize, Clone, Debug, Default, PartialEq)]
pub struct AnalysisPeak {
    pub gas: String,
    /// X вертикальной метки газа (на обоих графиках).
    pub hold_time_ms: Option<f64>,
    /// Точка вершины на скорректированном графике.
    pub apex_ms: Option<f64>,
    pub apex_height: Option<f64>,
    /// Кривая заливки пика на скорректированном графике (заливается до нуля);
    /// пусто — заливки нет.
    pub region: Vec<Pt>,
    /// Текст подписи пика и точка, где он стоит; None — подписи нет.
    #[serde(default)]
    pub label: Option<String>,
    #[serde(default)]
    pub label_ms: Option<f64>,
    #[serde(default)]
    pub label_y: Option<f64>,
    /// Справочно (не рисуется): method, hold_delta_ms, left_ms, right_ms, area, ppm,
    /// sigma_ms.
    #[serde(default)]
    pub method: String,
    #[serde(default)]
    pub hold_delta_ms: Option<f64>,
    #[serde(default)]
    pub left_ms: Option<f64>,
    #[serde(default)]
    pub right_ms: Option<f64>,
    #[serde(default)]
    pub area: Option<f64>,
    #[serde(default)]
    pub ppm: Option<f64>,
    #[serde(default)]
    pub sigma_ms: Option<f64>,
}

impl Analysis {
    /// Чётность словом: «чётный» / «нечётный» (по `variant`).
    pub fn parity_word(&self) -> Option<&'static str> {
        match self.variant {
            Some(0) => Some("нечётный"),
            Some(1) => Some("чётный"),
            _ => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parity() {
        let mut a = Analysis::default();
        assert_eq!(a.parity_word(), None);
        a.variant = Some(0);
        assert_eq!(a.parity_word(), Some("нечётный"));
        a.variant = Some(1);
        assert_eq!(a.parity_word(), Some("чётный"));
    }

    #[test]
    fn json_roundtrip() {
        let a = Analysis {
            event_id: 213,
            variant: Some(0),
            raw: vec![[50_000.0, 110.0]],
            baseline: vec![[50_000.0, 100.0]],
            h2_model: vec![[50_100.0, 105.0]],
            corrected: vec![[50_000.0, 10.0]],
            peaks: vec![AnalysisPeak {
                gas: "CO".into(),
                hold_time_ms: Some(50_200.0),
                apex_ms: Some(50_200.0),
                apex_height: Some(50.0),
                region: vec![[50_100.0, 24.0]],
                label: Some("CO: 12.3".into()),
                label_ms: Some(50_200.0),
                label_y: Some(55.0),
                ..Default::default()
            }],
            ..Default::default()
        };
        let line = serde_json::to_string(&a).unwrap();
        assert_eq!(serde_json::from_str::<Analysis>(&line).unwrap(), a);
        let no = Analysis {
            event_id: 5,
            status: AnalysisStatus::Outdated,
            ..Default::default()
        };
        assert!(serde_json::to_string(&no).unwrap().contains(r#""status":"outdated""#));
    }
}
