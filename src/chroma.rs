//! Хроматограмма цикла по данным анализа mgaSerial (`--debug`, mgaplot2.db): сырой
//! график (сигнал, базовая, модель H2, метки газов) и скорректированный (линия
//! `corrected`, заливки пиков, вершины, подписи, метки газов). Всё — ровно как
//! записал прибор: здесь ничего не вычисляется, не сдвигается и не отбирается,
//! только рисуется. Данные — в единицах сигнала и мс внутри цикла; на осях и в
//! подсказках — сигнал / 1 000 000 (два знака) и целые секунды. Для отрисовки берутся
//! только точки видимого окна (при избытке — min/max по полосам, на экране то же) и
//! не дальше длины цикла из gascalc.conf. Заливка пиков — сплошная фигура по точкам
//! region; при наведении на неё — площадь пика (area из базы).

use std::collections::VecDeque;

use eframe::egui;
use egui_plot::{Legend, Line, Plot, PlotPoint, PlotResponse, PlotTransform, Points, Text, VLine};

use broadcast_monitor::analysis::{Analysis, AnalysisStatus, Pt};

use crate::app::{axis_seconds, axis_signal, seconds, signal, view_x, visible_points};
use crate::data::Point;

const RAW_COLOR: egui::Color32 = egui::Color32::from_rgb(0x33, 0x55, 0x77);
const BASE_COLOR: egui::Color32 = egui::Color32::from_rgb(0x20, 0x20, 0x20);
const NOTE_RED: egui::Color32 = egui::Color32::from_rgb(0xC6, 0x28, 0x28);
/// Масштаб «как есть»: `visible_points` нормирует из диапазона, (0, 1) — без изменений.
const AS_IS: (f64, f64) = (0.0, 1.0);
/// Непрозрачность заливки пиков (линии под ней остаются видны).
const FILL_ALPHA: f32 = 0.35;

/// Цвет газа — один и тот же на всех графиках и в окнах калибровки.
pub(crate) fn gas_color(gas: &str) -> egui::Color32 {
    match gas {
        "H2" => egui::Color32::from_rgb(0x1F, 0x77, 0xB4),
        "CO" => egui::Color32::from_rgb(0xD6, 0x27, 0x28),
        "CH4" => egui::Color32::from_rgb(0x2C, 0xA0, 0x2C),
        "C2H4" => egui::Color32::from_rgb(0xFF, 0x7F, 0x0E),
        "C2H6" => egui::Color32::from_rgb(0x94, 0x67, 0xBD),
        "C2H2" => egui::Color32::from_rgb(0x8C, 0x56, 0x4B),
        _ => egui::Color32::from_gray(110),
    }
}

/// Пик газа для рисования — поля analysis_peaks как есть.
struct PeakView {
    gas: String,
    color: egui::Color32,
    /// X вертикальной метки газа.
    hold: Option<f64>,
    /// Полуширина окна поиска (hold_delta_ms) — полоса hold ± delta на сыром графике.
    delta: Option<f64>,
    /// Кривая заливки до нуля (все точки, как в базе).
    region: Vec<Pt>,
    /// Вершина (apex_ms, apex_height); None — не записана.
    apex: Option<Pt>,
    /// Подпись и её точка (label, label_ms, label_y); None — подписи нет.
    label: Option<(String, Pt)>,
    /// Площадь пика (area) — в подсказке при наведении на заливку.
    area: Option<f64>,
}

/// Анализ цикла для рисования: данные прибора (mgaplot2.db) как есть, только
/// разложены по графикам.
pub struct AnalysisView {
    pub event_id: i64,
    status: AnalysisStatus,
    error: Option<String>,
    parity: Option<&'static str>,
    temp_unstable: bool,
    /// 0 — нечётный цикл, 1 — чётный.
    variant: Option<i64>,
    raw: VecDeque<Point>,
    baseline: VecDeque<Point>,
    h2_model: VecDeque<Point>,
    corrected: VecDeque<Point>,
    peaks: Vec<PeakView>,
}

impl AnalysisView {
    pub fn new(a: Analysis) -> Self {
        let peaks = a
            .peaks
            .iter()
            .map(|p| PeakView {
                gas: p.gas.clone(),
                color: gas_color(&p.gas),
                hold: p.hold_time_ms,
                delta: p.hold_delta_ms,
                region: p.region.clone(),
                apex: p.apex_ms.zip(p.apex_height).map(|(x, y)| [x, y]),
                label: match (&p.label, p.label_ms, p.label_y) {
                    (Some(text), Some(x), Some(y)) => Some((text.clone(), [x, y])),
                    _ => None,
                },
                area: p.area,
            })
            .collect();
        let parity = a.parity_word();
        Self {
            event_id: a.event_id,
            status: a.status,
            error: a.error,
            parity,
            temp_unstable: a.temp_unstable,
            variant: a.variant,
            raw: a.raw.into(),
            baseline: a.baseline.into(),
            h2_model: a.h2_model.into(),
            corrected: a.corrected.into(),
            peaks,
        }
    }

    /// Пометка о том, почему анализа нет / он неполный; None — всё есть.
    fn note(&self) -> Option<String> {
        match self.status {
            AnalysisStatus::Ok if self.temp_unstable => {
                Some("отбракован: нестабильная температура".into())
            }
            AnalysisStatus::Ok => None,
            AnalysisStatus::NoRun => Some("анализа нет".into()),
            AnalysisStatus::NoTables => Some(
                "анализа нет: в mgaplot2.db нет таблиц analysis_runs / analysis_peaks — \
                 mgaSerial не обновлён"
                    .into(),
            ),
            AnalysisStatus::Empty => Some(
                "анализа нет: таблицы анализа пустые — mgaSerial запущен без --debug".into(),
            ),
            AnalysisStatus::Outdated => Some(format!(
                "нужен переанализ: mgaSerial --analyze {} --debug",
                self.event_id
            )),
            AnalysisStatus::Error => Some(format!(
                "анализ не прочитан: {}",
                self.error.as_deref().unwrap_or("ошибка")
            )),
        }
    }

    /// Полный ли это анализ (строка analysis_runs нового формата) — такой
    /// сохраняется локально.
    pub fn complete(&self) -> bool {
        self.status == AnalysisStatus::Ok
    }

    /// Чётность цикла как в db (`"odd"` / `"even"`) — для длины цикла; None — неизвестна.
    pub fn parity(&self) -> Option<&'static str> {
        match self.variant {
            Some(0) => Some("odd"),
            Some(1) => Some("even"),
            _ => None,
        }
    }

    /// Итог для строки состояния запроса.
    pub fn summary(&self) -> String {
        self.note()
            .unwrap_or_else(|| format!("анализ: газов {}", self.peaks.len()))
    }
}

/// Подпись при наведении: серия, время (целые секунды) и сигнал (/ 1 000 000).
fn hover_label(name: &str, v: &PlotPoint) -> String {
    let head = if name.is_empty() {
        String::new()
    } else {
        format!("{name}\n")
    };
    format!("{head}время: {} сек\nсигнал: {}", seconds(v.x), signal(v.y))
}

/// Заголовок над графиком: «цикл N · чётность», вид графика и пометка (красным).
fn header(ui: &mut egui::Ui, v: &AnalysisView, kind: &str, note: Option<&str>) {
    ui.horizontal(|ui| {
        let title = match v.parity {
            Some(p) => format!("цикл {} · {p}", v.event_id),
            None => format!("цикл {}", v.event_id),
        };
        ui.strong(title);
        ui.label(kind);
        if let Some(n) = note {
            ui.colored_label(NOTE_RED, n);
        }
    });
}

/// Линия ряда в видимом окне: значения как есть, только точки в окне (и до длины
/// цикла), при их избытке — покорзиночно min/max (на экране то же самое, но кадр не
/// тяжелеет от десятков тысяч точек).
fn line(points: &VecDeque<Point>, x0: f64, x1: f64, cut: f64) -> Line {
    Line::new(visible_points(points, AS_IS, x0, x1, cut))
}

/// Вертикальные метки газов (x = hold_time_ms), до длины цикла.
fn gas_marks(p: &mut egui_plot::PlotUi, peaks: &[PeakView], cut: f64) {
    for pk in peaks {
        if let Some(h) = pk.hold.filter(|h| *h <= cut) {
            p.vline(VLine::new(h).color(pk.color).name(&pk.gas).width(1.0_f32));
        }
    }
}

/// Заливка пика между кривой `region` и нулём — треугольниками в координатах графика:
/// на каждый отрезок кривой два треугольника до нуля; если отрезок пересекает ноль,
/// он делится в точке пересечения (иначе треугольники перекрутятся). Берутся только
/// точки до длины цикла и видимого окна (+ по одной за краями).
fn fill_triangles(region: &[Pt], x0: f64, x1: f64, cut: f64) -> Vec<[Pt; 3]> {
    let pts = &region[..region.partition_point(|q| q[0] <= cut)];
    let lo = pts.partition_point(|q| q[0] < x0).saturating_sub(1);
    let hi = (pts.partition_point(|q| q[0] <= x1) + 1).min(pts.len());
    let mut out = Vec::new();
    if hi < lo + 2 {
        return out;
    }
    for w in pts[lo..hi].windows(2) {
        let (p, q) = (w[0], w[1]);
        let (p0, q0) = ([p[0], 0.0], [q[0], 0.0]);
        if p[1] * q[1] < 0.0 {
            let c = [p[0] + (q[0] - p[0]) * p[1] / (p[1] - q[1]), 0.0];
            out.push([p0, p, c]);
            out.push([c, q, q0]);
        } else {
            out.push([p0, p, q]);
            out.push([p0, q, q0]);
        }
    }
    out
}

/// Лежит ли точка графика (x, y) в заливке пика — для подсказки при наведении.
fn covers(region: &[Pt], cut: f64, x: f64, y: f64) -> bool {
    let pts = &region[..region.partition_point(|q| q[0] <= cut)];
    let (Some(first), Some(last)) = (pts.first(), pts.last()) else {
        return false;
    };
    if pts.len() < 2 || x < first[0] || x > last[0] {
        return false;
    }
    let i = pts.partition_point(|q| q[0] < x).max(1);
    let (p, q) = (pts[i - 1], pts[i]);
    let h = if q[0] > p[0] {
        p[1] + (q[1] - p[1]) * (x - p[0]) / (q[0] - p[0])
    } else {
        p[1].max(q[1])
    };
    y >= h.min(0.0) && y <= h.max(0.0)
}

/// Заливки всех пиков одной сеткой треугольников в экранных координатах.
fn fill_shape(t: &PlotTransform, peaks: &[PeakView], cut: f64) -> egui::Shape {
    let b = t.bounds();
    let mut mesh = egui::Mesh::default();
    for pk in peaks {
        let color = pk.color.gamma_multiply(FILL_ALPHA);
        for tri in fill_triangles(&pk.region, b.min()[0], b.max()[0], cut) {
            let base = mesh.vertices.len() as u32;
            for p in tri {
                mesh.colored_vertex(t.position_from_point(&PlotPoint::new(p[0], p[1])), color);
            }
            mesh.add_triangle(base, base + 1, base + 2);
        }
    }
    egui::Shape::mesh(mesh)
}

/// Полоса окна газа: (центр, полуширина, цвет) в координатах графика (мс).
pub(crate) type Band = (f64, f64, egui::Color32);

/// Непрозрачность полос окон газов.
const BAND_ALPHA: f32 = 0.12;

/// Подложка графика, как у egui_plot (у графиков с полосами/заливкой своя подложка
/// рисуется под ними, а у самого графика она выключена).
pub(crate) fn plot_background(ui: &egui::Ui, frame: egui::Rect) -> egui::Shape {
    egui::epaint::RectShape::new(
        frame,
        egui::Rounding::same(2.0),
        ui.visuals().extreme_bg_color,
        ui.visuals().widgets.noninteractive.bg_stroke,
    )
    .into()
}

/// Полосы окон газов на всю высоту графика (центр ± полуширина), полупрозрачные.
pub(crate) fn band_shape(t: &PlotTransform, bands: &[Band]) -> egui::Shape {
    let frame = *t.frame();
    let shapes = bands
        .iter()
        .filter_map(|&(center, half, color)| {
            let left = t.position_from_point(&PlotPoint::new(center - half, 0.0)).x;
            let right = t.position_from_point(&PlotPoint::new(center + half, 0.0)).x;
            let (left, right) = (left.max(frame.left()), right.min(frame.right()));
            // Полоса целиком за краем видимого окна — не рисуем.
            (left < right).then(|| {
                let rect = egui::Rect::from_x_y_ranges(left..=right, frame.y_range());
                egui::Shape::rect_filled(rect, 0.0, color.gamma_multiply(BAND_ALPHA))
            })
        })
        .collect();
    egui::Shape::Vec(shapes)
}

/// Вертикальные метки поверх графика с подписью у верхнего края: (x, мс; текст; цвет).
/// Рисуются не элементами графика — на масштаб и легенду не влияют.
pub(crate) fn time_marks(ui: &egui::Ui, t: &PlotTransform, marks: &[(f64, String, egui::Color32)], size: f32) {
    let frame = *t.frame();
    let painter = ui.painter_at(frame);
    for (x_ms, text, color) in marks {
        let x = t.position_from_point(&PlotPoint::new(*x_ms, 0.0)).x;
        if x < frame.left() || x > frame.right() {
            continue;
        }
        painter.line_segment(
            [egui::pos2(x, frame.top()), egui::pos2(x, frame.bottom())],
            egui::Stroke::new(1.0_f32, *color),
        );
        painter.text(
            egui::pos2(x, frame.top() + 2.0),
            egui::Align2::CENTER_TOP,
            text,
            egui::FontId::proportional(size),
            *color,
        );
    }
}

/// Табличка у курсора поверх графика: строки (текст, цвет газа). Рисуется сразу, без
/// задержки всплывающей подсказки; не вылезает за рамку графика.
fn area_box(ui: &egui::Ui, frame: egui::Rect, pointer: egui::Pos2, rows: &[(String, egui::Color32)]) {
    let painter = ui.painter_at(frame);
    let font = egui::TextStyle::Body.resolve(ui.style());
    let galleys: Vec<_> = rows
        .iter()
        .map(|(text, color)| painter.layout_no_wrap(text.clone(), font.clone(), *color))
        .collect();
    let pad = 6.0;
    let w = galleys.iter().map(|g| g.size().x).fold(0.0, f32::max) + 2.0 * pad;
    let h = galleys.iter().map(|g| g.size().y).sum::<f32>() + 2.0 * pad;
    let mut min = pointer + egui::vec2(14.0, 14.0);
    if min.x + w > frame.right() {
        min.x = pointer.x - 14.0 - w;
    }
    if min.y + h > frame.bottom() {
        min.y = pointer.y - 14.0 - h;
    }
    let rect = egui::Rect::from_min_size(min, egui::vec2(w, h));
    painter.rect(rect, 4.0, ui.visuals().window_fill, ui.visuals().window_stroke);
    let mut y = rect.top() + pad;
    for g in galleys {
        let gh = g.size().y;
        painter.galley(egui::pos2(rect.left() + pad, y), g, egui::Color32::PLACEHOLDER);
        y += gh;
    }
}

/// Площадь пика для показа: / 10^9, два знака после запятой (419 677 252 → «0.42»).
pub(crate) fn fmt_area(v: f64) -> String {
    // Округляем сами; «+ 0.0» превращает -0.0 в 0.0 — без «-0.00».
    format!("{:.2}", (v / 1e7).round() / 100.0 + 0.0)
}

/// Имена газов у верхнего края графика над их метками. Рисуются поверх графика,
/// а не элементами графика, — на масштаб и границы данных не влияют.
fn gas_names<R>(ui: &egui::Ui, resp: &PlotResponse<R>, peaks: &[PeakView], size: f32, cut: f64) {
    let frame = *resp.transform.frame();
    let painter = ui.painter_at(frame);
    for pk in peaks {
        let Some(h) = pk.hold.filter(|h| *h <= cut) else { continue };
        let x = resp.transform.position_from_point(&PlotPoint::new(h, 0.0)).x;
        if x < frame.left() || x > frame.right() {
            continue;
        }
        painter.text(
            egui::pos2(x, frame.top() + 2.0),
            egui::Align2::CENTER_TOP,
            &pk.gas,
            egui::FontId::proportional(size),
            pk.color,
        );
    }
}

/// Пик, по заливке которого щёлкнули правой кнопкой: газ, площадь (как прислал прибор),
/// цикл и где щёлкнули (там откроется окно).
pub struct PeakPick {
    pub gas: String,
    pub area: f64,
    pub event_id: i64,
    pub pos: egui::Pos2,
}

/// Нарисовать анализ: сырой график и скорректированный под ним.
/// `label_size` — шрифт подписей на холсте (имена газов, подписи пиков), px;
/// `cut` — длина цикла (gascalc.conf, мс): дальше не рисуется; `f64::INFINITY` — без обрезки.
/// Правый щелчок по заливке пика — `Some(PeakPick)`: окно точки калибровки.
pub fn draw(
    ui: &mut egui::Ui,
    v: &AnalysisView,
    line_width: f32,
    label_size: f32,
    cut: f64,
) -> Option<PeakPick> {
    let note = v.note();
    // Строка старого формата — цикл не рисуем, только сообщение.
    if v.status == AnalysisStatus::Outdated {
        header(ui, v, "", note.as_deref());
        return None;
    }
    if v.raw.is_empty() && v.corrected.is_empty() {
        header(ui, v, "", note.as_deref());
        ui.label("в mgaplot2.db нет отсчётов этого цикла (plot хранит около 20 суток)");
        return None;
    }
    // Скорректированный график — когда есть его линия (анализ есть, в т.ч. отбракован).
    let with_clear = !v.corrected.is_empty();
    let header_h = ui.spacing().interact_size.y + ui.spacing().item_spacing.y;
    let plots = if with_clear { 2.0 } else { 1.0 };
    let height = ((ui.available_height() - plots * header_h) / plots).max(120.0);
    // Ось X — от первой точки до последней (не дальше длины цикла): рисуются только
    // точки видимого окна, и без этих границ первый кадр был бы пустым.
    let series = [&v.raw, &v.corrected];
    let x_from = series.iter().filter_map(|s| s.front()).map(|p| p[0]).fold(f64::INFINITY, f64::min);
    let x_to = series
        .iter()
        .filter_map(|s| s.back())
        .map(|p| p[0])
        .fold(f64::NEG_INFINITY, f64::max)
        .min(cut);

    // ── Сырой график: сигнал, базовая, модель H2, метки газов ──
    header(ui, v, "сырой график", note.as_deref());
    // Окна поиска газов (hold ± delta) — полупрозрачные полосы на всю высоту, под сеткой
    // и линиями: место под подложку и полосы занимаем до графика, заполняем после.
    let bg_idx = ui.painter().add(egui::Shape::Noop);
    let band_idx = ui.painter().add(egui::Shape::Noop);
    let resp = Plot::new("chroma_raw")
        .height(height)
        .show_background(false)
        .legend(Legend::default())
        .include_x(x_from)
        .include_x(x_to)
        .x_axis_formatter(axis_seconds)
        .y_axis_formatter(axis_signal)
        .label_formatter(hover_label)
        .show(ui, |p| {
            let (x0, x1) = view_x(p);
            p.line(line(&v.raw, x0, x1, cut).name("сигнал").color(RAW_COLOR).width(line_width));
            if !v.baseline.is_empty() {
                p.line(
                    line(&v.baseline, x0, x1, cut)
                        .name("базовая")
                        .color(BASE_COLOR)
                        .width(line_width),
                );
            }
            if !v.h2_model.is_empty() {
                p.line(
                    line(&v.h2_model, x0, x1, cut)
                        .name("модель H2")
                        .color(gas_color("H2"))
                        .width(line_width),
                );
            }
            gas_marks(p, &v.peaks, cut);
        });
    let frame = *resp.transform.frame();
    ui.painter().set(bg_idx, plot_background(ui, frame));
    let bands: Vec<Band> = v
        .peaks
        .iter()
        .filter_map(|pk| match (pk.hold, pk.delta) {
            (Some(h), Some(d)) if d > 0.0 && h <= cut => Some((h, d, pk.color)),
            _ => None,
        })
        .collect();
    ui.painter_at(frame).set(band_idx, band_shape(&resp.transform, &bands));
    gas_names(ui, &resp, &v.peaks, label_size, cut);

    if !with_clear {
        return None;
    }

    // ── Скорректированный график: линия corrected, заливки, вершины, подписи, метки ──
    header(
        ui,
        v,
        "скорректированный график · наведение на заливку — площадь пика, правый щелчок — \
         точка калибровки",
        note.as_deref(),
    );
    // Заливки пиков — сплошные фигуры под сеткой и линиями. Рисует их не сам график
    // (он заливает только выпуклые фигуры), поэтому место под подложку и заливку
    // занимаем до графика, а заполняем после — когда известно, где он и в каком масштабе.
    let bg_idx = ui.painter().add(egui::Shape::Noop);
    let fill_idx = ui.painter().add(egui::Shape::Noop);
    let resp = Plot::new("chroma_clear")
        .height(height)
        .show_background(false)
        .legend(Legend::default())
        .include_x(x_from)
        .include_x(x_to)
        .include_y(0.0)
        .x_axis_formatter(axis_seconds)
        .y_axis_formatter(axis_signal)
        .label_formatter(hover_label)
        .show(ui, |p| {
            let (x0, x1) = view_x(p);
            p.line(
                line(&v.corrected, x0, x1, cut)
                    .name("скорректированный")
                    .color(RAW_COLOR)
                    .width(line_width),
            );
            gas_marks(p, &v.peaks, cut);
            for pk in &v.peaks {
                if let Some(a) = pk.apex.filter(|a| a[0] <= cut) {
                    p.points(Points::new(vec![a]).radius(4.0_f32).color(pk.color));
                }
                if let Some((text, at)) = pk.label.as_ref().filter(|(_, at)| at[0] <= cut) {
                    p.text(
                        Text::new(
                            PlotPoint::new(at[0], at[1]),
                            egui::RichText::new(text).color(pk.color).size(label_size),
                        )
                        .anchor(egui::Align2::CENTER_BOTTOM),
                    );
                }
            }
        });
    let frame = *resp.transform.frame();
    ui.painter().set(bg_idx, plot_background(ui, frame));
    ui.painter_at(frame).set(fill_idx, fill_shape(&resp.transform, &v.peaks, cut));
    gas_names(ui, &resp, &v.peaks, label_size, cut);

    // Наведение на заливку — площадь пика (area из analysis_peaks, как записал прибор).
    if let Some(pos) = resp.response.hover_pos().filter(|p| frame.contains(*p)) {
        let at = resp.transform.value_from_position(pos);
        let rows: Vec<(String, egui::Color32)> = v
            .peaks
            .iter()
            .filter(|pk| covers(&pk.region, cut, at.x, at.y))
            .map(|pk| {
                let area = pk.area.map_or("не записана".to_string(), fmt_area);
                (format!("{}: площадь {area}", pk.gas), pk.color)
            })
            .collect();
        if !rows.is_empty() {
            area_box(ui, frame, pos, &rows);
        }
    }
    // Правый щелчок по заливке — точка калибровки этого газа (по его площади).
    if resp.response.secondary_clicked() {
        let pos = resp.response.interact_pointer_pos().filter(|p| frame.contains(*p))?;
        let at = resp.transform.value_from_position(pos);
        return v
            .peaks
            .iter()
            .filter(|pk| covers(&pk.region, cut, at.x, at.y))
            .find_map(|pk| {
                Some(PeakPick {
                    gas: pk.gas.clone(),
                    area: pk.area?,
                    event_id: v.event_id,
                    pos,
                })
            });
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Заливка: два треугольника на отрезок до нуля; отрезок через ноль делится в
    /// точке пересечения; дальше длины цикла и вне окна (+ сосед за краем) — нет.
    #[test]
    fn fill_triangles_window_cut_and_zero() {
        let region: Vec<Pt> = (0..10).map(|i| [i as f64 * 100.0, i as f64]).collect();
        let inf = f64::INFINITY;
        assert_eq!(fill_triangles(&region, -inf, inf, inf).len(), 9 * 2);
        assert_eq!(
            fill_triangles(&region, -inf, inf, 0.0).len(),
            0,
            "одна точка до длины цикла — заливать нечего"
        );
        let cut = fill_triangles(&region, -inf, inf, 450.0);
        assert_eq!(cut.len(), 4 * 2);
        assert!(cut.iter().flatten().all(|p| p[0] <= 400.0));
        // Окно 300..500 — точки 200..600, четыре отрезка.
        assert_eq!(fill_triangles(&region, 300.0, 500.0, inf).len(), 4 * 2);
        // Через ноль: 2 → −2 на 0..100 — пересечение в 50.
        let cross = fill_triangles(&[[0.0, 2.0], [100.0, -2.0]], -inf, inf, inf);
        assert_eq!(cross, [[[0.0, 0.0], [0.0, 2.0], [50.0, 0.0]], [[50.0, 0.0], [100.0, -2.0], [100.0, 0.0]]]);
    }

    /// Попадание в заливку: между нулём и кривой, в пределах пика и длины цикла.
    #[test]
    fn covers_region() {
        let region = [[100.0, 0.0], [200.0, 10.0], [300.0, 0.0]];
        let inf = f64::INFINITY;
        assert!(covers(&region, inf, 200.0, 5.0));
        assert!(covers(&region, inf, 150.0, 4.9));
        assert!(!covers(&region, inf, 150.0, 5.1), "выше кривой");
        assert!(!covers(&region, inf, 150.0, -1.0), "ниже нуля");
        assert!(!covers(&region, inf, 50.0, 0.0), "левее пика");
        assert!(!covers(&region, 150.0, 200.0, 5.0), "за длиной цикла");
        assert!(!covers(&[], inf, 0.0, 0.0));
    }

    #[test]
    fn area_format() {
        assert_eq!(fmt_area(419_677_252.136_644_5), "0.42");
        assert_eq!(fmt_area(1_916_242_117.1), "1.92");
        assert_eq!(fmt_area(4_000_000.0), "0.00");
        assert_eq!(fmt_area(-3_000_000.0), "0.00");
    }
}
