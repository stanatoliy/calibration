//! Калибровка прибора в мониторе:
//! * точка «площадь → ppm» — правый щелчок по заливке пика на графике анализа;
//! * время выхода газа и окно — правый щелчок на наложении «достоверные» / «избранные»;
//! * настройки прибора (на месте графиков): вкладка «Калибровка» — команды прибора, всё
//!   заданное для прибора с ручным вводом, чтение из прибора; «Графики» — точки по газам.
//!
//! Хранится в calibration.db (calib_points, hold_times) по ключу прибора; в прибор
//! уходит через агента (он вписывает в gascalc.conf и calib_points.csv и шлёт RELOAD).

use std::ops::RangeInclusive;
use std::sync::Mutex;

use eframe::egui;
use egui_plot::{GridMark, Line, Plot, PlotPoints, Points};

use broadcast_monitor::calib::{self, CalibPoint, DeviceCalib, GasHold, DELTA_DEFAULT, GASES};
use broadcast_monitor::db::{self, CalDb, CalibRow, HoldRow};
use broadcast_monitor::proto::StepState;

use crate::chroma::{fmt_area, gas_color};
use crate::receiver::{DownloadState, UploadProgress};

const ERROR_RED: egui::Color32 = egui::Color32::from_rgb(0xC6, 0x28, 0x28);
const WARN_ORANGE: egui::Color32 = egui::Color32::from_rgb(0xB2, 0x6A, 0x00);
const OK_GREEN: egui::Color32 = egui::Color32::from_rgb(0x2E, 0x7D, 0x32);

/// Число из поля ввода: запятая или точка; None — не число.
fn parse(s: &str) -> Option<f64> {
    s.trim().replace(',', ".").parse::<f64>().ok().filter(|v| v.is_finite())
}

/// Секунды для поля ввода: один знак после запятой.
fn sec(v: f64) -> String {
    format!("{v:.1}")
}

/// Времена выхода газов прибора из calibration.db.
pub fn load_holds(cal: &Mutex<CalDb>, key: &str) -> Vec<HoldRow> {
    cal.lock()
        .ok()
        .and_then(|c| db::load_hold_times(&c.conn, key).ok())
        .unwrap_or_default()
}

/// Точки калибровки прибора из calibration.db.
pub fn load_points(cal: &Mutex<CalDb>, key: &str) -> Vec<CalibRow> {
    cal.lock()
        .ok()
        .and_then(|c| db::load_calib_points(&c.conn, key).ok())
        .unwrap_or_default()
}

/// Что отправить агенту при загрузке калибровки прибора.
pub fn upload_data(cal: &Mutex<CalDb>, key: &str) -> (Vec<GasHold>, Vec<CalibPoint>) {
    let holds = load_holds(cal, key)
        .into_iter()
        .map(|h| GasHold {
            gas: h.gas,
            hold_s: h.hold_s,
            delta_s: h.delta_s,
        })
        .collect();
    let points = load_points(cal, key)
        .into_iter()
        .map(|p| CalibPoint {
            gas: p.gas,
            area: p.area,
            ppm: p.ppm,
        })
        .collect();
    (holds, points)
}

/// Записать в БД; ошибка — текстом для окна.
fn db_write(cal: &Mutex<CalDb>, f: impl FnOnce(&CalDb) -> rusqlite::Result<()>) -> Result<(), String> {
    let c = cal.lock().map_err(|_| "база недоступна".to_string())?;
    f(&*c).map_err(|e| format!("не записано: {e}"))
}

// ─────────────────────────── Точка калибровки ───────────────────────────

/// Окно «точка калибровки»: площадь пика газа (как прислал прибор) → ppm.
pub struct PeakDialog {
    device_key: String,
    gas: String,
    area: f64,
    event_id: i64,
    ppm: String,
    error: Option<String>,
    pos: egui::Pos2,
    focus: bool,
}

impl PeakDialog {
    pub fn new(device_key: String, gas: String, area: f64, event_id: i64, pos: egui::Pos2) -> Self {
        Self {
            device_key,
            gas,
            area,
            event_id,
            ppm: String::new(),
            error: None,
            pos,
            focus: true,
        }
    }
}

/// Нарисовать окно; false — закрыто (сохранено или отменено).
pub fn peak_dialog(ctx: &egui::Context, d: &mut PeakDialog, cal: &Mutex<CalDb>) -> bool {
    let mut open = true;
    let mut done = false;
    egui::Window::new("Точка калибровки")
        .collapsible(false)
        .resizable(false)
        .default_pos(d.pos)
        .open(&mut open)
        .show(ctx, |ui| {
            ui.horizontal(|ui| {
                ui.colored_label(gas_color(&d.gas), egui::RichText::new(&d.gas).strong());
                ui.label(format!("цикл {}", d.event_id));
            });
            ui.label(format!("площадь пика: {}", fmt_area(d.area)));
            // Уже заданные точки этого газа — чтобы ppm рос с площадью.
            let existing: Vec<CalibRow> = load_points(cal, &d.device_key)
                .into_iter()
                .filter(|p| p.gas == d.gas)
                .collect();
            if !existing.is_empty() {
                ui.weak("уже есть точки этого газа:");
                for p in &existing {
                    ui.weak(format!("  площадь {} -> {} ppm", fmt_area(p.area), p.ppm));
                }
            }
            let mut enter = false;
            ui.horizontal(|ui| {
                ui.label("ppm:");
                let r = ui.add(egui::TextEdit::singleline(&mut d.ppm).desired_width(90.0));
                if d.focus {
                    r.request_focus();
                    d.focus = false;
                }
                enter = r.lost_focus() && ui.input(|i| i.key_pressed(egui::Key::Enter));
            });
            if let Some(e) = &d.error {
                ui.colored_label(ERROR_RED, e.as_str());
            }
            ui.horizontal(|ui| {
                if ui.button("Сохранить").clicked() || enter {
                    match parse(&d.ppm).filter(|v| *v > 0.0) {
                        None => d.error = Some("введите ppm — число больше 0".into()),
                        Some(ppm) => {
                            let (key, gas, area, ev) = (&d.device_key, &d.gas, d.area, d.event_id);
                            match db_write(cal, |c| {
                                db::add_calib_point(&c.conn, key, gas, area, ppm, Some(ev)).map(|_| ())
                            }) {
                                Ok(()) => done = true,
                                Err(e) => d.error = Some(e),
                            }
                        }
                    }
                }
                if ui.button("Отмена").clicked() {
                    done = true;
                }
            });
        });
    open && !done
}

// ─────────────────────────── Время выхода газа ───────────────────────────

/// Окно «время выхода газа»: газ, время выхода, полуширина окна (по умолчанию ±12 %).
pub struct HoldDialog {
    pub device_key: String,
    gas: usize,
    time: String,
    delta: String,
    /// Дельта ещё не правилась руками — следует за временем (12 %).
    delta_auto: bool,
    error: Option<String>,
    pos: egui::Pos2,
}

impl HoldDialog {
    /// Щелчок в момент `x_ms`: попал в окно уже заданного газа — правим его; иначе —
    /// новый: первый газ без времени, время — под курсором.
    pub fn new(device_key: String, x_ms: f64, saved: &[HoldRow], pos: egui::Pos2) -> Self {
        let t = x_ms / 1000.0;
        if let Some(h) = saved.iter().find(|h| (t - h.hold_s).abs() <= h.delta_s) {
            return Self {
                device_key,
                gas: calib::gas_index(&h.gas).unwrap_or(0),
                time: sec(h.hold_s),
                delta: sec(h.delta_s),
                delta_auto: false,
                error: None,
                pos,
            };
        }
        let gas = (0..6)
            .find(|&i| !saved.iter().any(|h| h.gas == GASES[i]))
            .unwrap_or(0);
        Self {
            device_key,
            gas,
            time: sec(t),
            delta: sec(t * DELTA_DEFAULT),
            delta_auto: true,
            error: None,
            pos,
        }
    }

    /// То, что сейчас введено: (газ, время, полуширина), с — для показа на графике;
    /// None — не числа.
    pub fn preview(&self) -> Option<(usize, f64, f64)> {
        let (t, d) = (parse(&self.time)?, parse(&self.delta)?);
        (t > 0.0 && d > 0.0).then_some((self.gas, t, d))
    }
}

/// Нарисовать окно; false — закрыто.
pub fn hold_dialog(ctx: &egui::Context, d: &mut HoldDialog, cal: &Mutex<CalDb>) -> bool {
    let saved = load_holds(cal, &d.device_key);
    let mut open = true;
    let mut done = false;
    egui::Window::new("Время выхода газа")
        .collapsible(false)
        .resizable(false)
        .default_pos(d.pos)
        .open(&mut open)
        .show(ctx, |ui| {
            let before = d.gas;
            egui::ComboBox::from_label("газ")
                .selected_text(GASES[d.gas])
                .show_ui(ui, |ui| {
                    for (i, g) in GASES.iter().enumerate() {
                        ui.selectable_value(&mut d.gas, i, *g);
                    }
                });
            // Выбран газ, у которого время уже задано, — показываем его значения.
            if d.gas != before {
                if let Some(h) = saved.iter().find(|h| h.gas == GASES[d.gas]) {
                    d.time = sec(h.hold_s);
                    d.delta = sec(h.delta_s);
                    d.delta_auto = false;
                }
            }
            egui::Grid::new("hold_dialog").num_columns(2).show(ui, |ui| {
                ui.label("время выхода, с");
                if ui.add(egui::TextEdit::singleline(&mut d.time).desired_width(90.0)).changed()
                    && d.delta_auto
                {
                    if let Some(t) = parse(&d.time) {
                        d.delta = sec(t * DELTA_DEFAULT);
                    }
                }
                ui.end_row();
                ui.label("± дельта, с");
                if ui.add(egui::TextEdit::singleline(&mut d.delta).desired_width(90.0)).changed() {
                    d.delta_auto = false;
                }
                ui.end_row();
            });
            ui.weak(format!(
                "дельта по умолчанию — ±{:.0} % от времени выхода",
                DELTA_DEFAULT * 100.0
            ));
            if let Some(e) = &d.error {
                ui.colored_label(ERROR_RED, e.as_str());
            }
            let gas = GASES[d.gas];
            ui.horizontal(|ui| {
                if ui.button("Сохранить").clicked() {
                    match d.preview() {
                        None => d.error = Some("время и дельта — числа больше 0".into()),
                        Some((_, t, dl)) => {
                            match db_write(cal, |c| db::set_hold_time(&c.conn, &d.device_key, gas, t, dl)) {
                                Ok(()) => done = true,
                                Err(e) => d.error = Some(e),
                            }
                        }
                    }
                }
                if saved.iter().any(|h| h.gas == gas) && ui.button("Удалить").clicked() {
                    match db_write(cal, |c| db::delete_hold_time(&c.conn, &d.device_key, gas)) {
                        Ok(()) => done = true,
                        Err(e) => d.error = Some(e),
                    }
                }
                if ui.button("Отмена").clicked() {
                    done = true;
                }
            });
        });
    open && !done
}

// ─────────────────────────── Калибровка прибора ───────────────────────────

/// Итог кадра вкладки «Калибровка».
pub struct CalibTabOut {
    /// Нажата «загрузить калибровку в прибор».
    pub upload: bool,
    /// Нажата «прочитать из прибора».
    pub download: bool,
}

/// Состояние прибора для вкладки «Калибровка»: загрузка калибровки и то, что из него
/// прочитано.
pub struct DeviceStatus<'a> {
    /// Прибор подключён через агента — команды доступны.
    pub connected: bool,
    /// Последняя загрузка калибровки: шаги и итог.
    pub upload: Option<&'a UploadProgress>,
    /// Калибровка, прочитанная из прибора.
    pub device: Option<&'a DownloadState>,
}

/// Сколько ждать итога загрузки калибровки (агент сам ждёт mgaSerial 5 с), прежде чем
/// сказать, что ответа нет.
const UPLOAD_WAIT: std::time::Duration = std::time::Duration::from_secs(15);

/// Ход загрузки калибровки: строка на шаг «действие: процесс/результат» (идёт — с
/// крутилкой, сделано — зелёным, не получилось — красным) и итог.
fn upload_progress(ui: &mut egui::Ui, ctx: &egui::Context, p: &UploadProgress) {
    for (action, state, text) in &p.steps {
        let line = format!("{action}: {text}");
        match state {
            StepState::Running => {
                ui.horizontal(|ui| {
                    ui.spinner();
                    ui.label(line);
                });
            }
            StepState::Ok => {
                ui.colored_label(OK_GREEN, line);
            }
            StepState::Failed => {
                ui.colored_label(ERROR_RED, line);
            }
        }
    }
    match &p.result {
        Some((true, message)) => {
            ui.colored_label(OK_GREEN, egui::RichText::new(format!("итог: {message}")).strong());
        }
        Some((false, message)) => {
            ui.colored_label(ERROR_RED, egui::RichText::new(format!("итог: {message}")).strong());
        }
        None if p.at.elapsed() >= UPLOAD_WAIT => {
            ui.colored_label(ERROR_RED, "итог: нет ответа агента — команда, видимо, не дошла");
        }
        None => {
            if p.steps.is_empty() {
                ui.horizontal(|ui| {
                    ui.spinner();
                    ui.label("загрузка калибровки: отправлено агенту, ждём ответ");
                });
            }
            ctx.request_repaint_after(std::time::Duration::from_millis(500));
        }
    }
}

/// Вкладка «Калибровка» настроек прибора: времена выхода и точки калибровки из
/// calibration.db с ручным вводом, проверка точек по правилам mgaSerial; внизу «Прибор» —
/// загрузка калибровки в прибор с ходом загрузки, чтение калибровки из прибора и перенос
/// в монитор.
pub fn calib_tab(
    ui: &mut egui::Ui,
    ctx: &egui::Context,
    key: &str,
    cal: &Mutex<CalDb>,
    st: &DeviceStatus,
) -> CalibTabOut {
    let holds = load_holds(cal, key);
    let points = load_points(cal, key);
    let mut out = CalibTabOut {
        upload: false,
        download: false,
    };
    let mut import: Option<DeviceCalib> = None;

    egui::ScrollArea::vertical().show(ui, |ui| {
        ui.strong("Времена выхода газов (gascalc.conf)");
        ui.weak(
            "вводятся здесь или правым щелчком на наложении «достоверные» / «избранные»; \
             пустая строка — газ не задан (на приборе останется как есть), пустая дельта — \
             12 % от времени",
        );
        holds_editor(ui, key, cal, &holds);

        ui.add_space(10.0);
        ui.strong("Точки калибровки «площадь -> ppm» (calib_points.csv)");
        ui.weak(
            "добавляются здесь или правым щелчком по заливке пика на графике анализа; \
             площадь — / 10^9, как показывается; газы без точек — как на приборе",
        );
        points_editor(ui, key, cal, &points);
        if !points.is_empty() {
            // Те же проверки, что сделает агент (без учёта файлов прибора).
            let as_points: Vec<CalibPoint> = points
                .iter()
                .map(|p| CalibPoint {
                    gas: p.gas.clone(),
                    area: p.area,
                    ppm: p.ppm,
                })
                .collect();
            let check = calib::merge_points("", &as_points, &[]);
            for e in &check.errors {
                ui.colored_label(ERROR_RED, e.as_str());
            }
            for w in &check.warnings {
                ui.colored_label(WARN_ORANGE, w.as_str());
            }
        }

        ui.add_space(10.0);
        ui.separator();
        device_section(ui, ctx, key, st, &mut out, &mut import);
    });

    if let Some(d) = import {
        let _ = db_write(cal, |c| db::replace_calibration(&c.conn, key, &d.holds, &d.points));
    }
    out
}

/// Вкладка «Графики» настроек прибора: графики калибровки по газам.
pub fn charts_tab(
    ui: &mut egui::Ui,
    key: &str,
    cal: &Mutex<CalDb>,
    device: Option<&DownloadState>,
    line_width: f32,
) {
    let points = load_points(cal, key);
    let dev = device.and_then(|d| d.result.as_ref()).filter(|d| d.error.is_none());
    egui::ScrollArea::vertical().show(ui, |ui| gas_charts(ui, key, &points, dev, line_width));
}

/// Цвет точек, прочитанных из прибора, на графиках калибровки.
const DEVICE_GRAY: egui::Color32 = egui::Color32::from_gray(120);

/// Точки газа по возрастанию площади, с начальной (0, 0).
fn with_origin(points: impl Iterator<Item = [f64; 2]>) -> Vec<[f64; 2]> {
    let mut v: Vec<[f64; 2]> = points.collect();
    v.sort_by(|a, b| a[0].total_cmp(&b[0]));
    v.insert(0, [0.0, 0.0]);
    v
}

/// Подпись оси площади: / 10^9, два знака; при мелкой сетке — только кратные 0,01.
fn axis_area(mark: GridMark, _range: &RangeInclusive<f64>) -> String {
    crate::app::on_step(mark, 1e7).map(fmt_area).unwrap_or_default()
}

/// Линии одного газа для графика калибровки: точки монитора и прочитанные из прибора,
/// каждая — с начальной (0, 0); меньше двух точек — точек газа нет.
struct GasLines {
    mine: Vec<[f64; 2]>,
    dev: Vec<[f64; 2]>,
}

impl GasLines {
    fn of(gas: &str, points: &[CalibRow], device: Option<&DeviceCalib>) -> Self {
        let mine = with_origin(points.iter().filter(|p| p.gas == gas).map(|p| [p.area, p.ppm]));
        let dev = device.map_or_else(Vec::new, |d| {
            with_origin(d.points.iter().filter(|p| p.gas == gas).map(|p| [p.area, p.ppm]))
        });
        Self { mine, dev }
    }

    fn is_empty(&self) -> bool {
        self.mine.len() < 2 && self.dev.len() < 2
    }

    /// Линии и точки на график: прибор — серым, монитор — цветом газа (поверх).
    fn draw(&self, p: &mut egui_plot::PlotUi, color: egui::Color32, line_width: f32, radius: f32) {
        for (pts, c) in [(&self.dev, DEVICE_GRAY), (&self.mine, color)] {
            if pts.len() > 1 {
                p.line(Line::new(PlotPoints::from(pts.clone())).color(c).width(line_width));
                p.points(Points::new(pts[1..].to_vec()).color(c).radius(radius));
            }
        }
    }
}

/// Графики калибровки: закладки по газам, выбранный газ — крупно (площадь -> ppm от
/// (0, 0) по точкам, без навигации), под ним — ряд маленьких превью всех газов с точками
/// (щелчок — открыть закладку). Точки монитора — цветом газа; прочитанные из прибора
/// (если читали) — серым, для сравнения.
fn gas_charts(
    ui: &mut egui::Ui,
    key: &str,
    points: &[CalibRow],
    device: Option<&DeviceCalib>,
    line_width: f32,
) {
    let lines: Vec<GasLines> = GASES.iter().map(|g| GasLines::of(g, points, device)).collect();
    let tab_id = egui::Id::new(("calib_gas_tab", key));
    let mut tab: usize = ui.data(|m| m.get_temp(tab_id)).unwrap_or_else(|| {
        lines.iter().position(|l| !l.is_empty()).unwrap_or(0)
    });

    ui.strong("Графики калибровки: площадь -> ppm");
    // Закладки: все газы; без точек — бледные.
    ui.horizontal(|ui| {
        for (i, gas) in GASES.iter().enumerate() {
            let mut text = egui::RichText::new(*gas).color(gas_color(gas));
            if lines[i].is_empty() {
                text = text.weak();
            }
            if ui.selectable_label(tab == i, text).clicked() {
                tab = i;
            }
        }
    });

    let gas = GASES[tab];
    let l = &lines[tab];
    if l.is_empty() {
        ui.label(format!("у {gas} точек калибровки нет"));
    } else {
        let color = gas_color(gas);
        Plot::new(("calib_chart", key))
            .height(300.0)
            .include_x(0.0)
            .include_y(0.0)
            .allow_drag(false)
            .allow_zoom(false)
            .allow_scroll(false)
            .allow_boxed_zoom(false)
            .allow_double_click_reset(false)
            .x_axis_formatter(axis_area)
            .x_axis_label("площадь / 10^9")
            .y_axis_label("ppm")
            .label_formatter(|_, v| format!("площадь: {}\nppm: {:.2}", fmt_area(v.x), v.y))
            .show(ui, |p| l.draw(p, color, line_width, 4.0));
    }

    // Превью газов с точками — горизонтальным рядом под графиком: посмотреть, как идут
    // линии; щелчок — закладка газа.
    let thumb = egui::vec2(120.0, 80.0);
    ui.horizontal_wrapped(|ui| {
        for (i, gas) in GASES.iter().enumerate() {
            let l = &lines[i];
            if l.is_empty() {
                continue;
            }
            let color = gas_color(gas);
            let resp = Plot::new(("calib_thumb", key, i))
                .width(thumb.x)
                .height(thumb.y)
                .include_x(0.0)
                .include_y(0.0)
                .show_axes(false)
                .show_grid(false)
                .show_x(false)
                .show_y(false)
                .allow_drag(false)
                .allow_zoom(false)
                .allow_scroll(false)
                .allow_boxed_zoom(false)
                .allow_double_click_reset(false)
                .show(ui, |p| l.draw(p, color, 1.0, 2.0));
            // Имя газа в углу; выбранный — в рамке цвета газа.
            let rect = resp.response.rect;
            ui.painter().text(
                rect.left_top() + egui::vec2(4.0, 2.0),
                egui::Align2::LEFT_TOP,
                *gas,
                egui::FontId::proportional(12.0),
                color,
            );
            if i == tab {
                ui.painter().rect_stroke(rect, 2.0, egui::Stroke::new(2.0_f32, color));
            }
            if resp.response.clicked() {
                tab = i;
            }
        }
    });
    if device.is_some() {
        ui.weak("серым — точки, прочитанные из прибора");
    }
    ui.weak(
        "линии — по точкам от (0, 0); у mgaSerial при 4 точках и больше (с (0, 0)) между \
         точками — сплайн, выше последней — продолжение по двум последним",
    );
    ui.data_mut(|m| m.insert_temp(tab_id, tab));
}

// ─────────────────────────── Ручной ввод в виде калибровки ───────────────────────────

/// Площадь для поля ввода: / 10^9, до шести знаков, без лишних нулей.
fn area_input(area: f64) -> String {
    let s = format!("{:.6}", area / 1e9);
    s.trim_end_matches('0').trim_end_matches('.').to_string()
}

/// Правка времён выхода: тексты полей по газам (пусто — газ не задан).
#[derive(Clone, Default, PartialEq)]
struct HoldsEdit {
    time: [String; 6],
    delta: [String; 6],
}

impl HoldsEdit {
    fn from_db(holds: &[HoldRow]) -> Self {
        let mut e = Self::default();
        for h in holds {
            if let Some(i) = calib::gas_index(&h.gas) {
                e.time[i] = sec(h.hold_s);
                e.delta[i] = sec(h.delta_s);
            }
        }
        e
    }
}

/// Таблица времён выхода всех газов с полями ввода и «сохранить времена». Сохраняются
/// только изменённые строки; пустая строка — газ не задан (удаляется); пустая дельта —
/// 12 % от времени.
fn holds_editor(ui: &mut egui::Ui, key: &str, cal: &Mutex<CalDb>, holds: &[HoldRow]) {
    let id = egui::Id::new(("holds_edit", key));
    let base = HoldsEdit::from_db(holds);
    let mut edit: HoldsEdit = ui.data(|m| m.get_temp(id)).unwrap_or_else(|| base.clone());
    let err_id = id.with("error");
    let mut error: Option<String> = ui.data(|m| m.get_temp(err_id));

    egui::Grid::new(("calib_holds", key)).striped(true).show(ui, |ui| {
        for head in ["газ", "время, с", "±, с"] {
            ui.weak(head);
        }
        ui.end_row();
        for i in 0..6 {
            ui.colored_label(gas_color(GASES[i]), GASES[i]);
            ui.add(egui::TextEdit::singleline(&mut edit.time[i]).desired_width(70.0));
            let hint = parse(&edit.time[i]).map_or(String::new(), |t| sec(t * DELTA_DEFAULT));
            ui.add(
                egui::TextEdit::singleline(&mut edit.delta[i])
                    .desired_width(70.0)
                    .hint_text(hint),
            );
            ui.end_row();
        }
    });
    let changed = edit != base;
    ui.horizontal(|ui| {
        if ui.add_enabled(changed, egui::Button::new("сохранить времена")).clicked() {
            match save_holds(cal, key, &base, &edit) {
                Ok(()) => {
                    edit = HoldsEdit::from_db(&load_holds(cal, key));
                    error = None;
                }
                Err(e) => error = Some(e),
            }
        }
        if ui.add_enabled(changed, egui::Button::new("отменить правку")).clicked() {
            edit = base.clone();
            error = None;
        }
    });
    if changed {
        ui.weak("есть несохранённые изменения");
    }
    if let Some(e) = &error {
        ui.colored_label(ERROR_RED, e.as_str());
    }
    ui.data_mut(|m| {
        m.insert_temp(id, edit);
        match error {
            Some(e) => m.insert_temp(err_id, e),
            None => m.remove::<String>(err_id),
        }
    });
}

/// Записать изменённые строки времён; ошибки — все сразу, тогда не пишется ничего.
fn save_holds(cal: &Mutex<CalDb>, key: &str, base: &HoldsEdit, edit: &HoldsEdit) -> Result<(), String> {
    // (газ, Some((время, дельта)) — задать, None — убрать).
    let mut writes: Vec<(&str, Option<(f64, f64)>)> = Vec::new();
    let mut errors = Vec::new();
    for i in 0..6 {
        if edit.time[i] == base.time[i] && edit.delta[i] == base.delta[i] {
            continue;
        }
        let (t, d) = (edit.time[i].trim(), edit.delta[i].trim());
        if t.is_empty() && d.is_empty() {
            writes.push((GASES[i], None));
            continue;
        }
        let time = parse(t).filter(|v| *v > 0.0);
        let delta = if d.is_empty() {
            time.map(|t| (t * DELTA_DEFAULT * 10.0).round() / 10.0)
        } else {
            parse(d).filter(|v| *v > 0.0)
        };
        match (time, delta) {
            (Some(t), Some(d)) => writes.push((GASES[i], Some((t, d)))),
            _ => errors.push(format!("{}: время и дельта — числа больше 0", GASES[i])),
        }
    }
    if !errors.is_empty() {
        return Err(errors.join("\n"));
    }
    db_write(cal, |c| {
        for (gas, w) in &writes {
            match w {
                Some((t, d)) => db::set_hold_time(&c.conn, key, gas, *t, *d)?,
                None => db::delete_hold_time(&c.conn, key, gas)?,
            }
        }
        Ok(())
    })
}

/// Правка одной точки калибровки (или новая точка): тексты полей.
#[derive(Clone, Default)]
struct PointEdit {
    /// Какая точка правится; None — новая.
    id: Option<i64>,
    gas: usize,
    /// Площадь / 10^9 и ppm, как введены; `*0` — как были (не менялись — значение не
    /// трогаем, чтобы не терять точность площади из анализа).
    area: String,
    ppm: String,
    area0: String,
    ppm0: String,
    error: Option<String>,
}

impl PointEdit {
    fn of(p: &CalibRow) -> Self {
        let (area, ppm) = (area_input(p.area), format!("{}", p.ppm));
        Self {
            id: Some(p.id),
            gas: calib::gas_index(&p.gas).unwrap_or(0),
            area0: area.clone(),
            ppm0: ppm.clone(),
            area,
            ppm,
            error: None,
        }
    }

    /// Площадь и ppm для записи; `old` — прежние значения точки (для неизменённых полей).
    fn values(&self, old: Option<(f64, f64)>) -> Result<(f64, f64), String> {
        let area = match old {
            Some((a, _)) if self.area == self.area0 => Some(a),
            _ => parse(&self.area).map(|v| v * 1e9),
        }
        .filter(|v| *v > 0.0);
        let ppm = match old {
            Some((_, p)) if self.ppm == self.ppm0 => Some(p),
            _ => parse(&self.ppm),
        }
        .filter(|v| *v > 0.0);
        match (area, ppm) {
            (Some(a), Some(p)) => Ok((a, p)),
            _ => Err("площадь и ppm — числа больше 0 (площадь — как показана, / 10^9)".into()),
        }
    }
}

/// Таблица точек калибровки: «изм.» — поля площади и ppm, × — удалить; внизу — новая
/// точка (газ, площадь / 10^9, ppm).
fn points_editor(ui: &mut egui::Ui, key: &str, cal: &Mutex<CalDb>, points: &[CalibRow]) {
    let edit_id = egui::Id::new(("point_edit", key));
    let new_id = egui::Id::new(("point_new", key));
    let mut edit: Option<PointEdit> = ui.data(|m| m.get_temp(edit_id));
    let mut new: PointEdit = ui.data(|m| m.get_temp(new_id)).unwrap_or_default();
    let mut delete: Option<i64> = None;
    let mut save: Option<(i64, f64, f64)> = None;

    if points.is_empty() {
        ui.label("— нет —");
    } else {
        egui::Grid::new(("calib_points", key)).striped(true).show(ui, |ui| {
            for head in ["газ", "площадь", "ppm", "цикл", "добавлена", ""] {
                ui.weak(head);
            }
            ui.end_row();
            for p in points {
                ui.colored_label(gas_color(&p.gas), &p.gas);
                let editing = edit.as_ref().map_or(false, |e| e.id == Some(p.id));
                if editing {
                    let e = edit.as_mut().unwrap();
                    ui.add(egui::TextEdit::singleline(&mut e.area).desired_width(80.0));
                    ui.add(egui::TextEdit::singleline(&mut e.ppm).desired_width(70.0));
                } else {
                    ui.label(fmt_area(p.area));
                    ui.label(format!("{}", p.ppm));
                }
                ui.label(p.event_id.map_or(String::new(), |e| e.to_string()));
                ui.weak(p.created_at.get(..16).unwrap_or(&p.created_at));
                ui.horizontal(|ui| {
                    if editing {
                        if ui.small_button("сохранить").clicked() {
                            let e = edit.as_mut().unwrap();
                            match e.values(Some((p.area, p.ppm))) {
                                Ok((a, v)) => save = Some((p.id, a, v)),
                                Err(msg) => e.error = Some(msg),
                            }
                        }
                        if ui.small_button("отмена").clicked() {
                            edit = None;
                        }
                    } else {
                        if ui.small_button("изм.").on_hover_text("изменить площадь и ppm").clicked() {
                            edit = Some(PointEdit::of(p));
                        }
                        if ui.small_button("×").on_hover_text("удалить").clicked() {
                            delete = Some(p.id);
                        }
                    }
                });
                ui.end_row();
            }
        });
        if let Some(msg) = edit.as_ref().and_then(|e| e.error.clone()) {
            ui.colored_label(ERROR_RED, msg);
        }
    }

    // Новая точка вручную.
    ui.horizontal(|ui| {
        ui.label("новая:");
        egui::ComboBox::from_id_salt(("new_point_gas", key))
            .selected_text(GASES[new.gas])
            .width(70.0)
            .show_ui(ui, |ui| {
                for (i, g) in GASES.iter().enumerate() {
                    ui.selectable_value(&mut new.gas, i, *g);
                }
            });
        ui.add(
            egui::TextEdit::singleline(&mut new.area)
                .desired_width(80.0)
                .hint_text("площадь"),
        )
        .on_hover_text("площадь пика / 10^9 — как показывается в мониторе");
        ui.add(
            egui::TextEdit::singleline(&mut new.ppm)
                .desired_width(70.0)
                .hint_text("ppm"),
        );
        if ui.button("добавить").clicked() {
            match new.values(None) {
                Ok((a, v)) => {
                    let gas = GASES[new.gas];
                    match db_write(cal, |c| db::add_calib_point(&c.conn, key, gas, a, v, None).map(|_| ())) {
                        Ok(()) => {
                            new = PointEdit {
                                gas: new.gas,
                                ..Default::default()
                            };
                        }
                        Err(e) => new.error = Some(e),
                    }
                }
                Err(msg) => new.error = Some(msg),
            }
        }
    });
    if let Some(msg) = &new.error {
        ui.colored_label(ERROR_RED, msg.as_str());
    }

    if let Some((id, area, ppm)) = save {
        match db_write(cal, |c| db::update_calib_point(&c.conn, id, area, ppm)) {
            Ok(()) => edit = None,
            Err(e) => {
                if let Some(ed) = edit.as_mut() {
                    ed.error = Some(e);
                }
            }
        }
    }
    if let Some(id) = delete {
        let _ = db_write(cal, |c| db::delete_calib_point(&c.conn, id));
        if edit.as_ref().map_or(false, |e| e.id == Some(id)) {
            edit = None;
        }
    }
    ui.data_mut(|m| {
        match edit {
            Some(e) => m.insert_temp(edit_id, e),
            None => m.remove::<PointEdit>(edit_id),
        }
        m.insert_temp(new_id, new);
    });
}

/// Подсказка к кнопке загрузки калибровки.
const UPLOAD_HINT: &str = "Агент проверит калибровку по правилам mgaSerial, впишет времена \
    выхода в gascalc.conf и точки в calib_points.csv (газы, не заданные здесь, — как на \
    приборе; прежние файлы — копией .bak) и, если всё удачно, попросит mgaSerial перечитать \
    конфиги. Не применит — агент вернёт прежние файлы.";

/// Сколько ждать калибровку из прибора, прежде чем сказать, что ответа нет.
const DOWNLOAD_WAIT: std::time::Duration = std::time::Duration::from_secs(10);

/// Раздел «Прибор»: «загрузить калибровку в прибор» (агент проверяет, записывает файлы
/// и, если всё удачно, просит mgaSerial перечитать конфиги) с ходом загрузки; прочитать
/// калибровку из прибора (через агента), показать её (как поймёт mgaSerial и файлы как
/// есть) и по подтверждению перенести в монитор.
fn device_section(
    ui: &mut egui::Ui,
    ctx: &egui::Context,
    key: &str,
    st: &DeviceStatus,
    out: &mut CalibTabOut,
    import: &mut Option<DeviceCalib>,
) {
    let device = st.device;
    ui.strong("Прибор");
    if !st.connected {
        ui.weak("прибор не подключён через агента — загрузить и прочитать нельзя");
    }
    let waiting = device.map_or(false, |d| d.result.is_none() && d.at.elapsed() < DOWNLOAD_WAIT);
    let uploading = st
        .upload
        .map_or(false, |p| p.result.is_none() && p.at.elapsed() < UPLOAD_WAIT);
    ui.horizontal(|ui| {
        out.upload = ui
            .add_enabled(
                st.connected && !uploading,
                egui::Button::new("загрузить калибровку в прибор"),
            )
            .on_hover_text(UPLOAD_HINT)
            .clicked();
        let btn = ui
            .add_enabled(st.connected && !waiting, egui::Button::new("прочитать из прибора"))
            .on_hover_text(
                "агент пришлёт gascalc.conf, calib_points.csv и calib_points_harg.csv прибора — \
                 разобранные (как их поймёт mgaSerial) и как есть",
            );
        if btn.clicked() {
            out.download = true;
        }
        if waiting {
            ui.spinner();
            ctx.request_repaint_after(std::time::Duration::from_millis(500));
        }
    });
    // Ход загрузки калибровки — под кнопками.
    if let Some(p) = st.upload {
        upload_progress(ui, ctx, p);
    }
    let Some(state) = device else {
        return;
    };
    let Some(d) = &state.result else {
        if !waiting {
            ui.colored_label(ERROR_RED, "нет ответа агента");
        }
        return;
    };
    ui.weak(format!("прочитано {} с назад", state.at.elapsed().as_secs()));
    if let Some(e) = &d.error {
        ui.colored_label(ERROR_RED, e.as_str());
        return;
    }
    ui.label(format!(
        "нечётный цикл: {} с, газы {}; чётный: {} с, газы {}",
        d.cycle_odd_s,
        d.gases_odd.join(" "),
        d.cycle_even_s,
        d.gases_even.join(" ")
    ));
    egui::Grid::new(("device_calib", key)).striped(true).show(ui, |ui| {
        for head in ["газ", "время, с", "±, с", "точек"] {
            ui.weak(head);
        }
        ui.end_row();
        for gas in GASES {
            let hold = d.holds.iter().find(|h| h.gas == gas);
            let n = d.points.iter().filter(|p| p.gas == gas).count();
            if hold.is_none() && n == 0 {
                continue;
            }
            ui.colored_label(gas_color(gas), gas);
            ui.label(hold.map_or("—".to_string(), |h| sec(h.hold_s)));
            ui.label(hold.map_or("—".to_string(), |h| sec(h.delta_s)));
            ui.label(n.to_string());
            ui.end_row();
        }
    });
    if !d.points.is_empty() {
        egui::CollapsingHeader::new(format!("точки calib_points.csv ({})", d.points.len()))
            .show(ui, |ui| {
                for p in &d.points {
                    ui.label(format!("{}: площадь {} -> {} ppm", p.gas, fmt_area(p.area), p.ppm));
                }
            });
    }
    for s in &d.skipped {
        ui.colored_label(WARN_ORANGE, format!("строка calib_points.csv пропускается mgaSerial: {s}"));
    }
    egui::CollapsingHeader::new("файлы как есть")
        .show(ui, |ui| {
            let files = [
                ("gascalc.conf", Some(&d.gascalc_text)),
                ("calib_points.csv", Some(&d.points_text)),
                ("calib_points_harg.csv", d.harg_text.as_ref()),
            ];
            for (name, text) in files {
                ui.strong(name);
                match text {
                    Some(t) if !t.is_empty() => {
                        ui.label(egui::RichText::new(t.as_str()).monospace());
                    }
                    Some(_) => {
                        ui.weak("— пусто —");
                    }
                    None => {
                        ui.weak("— файла нет —");
                    }
                }
            }
        });

    // Перенос в монитор — с подтверждением: заменяет заданное здесь для прибора.
    let confirm_id = egui::Id::new(("calib_import_confirm", key));
    let mut confirm = ui.data(|m| m.get_temp::<bool>(confirm_id).unwrap_or(false));
    if !confirm {
        if ui
            .button("перенести в монитор…")
            .on_hover_text("заменить времена выхода и точки калибровки этого прибора в мониторе считанными из прибора")
            .clicked()
        {
            confirm = true;
        }
    } else {
        ui.colored_label(
            WARN_ORANGE,
            format!(
                "Заменить калибровку прибора в мониторе считанной из прибора: времён {}, точек {}? \
                 Заданное в мониторе для этого прибора будет удалено.",
                d.holds.len(),
                d.points.len()
            ),
        );
        ui.horizontal(|ui| {
            if ui.button("да, заменить").clicked() {
                *import = Some(d.clone());
                confirm = false;
            }
            if ui.button("отмена").clicked() {
                confirm = false;
            }
        });
    }
    ui.data_mut(|m| m.insert_temp(confirm_id, confirm));
}
