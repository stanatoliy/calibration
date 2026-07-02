use std::collections::VecDeque;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use eframe::egui;
use egui_plot::{Legend, Line, Plot, PlotBounds, PlotPoints, Points, VLine};

use crate::data::{DataStore, Point};
use crate::receiver::{Manager, Mode};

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

/// Заранее заданные адреса серверов (кнопки быстрого подключения).
const PRESETS: [&str; 4] = ["192.168.55.102", "192.168.55.103", "10.1.0.5", "10.1.0.102"];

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

pub struct App {
    store: Arc<Mutex<DataStore>>,
    manager: Arc<Manager>,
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
}

impl App {
    pub fn new(store: Arc<Mutex<DataStore>>, manager: Arc<Manager>) -> Self {
        Self {
            store,
            manager,
            mode: Mode::Agent,
            ip_input: String::new(),
            selected: None,
            last_pointer_pos: None,
            last_pointer_move: 0.0,
            show_pressure: false,
            show_sns1: false,
        }
    }

    /// Подключиться к адресу из поля ввода в текущем режиме, если IP корректный.
    fn connect_input(&self) {
        let ip = self.ip_input.trim();
        if ip.parse::<std::net::IpAddr>().is_ok() {
            self.manager.connect(ip, self.mode);
        }
    }

    /// Выбрать замер: для агента (не живой) — запросить дозагрузку.
    fn select_event(&mut self, ip: &str, event_id: i64, is_live: bool, is_agent: bool) {
        if is_agent && !is_live {
            self.manager.request_event(ip, event_id);
        }
        self.selected = Some((ip.to_string(), event_id));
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
        // Перерисовка управляется событиями: приёмник будит GUI при новых данных.
        self.side_panel(ctx);
        self.central_plot(ctx);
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

                ui.label("Сервер (IP):");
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
                ui.label("Готовые серверы (клик — подключить/отключить):");
                for ip in PRESETS {
                    let active = self.manager.is_active(ip);
                    // Свежесть данных: online, если что-то приходило за последние
                    // DATA_TIMEOUT, иначе wait. Неактивный сервер — без бейджа.
                    let last_data = self.manager.server_state(ip).and_then(|s| s.last_data);
                    let online = last_data.map_or(false, |t| t.elapsed() < DATA_TIMEOUT);

                    // Адрес — по левому краю панели, бейдж — по правому.
                    let clicked = ui
                        .horizontal(|ui| {
                            let resp = ui.selectable_label(active, ip);
                            if active {
                                ui.with_layout(
                                    egui::Layout::right_to_left(egui::Align::Center),
                                    |ui| {
                                        if online {
                                            status_pill(ui, "online", ONLINE_BG);
                                        } else {
                                            status_pill(ui, "wait", WAIT_BG);
                                        }
                                    },
                                );
                            }
                            resp.clicked()
                        })
                        .inner;
                    if clicked {
                        self.manager.toggle(ip, self.mode);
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

                ui.separator();
                ui.label("Замеры (время · event_id) по серверам:");

                let shown = self.target_cycle();
                let active = self.manager.active_addrs();
                egui::ScrollArea::vertical().show(ui, |ui| {
                    if active.is_empty() {
                        ui.label("— нет подключённых серверов —");
                    }
                    for ip in &active {
                        ui.add_space(6.0);
                        let st = self.manager.server_state(ip);
                        let is_agent = matches!(st.as_ref().map(|s| s.mode), Some(Mode::Agent));
                        let tag = if is_agent { "агент" } else { "прямой" };
                        ui.label(format!("сервер {ip} [{tag}]:"));

                        if is_agent {
                            // Список от агента (история + текущий).
                            let st = st.unwrap();
                            if st.events.is_empty() {
                                ui.label("  — список пуст —");
                            }
                            // Цвет кружка текущего замера по свежести данных сервера.
                            let age = st.last_data.map_or(u64::MAX, |t| t.elapsed().as_secs());
                            let dot = if age < 15 {
                                DOT_GREEN
                            } else if age < 30 {
                                DOT_YELLOW
                            } else {
                                DOT_RED
                            };
                            // Разбудить кадр к следующему порогу цвета (когда данные встали).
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
                            for ev in &st.events {
                                let is_live = st.live_event == Some(ev.event_id);
                                let label = format!("  {} ({})", ev.time, ev.event_id);
                                let key = (ip.clone(), ev.event_id);
                                let is_sel = shown.as_ref() == Some(&key);
                                // У текущего замера — цветной кружок вместо символа шрифта.
                                let clicked = ui
                                    .horizontal(|ui| {
                                        let resp = ui.selectable_label(is_sel, label);
                                        if is_live {
                                            status_dot(ui, dot);
                                        }
                                        resp.clicked()
                                    })
                                    .inner;
                                if clicked {
                                    self.select_event(ip, ev.event_id, is_live, true);
                                }
                            }
                        } else {
                            // Прямой режим: замеры из принятых данных.
                            let mut any = false;
                            if let Ok(store) = self.store.lock() {
                                for c in store.cycles().iter().filter(|c| &c.source == ip) {
                                    any = true;
                                    let label = format!("  {} ({})", c.started_at, c.event_id);
                                    let key = (ip.clone(), c.event_id);
                                    let is_sel = shown.as_ref() == Some(&key);
                                    if ui.selectable_label(is_sel, label).clicked() {
                                        self.selected = Some(key);
                                    }
                                }
                            }
                            if !any {
                                ui.label("  — нет замеров —");
                            }
                        }
                    }
                });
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
            // Для выбранного завершённого замера агента — повторная дозагрузка.
            if let Some((ip, id)) = self.selected.clone() {
                if let Some(st) = self.manager.server_state(&ip) {
                    if st.mode == Mode::Agent && st.live_event != Some(id) {
                        ui.horizontal(|ui| {
                            ui.label(format!("{ip} · замер {id} (завершён)"));
                            if ui.button("обновить загрузку").clicked() {
                                self.manager.request_event(&ip, id);
                            }
                        });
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

            // Все серии на одном холсте: каждую нормируем из её диапазона в общий
            // 0..1 («разные шкалы»). Y-числа и стандартный ридаут координат не
            // показываем — вместо них свой тултип с реальными значениями.
            let show_pressure = self.show_pressure;
            let show_sns1 = self.show_sns1;
            let resp = Plot::new("plot")
                .legend(Legend::default())
                .include_x(0.0)
                .include_x(MIN_X)
                .include_y(0.0)
                .include_y(1.0)
                .set_margin_fraction(egui::Vec2::ZERO)
                .show_axes([true, false])
                .show_x(false)
                .show_y(false)
                .show(ui, |p| {
                    // Текущие границы кадра. Запрет панорамирования X ниже 0:
                    // если левый край ушёл в минус — сдвигаем окно к нулю (стена
                    // слева), сохраняя ширину. Видимый диапазон X используем для
                    // прореживания: рисуем только точки в окне, и пока их меньше
                    // лимита — без прореживания (зум показывает реальные данные).
                    let b = p.plot_bounds();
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

                    p.line(
                        Line::new(visible_points(&cycle.sns2, SNS2_RANGE, x_min, x_max))
                            .color(COLOR_SNS2)
                            .name("sns2"),
                    );
                    if show_sns1 {
                        p.line(
                            Line::new(visible_points(&cycle.sns1, SNS1_RANGE, x_min, x_max))
                                .color(COLOR_SNS1)
                                .name("sns1"),
                        );
                    }
                    p.line(
                        Line::new(visible_points(&cycle.sns2_temp, SNS2_TEMP_RANGE, x_min, x_max))
                            .color(COLOR_SNS2_TEMP)
                            .name("sns2_temp"),
                    );
                    p.line(
                        Line::new(visible_points(
                            &cycle.column_temp,
                            COLUMN_TEMP_RANGE,
                            x_min,
                            x_max,
                        ))
                        .color(COLOR_COLUMN_TEMP)
                        .name("column_temp"),
                    );
                    if show_pressure {
                        p.line(
                            Line::new(visible_points(
                                &cycle.pressure,
                                PRESSURE_RANGE,
                                x_min,
                                x_max,
                            ))
                            .color(COLOR_PRESSURE)
                            .name("pressure"),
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
                    let mut series: Vec<(&str, &VecDeque<Point>, (f64, f64), &str)> = vec![
                        ("sns2", &cycle.sns2, SNS2_RANGE, ""),
                        ("sns2_temp", &cycle.sns2_temp, SNS2_TEMP_RANGE, " °C"),
                        ("column_temp", &cycle.column_temp, COLUMN_TEMP_RANGE, " °C"),
                    ];
                    if show_sns1 {
                        series.push(("sns1", &cycle.sns1, SNS1_RANGE, ""));
                    }
                    if show_pressure {
                        series.push(("pressure", &cycle.pressure, PRESSURE_RANGE, ""));
                    }
                    for (name, buf, range, unit) in series {
                        if let Some([px, val]) = nearest(buf, x) {
                            rows.push(format!("{name}: {}{unit}", fmt_val(val)));
                            p.points(
                                Points::new(vec![[px, norm(val, range)]])
                                    .radius(4.0)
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

            if let Some((x, rows)) = resp.inner {
                resp.response.on_hover_ui_at_pointer(|ui| {
                    ui.strong(format!("cycle_time ≈ {x:.0} мс"));
                    for row in rows {
                        ui.label(row);
                    }
                });
            }
        });
    }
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
fn visible_points(buf: &VecDeque<Point>, range: (f64, f64), x_min: f64, x_max: f64) -> PlotPoints {
    if buf.is_empty() {
        return PlotPoints::from(Vec::new());
    }
    let lo = buf.partition_point(|p| p[0] < x_min).saturating_sub(1);
    let hi = (buf.partition_point(|p| p[0] <= x_max) + 1).min(buf.len());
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

/// Небольшой цветной кружок-индикатор (рисуется painter'ом, а не символом шрифта).
fn status_dot(ui: &mut egui::Ui, color: egui::Color32) {
    let (rect, _) = ui.allocate_exact_size(egui::vec2(12.0, 12.0), egui::Sense::hover());
    ui.painter().circle_filled(rect.center(), 5.0, color);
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
