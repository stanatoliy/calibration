//! Калибровка прибора, которую монитор загружает в mgaSerial через агента: времена
//! выхода газов (gascalc.conf: `HOLD_TIME`, `HOLD_TIME_DELTA`) и точки «площадь → ppm»
//! (calib_points.csv). Здесь — разбор текущих файлов прибора, слияние с данными
//! монитора, проверки (условия, без которых mgaSerial не анализирует или RELOAD файл не
//! примет) и новый текст файлов. Правила — из описания формата mgaSerial:
//!
//! * порядок газов везде один: H2 CO CH4 C2H4 C2H6 C2H2;
//! * gascalc.conf: `КЛЮЧ = значение`, всё после `#` — комментарий, повторённый ключ
//!   берётся из последней строки, строка `HOLD_TIME*` — ровно 6 чисел через пробел;
//! * calib_points.csv: `gas,area,ppm`, строка с `#` в начале — комментарий, заголовок
//!   пропускается, комментарий в конце строки её ломает (такие строки не пишем).
//!
//! Что монитор не прислал, остаётся как на приборе: времена газов, которых нет в
//! мониторе, и строки calib_points.csv газов без точек в мониторе.

use serde::{Deserialize, Serialize};

/// Газы в порядке mgaSerial (и выхода из колонки).
pub const GASES: [&str; 6] = ["H2", "CO", "CH4", "C2H4", "C2H6", "C2H2"];
/// Раньше этого (с) анализа нет — переходный процесс: окна газов — после.
pub const ANALYSIS_START_S: f64 = 50.0;
/// Запас после конца последнего окна до конца цикла, с.
pub const TAIL_S: f64 = 60.0;
/// Длина цикла, если в gascalc.conf её нет, с.
pub const CYCLE_DEFAULT_S: u64 = 3000;
/// Полуширина окна по умолчанию — доля времени выхода (±12 %).
pub const DELTA_DEFAULT: f64 = 0.12;
/// Заголовок calib_points.csv.
pub const POINTS_HEADER: &str = "gas,area,ppm";

/// Номер газа в порядке mgaSerial; имя — точно, заглавными.
pub fn gas_index(name: &str) -> Option<usize> {
    GASES.iter().position(|g| *g == name)
}

/// Время выхода газа и полуширина окна поиска, с.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
pub struct GasHold {
    pub gas: String,
    pub hold_s: f64,
    pub delta_s: f64,
}

/// Точка калибровки: площадь пика (как `analysis_peaks.area`) → ppm.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
pub struct CalibPoint {
    pub gas: String,
    pub area: f64,
    pub ppm: f64,
}

/// Нужное из gascalc.conf — так, как его понимает mgaSerial.
#[derive(Clone, Debug, PartialEq)]
pub struct GasConf {
    pub hold: [f64; 6],
    pub delta: [f64; 6],
    /// Газы нечётного / чётного цикла (номера по `GASES`).
    pub gases_odd: Vec<usize>,
    pub gases_even: Vec<usize>,
    pub cycle_odd_s: u64,
    pub cycle_even_s: u64,
}

/// Строка без комментария (`#` и всё после).
fn strip(line: &str) -> &str {
    line.split('#').next().unwrap_or("").trim()
}

/// `КЛЮЧ = значение` из строки gascalc.conf; None — не настройка.
fn key_value(line: &str) -> Option<(&str, &str)> {
    let (k, v) = strip(line).split_once('=')?;
    Some((k.trim(), v.trim()))
}

/// Ровно 6 неотрицательных чисел через пробел; иначе строка не применяется.
pub fn parse_six(v: &str) -> Option<[f64; 6]> {
    let nums: Vec<f64> = v
        .split_whitespace()
        .map(|s| s.parse::<f64>().ok().filter(|x| x.is_finite() && *x >= 0.0))
        .collect::<Option<_>>()?;
    nums.try_into().ok()
}

/// Список газов (`GASES`): имена через пробел, регистр не важен; ни одного верного —
/// все шесть.
fn parse_gases(v: &str) -> Vec<usize> {
    let mut out: Vec<usize> = v
        .split_whitespace()
        .filter_map(|n| gas_index(&n.to_uppercase()))
        .collect();
    out.sort_unstable();
    out.dedup();
    if out.is_empty() {
        (0..6).collect()
    } else {
        out
    }
}

impl GasConf {
    pub fn parse(text: &str) -> Self {
        let mut c = GasConf {
            hold: [0.0; 6],
            delta: [0.0; 6],
            gases_odd: (0..6).collect(),
            gases_even: (0..6).collect(),
            cycle_odd_s: CYCLE_DEFAULT_S,
            cycle_even_s: CYCLE_DEFAULT_S,
        };
        let mut even: Option<u64> = None;
        for line in text.lines() {
            let Some((key, value)) = key_value(line) else {
                continue;
            };
            match key {
                "HOLD_TIME" => c.hold = parse_six(value).unwrap_or(c.hold),
                "HOLD_TIME_DELTA" => c.delta = parse_six(value).unwrap_or(c.delta),
                "GASES" => c.gases_odd = parse_gases(value),
                "GASES_2" => c.gases_even = parse_gases(value),
                "CYCLE_LENGTH" => c.cycle_odd_s = value.parse().unwrap_or(c.cycle_odd_s),
                "CYCLE_LENGTH_2" => even = value.parse().ok().or(even),
                _ => {}
            }
        }
        c.cycle_even_s = even.unwrap_or(c.cycle_odd_s);
        c
    }
}

/// Число для файла: до тысячных, без лишних нулей (101 → «101», 12.5 → «12.5»).
fn num(v: f64) -> String {
    let s = format!("{v:.3}");
    let s = s.trim_end_matches('0').trim_end_matches('.');
    if s.is_empty() || s == "-0" {
        "0".into()
    } else {
        s.into()
    }
}

/// Площадь для сообщений — как в мониторе: / 10^9, два знака.
fn area_text(area: f64) -> String {
    format!("{:.2}", area / 1e9)
}

/// Времена и окна с учётом присланных монитором (остальные газы — как на приборе).
pub fn merge_holds(
    conf: &GasConf,
    holds: &[GasHold],
) -> Result<([f64; 6], [f64; 6]), Vec<String>> {
    let (mut hold, mut delta) = (conf.hold, conf.delta);
    let mut errors = Vec::new();
    for h in holds {
        let Some(i) = gas_index(&h.gas) else {
            errors.push(format!("неизвестный газ «{}»", h.gas));
            continue;
        };
        if !(h.hold_s.is_finite() && h.hold_s > 0.0) || !(h.delta_s.is_finite() && h.delta_s > 0.0) {
            errors.push(format!("{}: время выхода и дельта должны быть больше 0", h.gas));
            continue;
        }
        hold[i] = h.hold_s;
        delta[i] = h.delta_s;
    }
    if errors.is_empty() {
        Ok((hold, delta))
    } else {
        Err(errors)
    }
}

/// Условия, без которых анализ не работает или RELOAD файл не примет.
pub fn check_holds(hold: &[f64; 6], delta: &[f64; 6], conf: &GasConf) -> Vec<String> {
    let mut errors = Vec::new();
    if hold.iter().all(|h| *h <= 0.0) {
        errors.push("не задано ни одного времени выхода (HOLD_TIME)".into());
    }
    let cycles = [
        ("нечётный", "GASES", &conf.gases_odd, conf.cycle_odd_s),
        ("чётный", "GASES_2", &conf.gases_even, conf.cycle_even_s),
    ];
    // У каждого анализируемого газа — время выхода и окно.
    for i in 0..6 {
        let Some((_, list, _, _)) = cycles.iter().find(|c| c.2.contains(&i)) else {
            continue;
        };
        if hold[i] <= 0.0 {
            errors.push(format!("{} анализируется ({list}), но время выхода не задано", GASES[i]));
        }
        if delta[i] <= 0.0 {
            errors.push(format!("{} анализируется ({list}), но окна нет (HOLD_TIME_DELTA = 0)", GASES[i]));
        }
    }
    // Времена растут в порядке газов.
    let set: Vec<usize> = (0..6).filter(|&i| hold[i] > 0.0).collect();
    for w in set.windows(2) {
        let (a, b) = (w[0], w[1]);
        if hold[b] <= hold[a] {
            errors.push(format!(
                "время выхода {} ({} с) должно быть больше, чем у {} ({} с): газы выходят в \
                 порядке H2 CO CH4 C2H4 C2H6 C2H2",
                GASES[b],
                num(hold[b]),
                GASES[a],
                num(hold[a])
            ));
        }
    }
    // Окна — после переходного процесса.
    for &i in &set {
        let start = hold[i] - delta[i];
        if start < ANALYSIS_START_S {
            errors.push(format!(
                "окно {} начинается в {} с — раньше {} с анализа нет",
                GASES[i],
                num(start),
                num(ANALYSIS_START_S)
            ));
        }
    }
    // Конец последнего окна цикла + запас — не позже длины цикла.
    for (name, _, gases, length) in cycles {
        let last = gases
            .iter()
            .filter(|&&i| hold[i] > 0.0)
            .map(|&i| (i, hold[i] + delta[i]))
            .max_by(|a, b| a.1.total_cmp(&b.1));
        if let Some((i, end)) = last {
            if end + TAIL_S > length as f64 {
                errors.push(format!(
                    "окно {} кончается в {} с, а {name} цикл — {length} с: нужно ещё {} с запаса",
                    GASES[i],
                    num(end),
                    num(TAIL_S)
                ));
            }
        }
    }
    errors
}

/// gascalc.conf с новыми строками `HOLD_TIME` / `HOLD_TIME_DELTA`; всё остальное — как
/// было. Ключа не было — строка дописывается в конец.
pub fn rewrite_gascalc(text: &str, hold: &[f64; 6], delta: &[f64; 6]) -> String {
    let six = |v: &[f64; 6]| v.iter().map(|x| num(*x)).collect::<Vec<_>>().join(" ");
    let hold_line = format!("HOLD_TIME = {}", six(hold));
    let delta_line = format!("HOLD_TIME_DELTA = {}", six(delta));
    let (mut had_hold, mut had_delta) = (false, false);
    let mut out: Vec<String> = text
        .lines()
        .map(|line| match key_value(line).map(|(k, _)| k) {
            Some("HOLD_TIME") => {
                had_hold = true;
                hold_line.clone()
            }
            Some("HOLD_TIME_DELTA") => {
                had_delta = true;
                delta_line.clone()
            }
            _ => line.to_string(),
        })
        .collect();
    if !had_hold {
        out.push(hold_line);
    }
    if !had_delta {
        out.push(delta_line);
    }
    let mut s = out.join("\n");
    s.push('\n');
    s
}

/// Газ строки точки calib_points.csv (`gas,area,ppm`); None — комментарий, заголовок,
/// пустая или не из трёх полей (такие строки не трогаем).
fn point_gas(line: &str) -> Option<&str> {
    let t = line.trim();
    if t.is_empty() || t.starts_with('#') || t.replace(' ', "").eq_ignore_ascii_case(POINTS_HEADER) {
        return None;
    }
    let fields: Vec<&str> = t.split(',').collect();
    (fields.len() == 3).then(|| fields[0].trim())
}

/// Верная ли строка точки (три поля, площадь и ppm — числа) — для подсчёта точек газа.
fn valid_point(line: &str) -> bool {
    let fields: Vec<&str> = line.trim().split(',').collect();
    fields.len() == 3
        && fields[1].trim().parse::<f64>().is_ok()
        && fields[2].trim().parse::<f64>().is_ok()
}

/// Итог слияния точек калибровки.
#[derive(Debug, PartialEq)]
pub struct PointsMerge {
    /// Новый текст calib_points.csv.
    pub text: String,
    /// Что мешает загрузке.
    pub errors: Vec<String>,
    /// Что стоит знать (загрузке не мешает).
    pub warnings: Vec<String>,
    /// Какие газы заменены и сколько точек.
    pub summary: Vec<String>,
}

/// calib_points.csv: строки газов, присланных монитором, заменяются его точками
/// (по возрастанию площади); строки остальных газов, комментарии и заголовок — как были.
/// `analyzed` — газы из GASES / GASES_2: им нужна хоть одна точка, иначе всегда 0 ppm.
pub fn merge_points(current: &str, points: &[CalibPoint], analyzed: &[usize]) -> PointsMerge {
    let mut errors = Vec::new();
    let mut warnings = Vec::new();
    let mut summary = Vec::new();
    let mut by_gas: Vec<Vec<&CalibPoint>> = vec![Vec::new(); 6];
    for p in points {
        match gas_index(&p.gas) {
            Some(i) => by_gas[i].push(p),
            None => errors.push(format!("неизвестный газ «{}»", p.gas)),
        }
    }
    for (i, list) in by_gas.iter_mut().enumerate() {
        if list.is_empty() {
            continue;
        }
        let gas = GASES[i];
        list.sort_by(|a, b| a.area.total_cmp(&b.area));
        for p in list.iter() {
            if !(p.area.is_finite() && p.area > 0.0) || !(p.ppm.is_finite() && p.ppm > 0.0) {
                errors.push(format!(
                    "{gas}: площадь и ppm должны быть больше 0 (площадь {}, {} ppm)",
                    area_text(p.area),
                    num(p.ppm)
                ));
            }
        }
        for w in list.windows(2) {
            let (a, b) = (w[0], w[1]);
            if b.area <= a.area {
                errors.push(format!("{gas}: две точки с одной площадью {}", area_text(a.area)));
            } else if b.ppm <= a.ppm {
                errors.push(format!(
                    "{gas}: ppm должен расти с площадью, а площадь {} -> {} ppm, {} -> {} ppm",
                    area_text(a.area),
                    num(a.ppm),
                    area_text(b.area),
                    num(b.ppm)
                ));
            } else if list.len() + 1 >= 4 && (b.area - a.area) / b.area < 0.03 {
                warnings.push(format!(
                    "{gas}: площади {} и {} почти совпадают — сплайн между ними может дать выброс",
                    area_text(a.area),
                    area_text(b.area)
                ));
            }
        }
        summary.push(format!("{gas}: {} т.", list.len()));
    }

    // Строки, которые остаются: всё, кроме точек заменяемых газов.
    let replaced = |g: &str| gas_index(g).map_or(false, |i| !by_gas[i].is_empty());
    let mut lines: Vec<String> = current
        .lines()
        .filter(|l| point_gas(l).map_or(true, |g| !replaced(g)))
        .map(str::to_string)
        .collect();
    if current.trim().is_empty() {
        lines = vec![POINTS_HEADER.to_string()];
    }
    for (i, list) in by_gas.iter().enumerate() {
        for p in list {
            lines.push(format!("{},{},{}", GASES[i], num(p.area), num(p.ppm)));
        }
    }
    let mut text = lines.join("\n");
    text.push('\n');

    // Анализируемые газы без единой точки — всегда 0 ppm.
    for &i in analyzed {
        let has = text
            .lines()
            .any(|l| point_gas(l) == Some(GASES[i]) && valid_point(l));
        if !has {
            warnings.push(format!(
                "{}: анализируется, но точек калибровки нет — всегда будет 0 ppm",
                GASES[i]
            ));
        }
    }
    PointsMerge {
        text,
        errors,
        warnings,
        summary,
    }
}

/// План загрузки: новые тексты файлов (None — файл не меняется) и что сказать.
#[derive(Debug, PartialEq)]
pub struct UploadPlan {
    pub gascalc: Option<String>,
    pub points: Option<String>,
    pub summary: Vec<String>,
    pub warnings: Vec<String>,
}

/// Всё вместе: по текущим файлам прибора и данным монитора — новые файлы или список
/// ошибок (тогда ничего не пишется).
pub fn plan_upload(
    gascalc: &str,
    points_csv: &str,
    holds: &[GasHold],
    points: &[CalibPoint],
) -> Result<UploadPlan, Vec<String>> {
    let conf = GasConf::parse(gascalc);
    let mut errors = Vec::new();
    let mut summary = Vec::new();
    let (hold, delta) = match merge_holds(&conf, holds) {
        Ok(v) => v,
        Err(e) => {
            errors.extend(e);
            (conf.hold, conf.delta)
        }
    };
    errors.extend(check_holds(&hold, &delta, &conf));
    let mut analyzed: Vec<usize> = conf.gases_odd.iter().chain(&conf.gases_even).copied().collect();
    analyzed.sort_unstable();
    analyzed.dedup();
    let merged = merge_points(points_csv, points, &analyzed);
    errors.extend(merged.errors);
    if !errors.is_empty() {
        return Err(errors);
    }

    let new_gascalc = if !holds.is_empty() && (hold != conf.hold || delta != conf.delta) {
        summary.push(format!(
            "gascalc.conf: HOLD_TIME = {}; HOLD_TIME_DELTA = {}",
            hold.iter().map(|x| num(*x)).collect::<Vec<_>>().join(" "),
            delta.iter().map(|x| num(*x)).collect::<Vec<_>>().join(" ")
        ));
        Some(rewrite_gascalc(gascalc, &hold, &delta))
    } else {
        None
    };
    let new_points = if !points.is_empty() && merged.text != points_csv {
        summary.push(format!("calib_points.csv: {}", merged.summary.join(", ")));
        Some(merged.text)
    } else {
        None
    };
    Ok(UploadPlan {
        gascalc: new_gascalc,
        points: new_points,
        summary,
        warnings: merged.warnings,
    })
}

/// Калибровка, которая сейчас в приборе: разобранные gascalc.conf и calib_points.csv
/// (как их поймёт mgaSerial) и тексты файлов как есть.
#[derive(Serialize, Deserialize, Clone, Debug, Default, PartialEq)]
pub struct DeviceCalib {
    /// Почему не прочитано (нет gascalc.conf и т.п.); None — прочитано.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    /// Газы с заданным временем выхода (HOLD_TIME > 0) и их окна.
    pub holds: Vec<GasHold>,
    /// Газы нечётного / чётного цикла (GASES / GASES_2).
    pub gases_odd: Vec<String>,
    pub gases_even: Vec<String>,
    pub cycle_odd_s: u64,
    pub cycle_even_s: u64,
    /// Точки calib_points.csv, которые mgaSerial примет.
    pub points: Vec<CalibPoint>,
    /// Строки calib_points.csv, которые mgaSerial пропустит (с ошибкой в журнале).
    pub skipped: Vec<String>,
    /// Файлы как есть; calib_points_harg.csv — None, если его нет.
    pub gascalc_text: String,
    pub points_text: String,
    pub harg_text: Option<String>,
}

/// Точки calib_points.csv, которые примет mgaSerial, и строки, которые он пропустит:
/// не три поля, не газ из списка (точно, заглавными), не числа — или комментарий в
/// конце строки (он её ломает).
pub fn parse_points(text: &str) -> (Vec<CalibPoint>, Vec<String>) {
    let mut points = Vec::new();
    let mut skipped = Vec::new();
    for line in text.lines() {
        let t = line.trim();
        if t.is_empty() || t.starts_with('#') || t.replace(' ', "").eq_ignore_ascii_case(POINTS_HEADER) {
            continue;
        }
        let fields: Vec<&str> = t.split(',').map(str::trim).collect();
        let parsed = match fields.as_slice() {
            [gas, area, ppm] if gas_index(gas).is_some() => {
                match (area.parse::<f64>(), ppm.parse::<f64>()) {
                    (Ok(area), Ok(ppm)) => Some(CalibPoint {
                        gas: gas.to_string(),
                        area,
                        ppm,
                    }),
                    _ => None,
                }
            }
            _ => None,
        };
        match parsed {
            Some(p) => points.push(p),
            None => skipped.push(t.to_string()),
        }
    }
    (points, skipped)
}

impl DeviceCalib {
    /// Разобрать тексты файлов прибора.
    pub fn from_files(gascalc: &str, points_csv: &str, harg: Option<String>) -> Self {
        let conf = GasConf::parse(gascalc);
        let names = |list: &[usize]| list.iter().map(|&i| GASES[i].to_string()).collect();
        let holds = (0..6)
            .filter(|&i| conf.hold[i] > 0.0)
            .map(|i| GasHold {
                gas: GASES[i].to_string(),
                hold_s: conf.hold[i],
                delta_s: conf.delta[i],
            })
            .collect();
        let (points, skipped) = parse_points(points_csv);
        DeviceCalib {
            error: None,
            holds,
            gases_odd: names(&conf.gases_odd),
            gases_even: names(&conf.gases_even),
            cycle_odd_s: conf.cycle_odd_s,
            cycle_even_s: conf.cycle_even_s,
            points,
            skipped,
            gascalc_text: gascalc.to_string(),
            points_text: points_csv.to_string(),
            harg_text: harg,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const CONF: &str = "# времена в секундах\n\
        #HOLD_TIME=1 2 3 4 5 6 #старое\n\
        HOLD_TIME=101 130 198 1000 1200 2100\n\
        HOLD_TIME_DELTA=12 14 20 150 150 330 \n\
        CYCLE_LENGTH=3000\n\
        CYCLE_LENGTH_2=3000\n\
        GASES=C2H4 C2H6 C2H2\n\
        GASES_2=H2 CO CH4\n";

    fn hold(gas: &str, hold_s: f64, delta_s: f64) -> GasHold {
        GasHold {
            gas: gas.into(),
            hold_s,
            delta_s,
        }
    }

    fn point(gas: &str, area: f64, ppm: f64) -> CalibPoint {
        CalibPoint {
            gas: gas.into(),
            area,
            ppm,
        }
    }

    #[test]
    fn parse_conf() {
        let c = GasConf::parse(CONF);
        assert_eq!(c.hold, [101.0, 130.0, 198.0, 1000.0, 1200.0, 2100.0]);
        assert_eq!(c.delta[5], 330.0);
        assert_eq!((c.gases_odd.clone(), c.gases_even.clone()), (vec![3, 4, 5], vec![0, 1, 2]));
        assert_eq!((c.cycle_odd_s, c.cycle_even_s), (3000, 3000));
        // Неверная строка не применяется; последняя верная побеждает; без _2 — как нечётный.
        let c = GasConf::parse("HOLD_TIME=1 2 3 4 5 6\nHOLD_TIME=1,2,3,4,5,6\nCYCLE_LENGTH=2400\n");
        assert_eq!(c.hold, [1.0, 2.0, 3.0, 4.0, 5.0, 6.0]);
        assert_eq!(c.cycle_even_s, 2400);
        assert_eq!(GasConf::parse("CYCLE_LENGTH=2400.5\n").cycle_odd_s, CYCLE_DEFAULT_S);
        assert_eq!(GasConf::parse("GASES=xx\n").gases_odd, vec![0, 1, 2, 3, 4, 5]);
        assert_eq!(parse_six("1 2 3 4 5"), None);
        assert_eq!(parse_six("1 2 3 4 5 -6"), None);
    }

    #[test]
    fn device_conf_is_valid() {
        let c = GasConf::parse(CONF);
        assert!(check_holds(&c.hold, &c.delta, &c).is_empty());
    }

    #[test]
    fn hold_checks() {
        let c = GasConf::parse(CONF);
        let errs = |h: Vec<GasHold>| {
            let (hd, dl) = merge_holds(&c, &h).unwrap();
            check_holds(&hd, &dl, &c)
        };
        // CO раньше H2 — порядок нарушен.
        assert!(errs(vec![hold("CO", 90.0, 10.0)]).iter().any(|e| e.contains("должно быть больше")));
        // Окно раньше 50 с.
        assert!(errs(vec![hold("H2", 60.0, 20.0)]).iter().any(|e| e.contains("раньше 50 с")));
        // Последнее окно + 60 с за длиной цикла.
        assert!(errs(vec![hold("C2H2", 2800.0, 200.0)]).iter().any(|e| e.contains("запаса")));
        // Анализируемый газ без времени.
        let c0 = GasConf::parse("HOLD_TIME=0 130 198 1000 1200 2100\nHOLD_TIME_DELTA=12 14 20 150 150 330\n");
        assert!(check_holds(&c0.hold, &c0.delta, &c0).iter().any(|e| e.contains("H2 анализируется")));
        assert!(merge_holds(&c, &[hold("Xe", 1.0, 1.0)]).is_err());
        assert!(merge_holds(&c, &[hold("CO", 130.0, 0.0)]).is_err());
    }

    #[test]
    fn gascalc_rewritten_in_place() {
        let mut h = GasConf::parse(CONF).hold;
        h[1] = 140.5;
        let d = GasConf::parse(CONF).delta;
        let out = rewrite_gascalc(CONF, &h, &d);
        assert!(out.contains("HOLD_TIME = 101 140.5 198 1000 1200 2100\n"));
        assert!(out.contains("HOLD_TIME_DELTA = 12 14 20 150 150 330\n"));
        assert!(out.contains("#HOLD_TIME=1 2 3 4 5 6 #старое\n"), "комментарии на месте");
        assert!(out.contains("GASES_2=H2 CO CH4\n"));
        assert_eq!(GasConf::parse(&out).hold, h);
        // Ключей не было — дописываются.
        let out = rewrite_gascalc("CYCLE_LENGTH=3000", &h, &d);
        assert!(out.starts_with("CYCLE_LENGTH=3000\nHOLD_TIME = "));
    }

    #[test]
    fn points_merged_per_gas() {
        let current = "gas,area,ppm\n# эталон 01.10\nCH4,1000000,50\nCO,450000,25\nCO,900000,51\n";
        let m = merge_points(current, &[point("CO", 600000.0, 30.0), point("CO", 300000.0, 15.0)], &[1, 2]);
        assert!(m.errors.is_empty(), "{:?}", m.errors);
        assert_eq!(
            m.text,
            "gas,area,ppm\n# эталон 01.10\nCH4,1000000,50\nCO,300000,15\nCO,600000,30\n"
        );
        assert_eq!(m.summary, ["CO: 2 т."]);
        assert!(m.warnings.is_empty(), "{:?}", m.warnings);
        // Новый файл — с заголовком; анализируемый газ без точек — предупреждение.
        let m = merge_points("", &[point("CO", 450000.0, 25.0)], &[1, 5]);
        assert_eq!(m.text, "gas,area,ppm\nCO,450000,25\n");
        assert!(m.warnings.iter().any(|w| w.starts_with("C2H2")));
        // ppm падает с ростом площади; одинаковые площади; неизвестный газ.
        let bad = merge_points("", &[point("CO", 1e6, 50.0), point("CO", 2e6, 40.0)], &[]);
        assert!(bad.errors.iter().any(|e| e.contains("должен расти")));
        let bad = merge_points("", &[point("CO", 1e6, 50.0), point("CO", 1e6, 60.0)], &[]);
        assert!(bad.errors.iter().any(|e| e.contains("одной площадью")));
        assert!(!merge_points("", &[point("co", 1e6, 5.0)], &[]).errors.is_empty());
    }

    #[test]
    fn upload_plan() {
        let csv = "gas,area,ppm\nCH4,1000000,50\n";
        // Ничего не прислано — ничего не меняется.
        let p = plan_upload(CONF, csv, &[], &[]).unwrap();
        assert_eq!((p.gascalc, p.points), (None, None));
        // Время CO и точка CO — оба файла меняются.
        let p = plan_upload(CONF, csv, &[hold("CO", 140.0, 15.0)], &[point("CO", 4.2e8, 25.0)]).unwrap();
        assert!(p.gascalc.unwrap().contains("HOLD_TIME = 101 140 198 1000 1200 2100"));
        assert_eq!(p.points.unwrap(), "gas,area,ppm\nCH4,1000000,50\nCO,420000000,25\n");
        assert_eq!(p.summary.len(), 2);
        // Ошибка — плана нет.
        assert!(plan_upload(CONF, csv, &[hold("CO", 90.0, 10.0)], &[]).is_err());
    }

    /// Калибровка прибора из его файлов: заданные времена, списки газов, точки и
    /// строки, которые mgaSerial пропустит.
    #[test]
    fn device_calib_from_files() {
        let csv = "gas,area,ppm\n# эталон\nCH4,1000000,50\nCO,450000,25 # старая\nco,1,2\n\
                   CO,450000\nC2H2, 2.5e8 , 12.5\n";
        let d = DeviceCalib::from_files(CONF, csv, None);
        assert_eq!(d.holds.len(), 6);
        let co = &d.holds[1];
        assert_eq!((co.gas.as_str(), co.hold_s, co.delta_s), ("CO", 130.0, 14.0));
        assert_eq!(d.gases_odd, ["C2H4", "C2H6", "C2H2"]);
        assert_eq!(d.gases_even, ["H2", "CO", "CH4"]);
        assert_eq!((d.cycle_odd_s, d.cycle_even_s), (3000, 3000));
        let pts: Vec<(&str, f64, f64)> =
            d.points.iter().map(|p| (p.gas.as_str(), p.area, p.ppm)).collect();
        assert_eq!(pts, [("CH4", 1e6, 50.0), ("C2H2", 2.5e8, 12.5)]);
        assert_eq!(d.skipped, ["CO,450000,25 # старая", "co,1,2", "CO,450000"]);
        assert_eq!(d.points_text, csv);
        // Газ с HOLD_TIME = 0 не задан.
        let d = DeviceCalib::from_files("HOLD_TIME=0 130 0 0 0 0\nHOLD_TIME_DELTA=0 14 0 0 0 0\n", "", None);
        assert_eq!(d.holds.len(), 1);
    }

    #[test]
    fn numbers_for_files() {
        assert_eq!(num(101.0), "101");
        assert_eq!(num(12.5), "12.5");
        assert_eq!(num(0.12 * 130.0), "15.6");
        assert_eq!(num(419_677_252.136_644_5), "419677252.137");
        assert_eq!(num(0.0), "0");
    }
}
