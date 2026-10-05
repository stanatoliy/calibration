//! Компактное хранение отсчётов RDPOLL в ОЗУ агента — без потерь.
//!
//! Отсчёты одного замера (`event_id`) лежат в двух зонах:
//!   • горячая — текущий незакрытый блок: по колонке `Vec<i64>` на поле, запись в конец;
//!   • архив — закрытые блоки до `BLOCK_MS` по `cycle_time`. Блок кодируется колонка
//!     за колонкой: первое значение полное, дальше разность с предыдущим, каждое —
//!     zigzag + varint LEB128; байты блока сжаты deflate. Заголовок (cycle_time первой
//!     и последней строки, число строк) хранится отдельно, несжатым: по нему блоки
//!     выбираются без распаковки.
//!
//! Блок закрывается по времени, при откате `cycle_time` назад и при смене замера
//! (`Track::seal`; новый `event_id` — новый `Track`), так что внутри блока
//! `cycle_time` не убывает. Замеры и выбор параметров — в `aggregator_upgrade.md`.

use std::collections::VecDeque;
use std::io::{Read, Write};
use std::mem::size_of;

use flate2::read::DeflateDecoder;
use flate2::write::DeflateEncoder;
use flate2::Compression;

use crate::sample::Sample;

/// Длина блока по `cycle_time`, мс: сжимается почти как блок 300 с, а распаковывать
/// приходится мельче (≈850 строк, 6–7 КБ varint — доли миллисекунды).
pub const BLOCK_MS: i64 = 60_000;
/// Предохранитель: горячий блок закрывается и по числу строк (если `cycle_time`
/// почему-то стоит на месте). Обычно в блоке 60 с ≈ 850 строк.
const MAX_BLOCK_ROWS: usize = 4096;
/// Сторожевое значение «нет значения» (`None`) в колонках давления и температур.
const NONE: i64 = i64::MIN;

/// Колонки в порядке кодирования. Значения — `i64` (как в `Sample`), поэтому
/// любое пришедшее целое восстанавливается точно; varint от этого не длиннее.
const COLS: usize = 7;
const CT: usize = 0;
const SNS1: usize = 1;
const SNS2: usize = 2;
const PRESSURE: usize = 3;
const SNS1_TEMP: usize = 4;
const SNS2_TEMP: usize = 5;
const COLUMN_TEMP: usize = 6;

/// Температуры храним в тысячных: mgaSerial шлёт 3 знака после точки.
const TEMP_SCALE: f64 = 1000.0;
/// Давление от mgaSerial — целое.
const PRESSURE_SCALE: f64 = 1.0;

// ─────────────────────────── zigzag + varint ───────────────────────────

/// Знаковое → беззнаковое без длинного хвоста у отрицательных: 0,-1,1,-2… → 0,1,2,3…
fn zigzag(v: i64) -> u64 {
    ((v << 1) ^ (v >> 63)) as u64
}

fn unzigzag(u: u64) -> i64 {
    ((u >> 1) as i64) ^ -((u & 1) as i64)
}

/// varint LEB128: по 7 бит, старший бит байта — «дальше есть ещё».
fn put_varint(out: &mut Vec<u8>, mut u: u64) {
    while u >= 0x80 {
        out.push((u as u8) | 0x80);
        u >>= 7;
    }
    out.push(u as u8);
}

fn get_varint(buf: &[u8], pos: &mut usize) -> Option<u64> {
    let (mut u, mut shift) = (0u64, 0);
    loop {
        let b = *buf.get(*pos)?;
        *pos += 1;
        u |= ((b & 0x7f) as u64) << shift;
        if b < 0x80 {
            return Some(u);
        }
        shift += 7;
        if shift > 63 {
            return None;
        }
    }
}

// ─────────────────────────── строка ⇄ колонки ───────────────────────────

/// Число → целое в единицах `1/scale`; None → `NONE`.
fn scaled(v: Option<f64>, scale: f64) -> i64 {
    // `as` насыщает; само `NONE` зарезервировано под None.
    v.map_or(NONE, |x| ((x * scale).round() as i64).max(NONE + 1))
}

fn unscaled(v: i64, scale: f64) -> Option<f64> {
    (v != NONE).then(|| v as f64 / scale)
}

fn to_cols(s: &Sample) -> [i64; COLS] {
    let mut c = [0; COLS];
    c[CT] = s.cycle_time;
    c[SNS1] = s.sns1;
    c[SNS2] = s.sns2;
    c[PRESSURE] = scaled(s.pressure, PRESSURE_SCALE);
    c[SNS1_TEMP] = scaled(s.sns1_temp, TEMP_SCALE);
    c[SNS2_TEMP] = scaled(s.sns2_temp, TEMP_SCALE);
    c[COLUMN_TEMP] = scaled(s.column_temp, TEMP_SCALE);
    c
}

fn from_cols(event_id: i64, c: [i64; COLS]) -> Sample {
    Sample {
        event_id,
        cycle_time: c[CT],
        sns1: c[SNS1],
        sns2: c[SNS2],
        sns1_temp: unscaled(c[SNS1_TEMP], TEMP_SCALE),
        sns2_temp: unscaled(c[SNS2_TEMP], TEMP_SCALE),
        column_temp: unscaled(c[COLUMN_TEMP], TEMP_SCALE),
        pressure: unscaled(c[PRESSURE], PRESSURE_SCALE),
        // Чётность — свойство цикла, в колонках не хранится.
        cycle_parity: None,
    }
}

// ─────────────────────────── кодирование блока ───────────────────────────

/// Колонки → разности + zigzag-varint, колонка за колонкой → deflate.
fn encode(cols: &[Vec<i64>; COLS]) -> Box<[u8]> {
    let mut raw = Vec::with_capacity(cols[CT].len() * COLS * 2);
    for col in cols {
        // Разности в i64 с переносом: восстановление точное при любых значениях.
        let mut prev = 0i64;
        for &v in col {
            put_varint(&mut raw, zigzag(v.wrapping_sub(prev)));
            prev = v;
        }
    }
    let mut enc = DeflateEncoder::new(Vec::new(), Compression::default());
    // Запись в Vec не отказывает.
    let _ = enc.write_all(&raw);
    enc.finish().unwrap_or_default().into_boxed_slice()
}

/// Обратно к колонкам. None — блок испорчен (не тот размер, лишние байты).
fn decode(data: &[u8], rows: usize) -> Option<[Vec<i64>; COLS]> {
    let mut raw = Vec::new();
    DeflateDecoder::new(data).read_to_end(&mut raw).ok()?;
    // Каждое значение — хотя бы байт: не верим `rows` больше, чем есть данных
    // (кусок приходит и по сети — не выделять память под заведомую чушь).
    if rows.checked_mul(COLS)? > raw.len() {
        return None;
    }
    let mut pos = 0;
    let mut cols: [Vec<i64>; COLS] = Default::default();
    for col in cols.iter_mut() {
        col.reserve_exact(rows);
        let mut prev = 0i64;
        for _ in 0..rows {
            prev = prev.wrapping_add(unzigzag(get_varint(&raw, &mut pos)?));
            col.push(prev);
        }
    }
    (pos == raw.len()).then_some(cols)
}

/// Закрытый блок архива: заголовок несжатым + сжатые колонки.
struct Block {
    ct_first: i64,
    ct_last: i64,
    rows: u32,
    data: Box<[u8]>,
}

// ─────────────────────────── замер целиком ───────────────────────────

/// Отсчёты одного замера: архив закрытых блоков + горячий блок.
/// Строки нумеруются сквозь весь замер с нуля (с учётом выброшенных `trim`).
pub struct Track {
    event_id: i64,
    /// Архив: закрытые блоки, старые первыми.
    blocks: VecDeque<Block>,
    /// Строк в архиве (сумма `rows` блоков).
    archived: u64,
    /// Горячий блок: по колонке на поле.
    hot: [Vec<i64>; COLS],
    /// Сколько строк выброшено с начала предохранителем `trim`.
    dropped: u64,
}

impl Track {
    pub fn new(event_id: i64) -> Self {
        Self {
            event_id,
            blocks: VecDeque::new(),
            archived: 0,
            hot: Default::default(),
            dropped: 0,
        }
    }

    /// Строк в хранилище сейчас (архив + горячий блок).
    pub fn len(&self) -> u64 {
        self.archived + self.hot[CT].len() as u64
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Сквозной номер следующей строки (выброшенные `trim` + хранимые): с него
    /// продолжают тот, кто уже получил всё накопленное (`pack` / `rows_from`).
    pub fn total(&self) -> u64 {
        self.dropped + self.len()
    }

    /// Добавить отсчёт в горячий блок (`event_id` отсчёта должен совпадать с замером).
    /// Перед этим горячий блок закрывается, если отсчёт в него не годится: блок
    /// дорос до `BLOCK_MS`, `cycle_time` откатился назад или сработал предохранитель.
    pub fn push(&mut self, s: &Sample) {
        let row = to_cols(s);
        let hot_ct = &self.hot[CT];
        let close = match (hot_ct.first(), hot_ct.last()) {
            (Some(&first), Some(&last)) => {
                row[CT].saturating_sub(first) >= BLOCK_MS
                    || row[CT] < last
                    || hot_ct.len() >= MAX_BLOCK_ROWS
            }
            _ => false,
        };
        if close {
            self.seal();
        }
        for (col, v) in self.hot.iter_mut().zip(row) {
            col.push(v);
        }
    }

    /// Закрыть горячий блок — закодировать его в архив (пустой — ничего не делает).
    /// Вызывается и при смене замера: дальше в этот `Track` никто не пишет.
    pub fn seal(&mut self) {
        let rows = self.hot[CT].len();
        if rows == 0 {
            return;
        }
        let hot = std::mem::take(&mut self.hot);
        self.blocks.push_back(Block {
            ct_first: hot[CT][0],
            ct_last: hot[CT][rows - 1],
            rows: rows as u32,
            data: encode(&hot),
        });
        self.archived += rows as u64;
    }

    /// Предохранитель по размеру: выкинуть самые старые блоки, пока строк больше `max_rows`.
    pub fn trim(&mut self, max_rows: u64) {
        while self.len() > max_rows {
            let Some(b) = self.blocks.pop_front() else {
                break;
            };
            self.archived -= u64::from(b.rows);
            self.dropped += u64::from(b.rows);
        }
    }

    /// Строки с номером ≥ `from` (сквозная нумерация). Распаковываются только блоки,
    /// где такие строки есть; хвост из горячего блока — без распаковки.
    pub fn rows_from(&self, from: u64) -> Vec<Sample> {
        let mut skip = from.saturating_sub(self.dropped);
        let mut out = Vec::new();
        for b in &self.blocks {
            let rows = u64::from(b.rows);
            if skip >= rows {
                skip -= rows;
                continue;
            }
            out.extend(self.decode_block(b).into_iter().skip(skip as usize));
            skip = 0;
        }
        out.extend((skip as usize..self.hot[CT].len()).map(|i| self.hot_row(i)));
        out
    }

    /// Все строки замера по порядку.
    pub fn all(&self) -> Vec<Sample> {
        self.rows_from(0)
    }

    /// Строки с `cycle_time` в `[from, to]`: блоки выбираются по заголовкам,
    /// распаковываются только пересекающиеся с диапазоном.
    pub fn range(&self, from: i64, to: i64) -> Vec<Sample> {
        let inside = |s: &Sample| (from..=to).contains(&s.cycle_time);
        let mut out = Vec::new();
        for b in self.blocks.iter().filter(|b| b.ct_last >= from && b.ct_first <= to) {
            out.extend(self.decode_block(b).into_iter().filter(|s| inside(s)));
        }
        out.extend((0..self.hot[CT].len()).map(|i| self.hot_row(i)).filter(|s| inside(s)));
        out
    }

    /// Оценка занятой памяти, байт: сжатые блоки с заголовками + горячий блок.
    pub fn bytes(&self) -> usize {
        let blocks: usize = self
            .blocks
            .iter()
            .map(|b| size_of::<Block>() + b.data.len())
            .sum();
        let hot: usize = self.hot.iter().map(|c| c.capacity() * size_of::<i64>()).sum();
        size_of::<Self>() + blocks + hot
    }

    /// Весь замер одним куском, сжатым перед отправкой клиенту: все строки (архив +
    /// горячий блок) — колонки, разности + zigzag-varint, deflate. Возвращает число
    /// строк и сжатые байты; обратно — `unpack`. Блоки распаковываются прямо в
    /// колонки, без промежуточных `Sample`.
    pub fn pack(&self) -> (usize, Box<[u8]>) {
        let mut cols: [Vec<i64>; COLS] = Default::default();
        for b in &self.blocks {
            if let Some(bc) = self.block_cols(b) {
                for (c, v) in cols.iter_mut().zip(bc) {
                    c.extend(v);
                }
            }
        }
        for (c, h) in cols.iter_mut().zip(&self.hot) {
            c.extend_from_slice(h);
        }
        (cols[CT].len(), encode(&cols))
    }

    fn hot_row(&self, i: usize) -> Sample {
        from_cols(self.event_id, std::array::from_fn(|c| self.hot[c][i]))
    }

    fn decode_block(&self, b: &Block) -> Vec<Sample> {
        self.block_cols(b)
            .map(|cols| rows_of(self.event_id, &cols))
            .unwrap_or_default()
    }

    fn block_cols(&self, b: &Block) -> Option<[Vec<i64>; COLS]> {
        let cols = decode(&b.data, b.rows as usize);
        if cols.is_none() {
            // Не должно случаться: блоки пишем сами.
            eprintln!(
                "compact: испорчен блок замера {} (cycle_time {}..{})",
                self.event_id, b.ct_first, b.ct_last
            );
        }
        cols
    }
}

/// Колонки → строки замера `event_id`.
fn rows_of(event_id: i64, cols: &[Vec<i64>; COLS]) -> Vec<Sample> {
    (0..cols[CT].len())
        .map(|i| from_cols(event_id, std::array::from_fn(|c| cols[c][i])))
        .collect()
}

/// Распаковать замер из `Track::pack` (на стороне клиента). None — данные испорчены.
pub fn unpack(event_id: i64, rows: usize, data: &[u8]) -> Option<Vec<Sample>> {
    decode(data, rows).map(|cols| rows_of(event_id, &cols))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Отсчёт; температуры — `[sns1_temp, sns2_temp, column_temp]`.
    fn s(event_id: i64, ct: i64, sns1: i64, sns2: i64, p: Option<f64>, t: [Option<f64>; 3]) -> Sample {
        Sample {
            event_id,
            cycle_time: ct,
            sns1,
            sns2,
            sns1_temp: t[0],
            sns2_temp: t[1],
            column_temp: t[2],
            pressure: p,
            cycle_parity: None,
        }
    }

    /// Ряд «как от прибора»: шаг ~70 мс, сигналы — случайное блуждание.
    fn realistic(event_id: i64, n: usize) -> Vec<Sample> {
        let mut x: u64 = 1;
        let mut rnd = |m: i64| {
            x = x.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
            ((x >> 33) as i64).rem_euclid(2 * m + 1) - m
        };
        let (mut ct, mut a, mut b, mut p) = (0i64, 1_453_827i64, -2_047_986i64, 266_431i64);
        (0..n)
            .map(|i| {
                ct += 70 + rnd(3);
                a += rnd(50);
                b += rnd(50);
                p += rnd(3);
                // Ровно 3 знака, как у прибора (375.000, 375.010, …).
                let t = (375_000 + (i / 500) as i64 * 10) as f64 / 1000.0;
                s(event_id, ct, a, b, Some(p as f64), [Some(360.02), Some(t), Some(16.0)])
            })
            .collect()
    }

    /// Круговой путь блока: null-температуры и давление, отрицательные и крайние
    /// значения, температуры с тремя знаками.
    #[test]
    fn block_roundtrip() {
        let rows = vec![
            s(213, 0, 0, 0, None, [None, None, None]),
            s(213, 70, -1, -2_047_986, Some(266_431.0), [Some(360.02), None, Some(16.0)]),
            s(213, 140, 1_453_827, 2_100_000, Some(-5.0), [None, Some(375.03), Some(16.001)]),
            s(213, 140, i64::MAX, i64::MIN, Some(0.0), [Some(-1.5), Some(-12.345), None]),
            s(213, 210, i64::MIN, i64::MAX, None, [Some(360.025), Some(0.001), Some(-0.5)]),
            s(213, 280, 0, -1, Some(266_432.0), [Some(360.02), Some(374.99), Some(16.0)]),
        ];
        let mut t = Track::new(213);
        for r in &rows {
            t.push(r);
        }
        assert_eq!(t.all(), rows, "из горячего блока");
        t.seal();
        assert_eq!(t.blocks.len(), 1);
        assert_eq!(t.hot[CT].len(), 0);
        assert_eq!(t.all(), rows, "из архива");
    }

    #[test]
    fn empty_and_single_row_block() {
        let empty: [Vec<i64>; COLS] = Default::default();
        assert_eq!(decode(&encode(&empty), 0), Some(Default::default()));

        let mut t = Track::new(7);
        t.seal(); // пустой горячий блок — архив не меняется
        assert!(t.is_empty() && t.blocks.is_empty());
        let one = s(7, 123, -4, 5, Some(1.0), [Some(360.02), Some(375.0), None]);
        t.push(&one);
        t.seal();
        assert_eq!(t.blocks.len(), 1);
        assert_eq!(t.all(), vec![one]);
    }

    /// Блоки закрываются по BLOCK_MS и при сбросе cycle_time; внутри блока он не убывает.
    #[test]
    fn blocks_close_by_time_and_on_cycle_time_reset() {
        let mut rows = realistic(213, 2200); // ≈154 с
        let mut reset = realistic(213, 300); // cycle_time снова с нуля
        rows.append(&mut reset);
        let mut t = Track::new(213);
        for r in &rows {
            t.push(r);
        }
        t.seal();
        assert_eq!(t.all(), rows);
        // 154 с по 60 с → 3 блока, после сброса — ещё один.
        assert_eq!(t.blocks.len(), 4);
        for b in &t.blocks {
            assert!(b.ct_last - b.ct_first < BLOCK_MS);
        }
        assert!(t.blocks[3].ct_first < t.blocks[2].ct_last);
    }

    /// Смена event_id: прежний замер закрывается, новый идёт в свой Track с нового блока.
    #[test]
    fn event_change_starts_new_block() {
        let a_rows = realistic(213, 500);
        let b_rows = realistic(214, 400); // cycle_time снова с нуля
        let mut a = Track::new(213);
        for r in &a_rows {
            a.push(r);
        }
        a.seal();
        let mut b = Track::new(214);
        for r in &b_rows {
            b.push(r);
        }
        assert_eq!(a.hot[CT].len(), 0);
        assert_eq!(a.all(), a_rows);
        assert_eq!(b.all(), b_rows);
        assert!(b.all().iter().all(|r| r.event_id == 214));
    }

    /// Выборка по номеру строки и по диапазону cycle_time, предохранитель trim.
    #[test]
    fn rows_from_range_and_trim() {
        let rows = realistic(213, 2000);
        let mut t = Track::new(213);
        for r in &rows {
            t.push(r);
        }
        let first_block = t.blocks[0].rows as usize;
        for from in [0, 5, first_block - 1, first_block, first_block + 1, 1999, 2000, 5000] {
            assert_eq!(t.rows_from(from as u64), rows[from.min(2000)..], "from={from}");
        }

        let (lo, hi) = (rows[300].cycle_time, rows[1500].cycle_time);
        assert_eq!(t.range(lo, hi), rows[300..=1500]);
        assert!(t.range(-10, -1).is_empty());

        // Выбрасываем старые блоки: сквозные номера строк сохраняются.
        t.trim(1500);
        assert!(t.len() <= 1500);
        let dropped = 2000 - t.len() as usize;
        assert_eq!(t.dropped as usize, dropped);
        assert_eq!(t.all(), rows[dropped..]);
        assert_eq!(t.rows_from(1990), rows[1990..]);
        // total — номер следующей строки: дальше этого пока ничего нет.
        assert_eq!(t.total(), 2000);
        assert!(t.rows_from(t.total()).is_empty());
    }

    /// Весь замер одним сжатым куском (как его отправляет агент): архив + горячий
    /// блок восстанавливаются точно; пустой замер; испорченные данные — None.
    #[test]
    fn pack_unpack_whole_measurement() {
        let rows = realistic(213, 2000); // 2 закрытых блока + горячий
        let mut t = Track::new(213);
        for r in &rows {
            t.push(r);
        }
        assert!(!t.blocks.is_empty() && !t.hot[CT].is_empty());
        let (n, data) = t.pack();
        assert_eq!(n, rows.len());
        assert_eq!(unpack(213, n, &data), Some(rows));
        // Один кусок сжат не хуже архива по блокам.
        assert!(data.len() <= t.bytes());

        let (n0, empty) = Track::new(5).pack();
        assert_eq!(n0, 0);
        assert_eq!(unpack(5, 0, &empty), Some(Vec::new()));

        assert_eq!(unpack(213, n, &data[..data.len() / 2]), None);
        assert_eq!(unpack(213, n + 1, &data), None);
        assert_eq!(unpack(213, usize::MAX, &data), None);
    }

    /// Порядок экономии: на правдоподобных данных — единицы байт на строку
    /// (в ОЗУ до перевода `Sample` занимал 80 Б).
    #[test]
    fn compact_size() {
        let rows = realistic(213, 42_000); // цикл ≈ 3000 с
        let mut t = Track::new(213);
        for r in &rows {
            t.push(r);
        }
        t.seal();
        let per_row = t.bytes() as f64 / rows.len() as f64;
        assert!(per_row < 12.0, "{per_row:.2} Б/строку");
    }
}
