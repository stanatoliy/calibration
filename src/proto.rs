//! Протокол poll_agent ⇄ harg-monitor поверх TCP (порт 3491).
//!
//! Построчный JSON. На одном соединении смешаны два потока, клиент различает их
//! по полям:
//!   • «сырые» Sample-строки (есть `event_id`+`cycle_time`, нет `resp`) —
//!     автопересылка новых точек текущего замера, как у mgaSerial (без запроса);
//!   • Response-строки (есть `resp`) — ответы на запросы.
//!
//! Начало сеанса: клиент сразу шлёт `Init`, агент отвечает списком событий и
//! всем, что уже накоплено по текущему замеру, — одной сжатой пачкой. Живой
//! поток начинается ровно с точки после пачки (без пропусков и повторов); до
//! `Init` агент живые точки не шлёт.
//!
//! Сжатие: направление агент → клиент — один поток zlib (RFC 1950) на всё
//! соединение, после каждой порции агент делает sync flush, так что клиент
//! распаковывает её сразу. Внутри — тот же построчный JSON. Запросы клиент → агент
//! короткие и идут без сжатия. Замеры в ответах (`Init`, `Get`) вдобавок сжимаются
//! целиком ещё до отправки (`Packed`, формат `compact::Track::pack`).

use std::io::{self, Write};

use flate2::write::ZlibEncoder;
use flate2::{Compression, Decompress, FlushDecompress, Status};
use serde::{Deserialize, Serialize};

use crate::analysis::Analysis;
use crate::calib::{CalibPoint, DeviceCalib, GasHold};
use crate::compact;
use crate::sample::Sample;

/// Сжатие исходящего потока агента (один на соединение; `flush()` — sync flush).
pub fn link_writer<W: Write>(w: W) -> ZlibEncoder<W> {
    ZlibEncoder::new(w, Compression::default())
}

/// Распаковка входящего потока клиента (одна на соединение): сырые байты из
/// сокета → всё, что из них уже распаковывается. Свой цикл вместо
/// `read::ZlibDecoder`: тот может придержать хвост порции, пока из сокета не
/// придут следующие байты, а здесь порция отдаётся целиком сразу.
pub struct LinkInflater {
    z: Decompress,
}

impl Default for LinkInflater {
    fn default() -> Self {
        Self {
            z: Decompress::new(true),
        }
    }
}

impl LinkInflater {
    /// Распаковать `input`, результат дописать в `dst`. Ошибка — поток испорчен
    /// (переподключиться: новое соединение — новый `LinkInflater`).
    pub fn push(&mut self, mut input: &[u8], dst: &mut Vec<u8>) -> io::Result<()> {
        loop {
            dst.reserve(32 * 1024);
            let (in0, out0) = (self.z.total_in(), self.z.total_out());
            let status = self
                .z
                .decompress_vec(input, dst, FlushDecompress::None)
                .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
            let consumed = (self.z.total_in() - in0) as usize;
            let produced = (self.z.total_out() - out0) as usize;
            input = &input[consumed..];
            if status == Status::StreamEnd {
                return Ok(()); // агент поток не завершает; после конца — нечего читать
            }
            if consumed == 0 && produced == 0 {
                // Вход кончился и внутри ничего не осталось.
                return if input.is_empty() {
                    Ok(())
                } else {
                    Err(io::Error::new(io::ErrorKind::InvalidData, "поток zlib не продвигается"))
                };
            }
        }
    }
}

/// Запрос клиента к агенту.
#[derive(Deserialize, Serialize, Clone, Debug)]
#[serde(tag = "req", rename_all = "snake_case")]
pub enum Request {
    /// Первый запрос после подключения: список событий + всё накопленное по
    /// текущему замеру (`Response::Init`); после него идёт живой поток.
    Init,
    /// Список доступных событий (ОЗУ агента + последние из БД).
    Events,
    /// Прислать весь замер одним сжатым куском (`Response::Packed`).
    Get { event_id: i64 },
    /// Прислать анализ хроматограммы цикла из mgaplot2.db (mgaSerial с `--debug`).
    Analysis { event_id: i64 },
    /// Команда RELOAD mgaSerial: перечитать gascalc.conf, calib_points.csv и
    /// calib_points_harg.csv без перезапуска (`Response::Reload`).
    Reload,
    /// Длины циклов из gascalc.conf прибора (`Response::Config`).
    Config,
    /// Загрузить калибровку в прибор: агент вписывает времена выхода в gascalc.conf и
    /// точки в calib_points.csv (газы, которых нет, — как были), шлёт RELOAD и отвечает
    /// `Response::Calib`.
    UploadCalib {
        holds: Vec<GasHold>,
        points: Vec<CalibPoint>,
    },
    /// Прочитать калибровку, которая сейчас в приборе: gascalc.conf, calib_points.csv,
    /// calib_points_harg.csv (`Response::DeviceCalib`).
    DownloadCalib,
}

/// Ответ агента на запрос.
#[derive(Deserialize, Serialize, Clone, Debug)]
#[serde(tag = "resp", rename_all = "snake_case")]
pub enum Response {
    /// Ответ на Init. `key` — ключ прибора (`mgakey`): по нему монитор хранит
    /// данные и последний IP прибора; `host` — имя хоста агента. `live` — текущий
    /// замер, если он идёт: всё, что накоплено к моменту ответа, одной сжатой пачкой.
    Init {
        #[serde(default)]
        key: String,
        #[serde(default)]
        host: String,
        events: Vec<EventMeta>,
        live: Option<Packed>,
    },
    Events {
        events: Vec<EventMeta>,
    },
    /// Ответ на Get: весь замер одним сжатым куском.
    Packed(Packed),
    /// Ответ на Analysis: базовая, пики и сырой сигнал цикла (или почему их нет).
    Analysis(Box<Analysis>),
    /// Ответ на Reload: ответ mgaSerial как есть (`ok`, `message`) или, если
    /// команда не дошла, причина от агента (`ok: false`).
    Reload { ok: bool, message: String },
    /// Ответ на Config: длины циклов из gascalc.conf.
    Config(CycleLengths),
    /// Шаг загрузки калибровки (до итогового `Calib`): действие, его состояние и текст —
    /// монитор показывает строкой «действие: процесс/результат»; шаг с тем же
    /// действием заменяет прежний (идёт -> готово).
    CalibStep {
        action: String,
        state: StepState,
        text: String,
    },
    /// Ответ на UploadCalib: применено ли (ответ mgaSerial) и что сделано или почему нет.
    Calib { ok: bool, message: String },
    /// Ответ на DownloadCalib: калибровка прибора — разобранная и файлы как есть.
    DeviceCalib(Box<DeviceCalib>),
}

/// Замер, сжатый перед отправкой: `rows` строк, `data` — hex от
/// `compact::Track::pack` (колонки, разности + zigzag-varint, deflate).
/// Пустой замер — `rows: 0`, причина — в `note`.
#[derive(Deserialize, Serialize, Clone, Debug)]
pub struct Packed {
    pub event_id: i64,
    pub rows: usize,
    pub data: String,
    /// Пояснение агента для оператора, почему замер пуст (ошибка чтения
    /// mgaplot2.db, какие параметры там нашлись и т.п.).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
    /// Архивный замер — из какой таблицы mgaplot2.db (`db::SRC_SENSORS` — полные
    /// данные, `db::SRC_PLOT` — сокращённые: без sns1/sns1_temp). None — живой.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub table: Option<String>,
    /// Чётность цикла (`db::PARITY_*`); None — неизвестна.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parity: Option<String>,
}

impl Packed {
    /// Упаковать результат `Track::pack` для отправки.
    pub fn new(event_id: i64, (rows, bytes): (usize, Box<[u8]>)) -> Self {
        Self {
            event_id,
            rows,
            data: to_hex(&bytes),
            note: None,
            table: None,
            parity: None,
        }
    }

    /// Строки замера. None — данные испорчены.
    pub fn unpack(&self) -> Option<Vec<Sample>> {
        from_hex(&self.data).and_then(|d| compact::unpack(self.event_id, self.rows, &d))
    }
}

/// Двоичное → hex для JSON. На проводе не дороже base64: канал и так сжат zlib,
/// и после него hex-символ занимает те же 4 бита.
pub fn to_hex(data: &[u8]) -> String {
    const DIGITS: &[u8; 16] = b"0123456789abcdef";
    let mut s = String::with_capacity(data.len() * 2);
    for &b in data {
        s.push(DIGITS[(b >> 4) as usize] as char);
        s.push(DIGITS[(b & 0x0f) as usize] as char);
    }
    s
}

/// hex → двоичное. None — нечётная длина или не hex-символ.
pub fn from_hex(s: &str) -> Option<Vec<u8>> {
    fn nibble(c: u8) -> Option<u8> {
        match c {
            b'0'..=b'9' => Some(c - b'0'),
            b'a'..=b'f' => Some(c - b'a' + 10),
            b'A'..=b'F' => Some(c - b'A' + 10),
            _ => None,
        }
    }
    let b = s.as_bytes();
    if b.len() % 2 != 0 {
        return None;
    }
    b.chunks(2)
        .map(|p| Some((nibble(p[0])? << 4) | nibble(p[1])?))
        .collect()
}

/// Состояние шага загрузки калибровки.
#[derive(Deserialize, Serialize, Clone, Copy, Debug, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum StepState {
    /// Идёт.
    Running,
    /// Сделано.
    Ok,
    /// Не получилось.
    Failed,
}

/// Длины циклов прибора из gascalc.conf, секунды (как в файле): дальше этого времени
/// цикл принудительно завершается — графики дальше рисовать незачем.
#[derive(Deserialize, Serialize, Clone, Debug, Default, PartialEq)]
pub struct CycleLengths {
    /// Нечётный цикл — `CYCLE_LENGTH`.
    pub odd_s: Option<f64>,
    /// Чётный цикл — `CYCLE_LENGTH_2` (не задан — `CYCLE_LENGTH`, как в mgaSerial).
    pub even_s: Option<f64>,
    /// Почему не прочитано (нет файла и т.п.); None — прочитано.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

impl CycleLengths {
    /// Разобрать текст gascalc.conf: строки `KEY=VALUE`, `#` — комментарий.
    pub fn parse(text: &str) -> Self {
        let mut odd = None;
        let mut even = None;
        for line in text.lines() {
            let line = line.split('#').next().unwrap_or("").trim();
            let Some((key, value)) = line.split_once('=') else {
                continue;
            };
            let value = value.trim().parse::<f64>().ok().filter(|v| *v > 0.0);
            match key.trim() {
                "CYCLE_LENGTH" => odd = value,
                "CYCLE_LENGTH_2" => even = value,
                _ => {}
            }
        }
        Self {
            odd_s: odd,
            even_s: even.or(odd),
            error: None,
        }
    }

    /// Длина цикла данной чётности (`"odd"` / `"even"`), мс; чётность неизвестна —
    /// большая из двух. None — не задана.
    pub fn limit_ms(&self, parity: Option<&str>) -> Option<f64> {
        let s = match parity {
            Some("odd") => self.odd_s,
            Some("even") => self.even_s,
            _ => match (self.odd_s, self.even_s) {
                (Some(a), Some(b)) => Some(a.max(b)),
                (a, b) => a.or(b),
            },
        };
        s.map(|s| s * 1000.0)
    }
}

/// Ответ mgaSerial на команду — отдельная JSON-строка в потоке телеметрии 3490,
/// например `{"reply":"RELOAD","ok":true,"message":"применено: …"}`. От строк
/// телеметрии отличается полем `reply`.
#[derive(Deserialize, Serialize, Clone, Debug, PartialEq)]
pub struct MgaReply {
    /// На какую команду ответ.
    pub reply: String,
    /// true — применено; false — не применено (причина в `message`).
    pub ok: bool,
    #[serde(default)]
    pub message: String,
}

impl MgaReply {
    /// Строка потока 3490 как ответ на команду; None — это не ответ (телеметрия).
    pub fn parse(line: &str) -> Option<Self> {
        if !line.contains("\"reply\"") {
            return None;
        }
        serde_json::from_str(line).ok()
    }
}

/// Метаданные события для списка.
#[derive(Deserialize, Serialize, Clone, Debug)]
pub struct EventMeta {
    pub event_id: i64,
    /// Время начала, местное «ГГГГ-ММ-ДД ЧЧ:ММ» (для БД — `ts` из UTC в местное;
    /// монитор показывает до минут, `timefmt::minutes`).
    pub time: String,
    /// "ram" — в памяти агента, "db" — только в БД.
    pub origin: String,
    /// Чётность цикла: `db::PARITY_ODD` / `db::PARITY_EVEN`; None — неизвестна.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parity: Option<String>,
}

/// Одна точка замера — строка БД calibration (harg-monitor).
#[derive(Deserialize, Serialize, Clone, Debug, PartialEq)]
pub struct ChunkPoint {
    pub cycle_time: i64,
    pub sns1: i64,
    pub sns2: i64,
    pub sns2_temp: Option<f64>,
    pub column_temp: Option<f64>,
    pub pressure: Option<f64>,
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Каждая порция агента (sync flush) распаковывается целиком, как только
    /// клиент получил её байты, — даже если они приходят по несколько штук.
    #[test]
    fn link_portion_available_on_arrival() {
        let lines: Vec<String> = (0..400)
            .map(|i| format!(r#"{{"event_id":213,"cycle_time":{},"sns2":-2047986}}"#, i * 70))
            .collect();
        let mut w = link_writer(Vec::new());
        // Граница порции в сжатом потоке → сколько строк к ней должно быть готово.
        let mut marks = Vec::new();
        for (k, portion) in lines.chunks(50).enumerate() {
            for l in portion {
                w.write_all(l.as_bytes()).unwrap();
                w.write_all(b"\n").unwrap();
            }
            w.flush().unwrap();
            marks.push((w.get_ref().len(), (k + 1) * 50));
        }
        let data = w.get_ref().clone(); // поток не завершён — как живое соединение

        let mut inf = LinkInflater::default();
        let mut out = Vec::new();
        let mut pos = 0;
        for (end, ready) in marks {
            while pos < end {
                let n = 5.min(end - pos);
                inf.push(&data[pos..pos + n], &mut out).unwrap();
                pos += n;
            }
            let text = String::from_utf8(out.clone()).unwrap();
            let got: Vec<&str> = text.lines().collect();
            assert_eq!(got, lines[..ready], "порция до строки {ready}");
        }
    }

    #[test]
    fn hex_roundtrip() {
        let data: Vec<u8> = (0..=255).collect();
        assert_eq!(from_hex(&to_hex(&data)), Some(data));
        assert_eq!(from_hex("0aFf"), Some(vec![0x0a, 0xff]));
        assert_eq!(from_hex("abc"), None);
        assert_eq!(from_hex("zz"), None);
    }

    fn measurement(event_id: i64, n: i64) -> (Vec<Sample>, crate::compact::Track) {
        let rows: Vec<Sample> = (0..n)
            .map(|i| Sample {
                event_id,
                cycle_time: i * 70,
                sns1: 1_453_827 - i,
                sns2: -2_047_986 + (i % 7) * 3,
                sns1_temp: Some(360.02),
                sns2_temp: (i > 5).then_some(375.03),
                column_temp: Some(16.0),
                pressure: Some(266_431.0),
                cycle_parity: None,
            })
            .collect();
        let mut t = crate::compact::Track::new(event_id);
        for r in &rows {
            t.push(r);
        }
        (rows, t)
    }

    /// Путь замера по запросу Get: агент сжимает его целиком (`pack`), JSON-ответ,
    /// клиент распаковывает — строки совпадают точно.
    #[test]
    fn packed_response_roundtrip() {
        let (rows, t) = measurement(213, 3000);
        let line = serde_json::to_string(&Response::Packed(Packed::new(213, t.pack()))).unwrap();
        let Ok(Response::Packed(p)) = serde_json::from_str::<Response>(&line) else {
            panic!("не разобрался ответ: {line}");
        };
        assert_eq!(p.unpack(), Some(rows));
        assert!(line.starts_with(r#"{"resp":"packed","#), "{}", &line[..40]);
    }

    /// Init: список событий + накопленное по текущему замеру; без текущего — live: null.
    #[test]
    fn init_response_roundtrip() {
        let (rows, t) = measurement(214, 500);
        let events = vec![EventMeta {
            event_id: 214,
            time: "12:00:00".into(),
            origin: "ram".into(),
            parity: Some(crate::db::PARITY_EVEN.into()),
        }];
        let line = serde_json::to_string(&Response::Init {
            key: "7KQ2M9XH4TB0WRZE".into(),
            host: "mga-1".into(),
            events,
            live: Some({
                let mut p = Packed::new(214, t.pack());
                p.parity = Some(crate::db::PARITY_ODD.into());
                p
            }),
        })
        .unwrap();
        let Ok(Response::Init {
            key,
            host,
            events,
            live: Some(p),
        }) = serde_json::from_str::<Response>(&line)
        else {
            panic!("не разобрался ответ: {line}");
        };
        assert_eq!((key.as_str(), host.as_str()), ("7KQ2M9XH4TB0WRZE", "mga-1"));
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].parity.as_deref(), Some("even"), "чётность в списке");
        assert_eq!(p.event_id, 214);
        assert_eq!(p.parity.as_deref(), Some("odd"), "чётность замера");
        assert_eq!(p.unpack(), Some(rows));

        let idle = serde_json::to_string(&Response::Init {
            key: "K".into(),
            host: String::new(),
            events: Vec::new(),
            live: None,
        })
        .unwrap();
        assert!(matches!(
            serde_json::from_str::<Response>(&idle),
            Ok(Response::Init { live: None, .. })
        ));
        assert_eq!(
            serde_json::to_string(&Request::Init).unwrap(),
            r#"{"req":"init"}"#
        );
    }

    /// Анализ цикла: запрос и ответ (в т.ч. «анализа нет») проходят через JSON.
    #[test]
    fn analysis_roundtrip() {
        use crate::analysis::{Analysis, AnalysisStatus};
        assert_eq!(
            serde_json::to_string(&Request::Analysis { event_id: 213 }).unwrap(),
            r#"{"req":"analysis","event_id":213}"#
        );
        let a = Analysis {
            event_id: 213,
            status: AnalysisStatus::NoRun,
            raw: vec![[0.0, 5.0], [148.0, 6.0]],
            ..Default::default()
        };
        let line = serde_json::to_string(&Response::Analysis(Box::new(a.clone()))).unwrap();
        assert!(line.starts_with(r#"{"resp":"analysis","#), "{line}");
        let Ok(Response::Analysis(back)) = serde_json::from_str::<Response>(&line) else {
            panic!("не разобрался ответ: {line}");
        };
        assert_eq!(*back, a);
    }

    /// RELOAD: запрос и ответ — через JSON; строка ответа mgaSerial отличается от
    /// телеметрии полем reply.
    #[test]
    fn reload_roundtrip() {
        assert_eq!(serde_json::to_string(&Request::Reload).unwrap(), r#"{"req":"reload"}"#);
        let resp = Response::Reload {
            ok: false,
            message: "в gascalc.conf нет HOLD_TIME".into(),
        };
        let line = serde_json::to_string(&resp).unwrap();
        assert!(line.starts_with(r#"{"resp":"reload","#), "{line}");
        let Ok(Response::Reload { ok, message }) = serde_json::from_str::<Response>(&line) else {
            panic!("не разобрался ответ: {line}");
        };
        assert!(!ok);
        assert_eq!(message, "в gascalc.conf нет HOLD_TIME");

        let r = MgaReply::parse(r#"{"reply":"RELOAD","ok":true,"message":"применено: HOLD_TIME=[1] мс"}"#)
            .unwrap();
        assert_eq!((r.reply.as_str(), r.ok), ("RELOAD", true));
        assert_eq!(MgaReply::parse(r#"{"event_id":7,"cycle_time":100,"sns2":5}"#), None);
        assert_eq!(MgaReply::parse("мусор"), None);
    }

    /// gascalc.conf: CYCLE_LENGTH — нечётный, CYCLE_LENGTH_2 — чётный (нет — как
    /// нечётный); комментарии и пробелы не мешают.
    #[test]
    fn cycle_lengths_from_gascalc() {
        let c = CycleLengths::parse(
            "# Длина цикла, сек.\n#CYCLE_LENGTH=100\nCYCLE_LENGTH=3000 # было 2800\n CYCLE_LENGTH_2 = 2500\n",
        );
        assert_eq!((c.odd_s, c.even_s), (Some(3000.0), Some(2500.0)));
        assert_eq!(c.limit_ms(Some("odd")), Some(3_000_000.0));
        assert_eq!(c.limit_ms(Some("even")), Some(2_500_000.0));
        assert_eq!(c.limit_ms(None), Some(3_000_000.0), "чётность неизвестна — большая");
        let c = CycleLengths::parse("CYCLE_LENGTH=3000\n");
        assert_eq!(c.even_s, Some(3000.0), "CYCLE_LENGTH_2 не задан — как нечётный");
        assert_eq!(CycleLengths::parse("HOLD_TIME=1 2\n").limit_ms(None), None);

        let line = serde_json::to_string(&Response::Config(c.clone())).unwrap();
        assert!(line.starts_with(r#"{"resp":"config","#), "{line}");
        assert!(matches!(serde_json::from_str::<Response>(&line), Ok(Response::Config(b)) if b == c));
        assert_eq!(serde_json::to_string(&Request::Config).unwrap(), r#"{"req":"config"}"#);
    }

    /// Загрузка калибровки: запрос с временами и точками и ответ — через JSON.
    #[test]
    fn upload_calib_roundtrip() {
        use crate::calib::{CalibPoint, GasHold};
        let req = Request::UploadCalib {
            holds: vec![GasHold { gas: "CO".into(), hold_s: 130.0, delta_s: 15.6 }],
            points: vec![CalibPoint { gas: "CO".into(), area: 4.2e8, ppm: 25.0 }],
        };
        let line = serde_json::to_string(&req).unwrap();
        assert!(line.starts_with(r#"{"req":"upload_calib","#), "{line}");
        let Ok(Request::UploadCalib { holds, points }) = serde_json::from_str::<Request>(&line) else {
            panic!("не разобрался запрос: {line}");
        };
        assert_eq!((holds[0].hold_s, points[0].area), (130.0, 4.2e8));
        let resp = serde_json::to_string(&Response::Calib { ok: true, message: "ок".into() }).unwrap();
        assert_eq!(resp, r#"{"resp":"calib","ok":true,"message":"ок"}"#);
        let step = Response::CalibStep {
            action: "запись файлов".into(),
            state: StepState::Running,
            text: "идёт".into(),
        };
        assert_eq!(
            serde_json::to_string(&step).unwrap(),
            r#"{"resp":"calib_step","action":"запись файлов","state":"running","text":"идёт"}"#
        );
        // Калибровка из прибора: запрос и ответ.
        assert_eq!(serde_json::to_string(&Request::DownloadCalib).unwrap(), r#"{"req":"download_calib"}"#);
        let d = crate::calib::DeviceCalib::from_files("HOLD_TIME=101 130 198 1000 1200 2100\n", "CO,1,2\n", None);
        let line = serde_json::to_string(&Response::DeviceCalib(Box::new(d.clone()))).unwrap();
        let Ok(Response::DeviceCalib(back)) = serde_json::from_str::<Response>(&line) else {
            panic!("не разобрался ответ: {line}");
        };
        assert_eq!(*back, d);
    }

    #[test]
    fn link_garbage_is_error() {
        let mut out = Vec::new();
        assert!(LinkInflater::default().push(b"not zlib at all", &mut out).is_err());
    }
}
