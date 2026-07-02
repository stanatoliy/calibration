# RDPOLL UDP broadcast — как читать в другом проекте

`mgaSerial` транслирует «живые» значения из команды `RDPOLL` по UDP, чтобы любой
сторонний процесс мог их читать **без обращения к БД и без занятия serial-порта**.

## Транспорт

- Протокол: **UDP**, limited broadcast.
- Адрес назначения: `255.255.255.255:3490` (константа `POLL_BCAST_ADDR` в `src/main.rs`).
  - Доходит и до слушателей на той же машине, и до хостов в локальной сети.
  - Если нужен только loopback/unicast — в `mgaSerial` поменять константу на
    `127.0.0.1:3490` (тогда читатель должен быть один и слушать `127.0.0.1`).
- Отправитель биндится на эфемерный порт (`0.0.0.0:0`) и шлёт с `SO_BROADCAST`.
- **Читатель должен биндиться на `0.0.0.0:3490`** (а НЕ на `127.0.0.1`), иначе
  broadcast-пакеты не придут.

## Формат датаграммы

Одна датаграмма = одна JSON-строка (объект), завершённая `\n`:

```json
{"event_id":123456,"cycle_time":45360,"sns1":-1234567,"sns2":-1356789,"sns1_temp":80.500,"sns2_temp":79.800,"column_temp":20.100,"pressure":101}
```

| Поле          | Тип            | Источник (RDPOLL)        | Смысл / единицы |
|---------------|----------------|--------------------------|-----------------|
| `event_id`    | int            | номер цикла              | id текущего измерительного цикла; `-1` если цикл не идёт (прогрев) |
| `cycle_time`  | int            | `:RAPOLL1` поле 1         | время внутри цикла (хроматограммы), **мс** |
| `sns1`        | int            | `:RAPOLL2` SNS1 Signal    | сырой сигнал детектора 1 (отсчёты АЦП) |
| `sns2`        | int            | `:RAPOLL1` SNS2 Signal    | сырой сигнал детектора 2 = сигнал хроматограммы (`plot.value`) |
| `sns1_temp`   | float \| null  | `:RAPOLL2` SNS1 Term      | температура нагревателя сенсора 1, **°C** (`null` пока неизвестна) |
| `sns2_temp`   | float \| null  | `:RAPOLL1` SNS2 Term      | температура нагревателя сенсора 2, **°C** (`null` пока неизвестна) |
| `column_temp` | float \| null  | `:RAPOLL1` Т колонки      | температура термостата колонки, **°C** (`null` пока неизвестна) |
| `pressure`    | int            | `:RAPOLL2` Давление       | давление газа-носителя (единицы устройства) |

### Важные нюансы

- **Снимок, а не дельта.** В каждой датаграмме лежат *последние известные* значения
  всех полей. `mgaSerial` шлёт по одной датаграмме на каждую строку ответа
  (`:RAPOLL1` и `:RAPOLL2`), т.е. ≈2 датаграммы за один опрос (период опроса ~140 мс).
  Поля той строки, что только что пришла, — самые свежие; остальные — с прошлой строки.
- **Best-effort.** UDP: датаграммы могут теряться/дублироваться/приходить не по порядку.
  Не использовать как единственный источник для критичных расчётов — для истории есть БД.
- **NaN → `null`.** До первого валидного чтения температуры приходят как `null`.
- **`event_id == -1`** — идёт прогрев/инициализация, измерительного цикла ещё нет.
- Кодировка UTF-8, перевод строки `\n` в конце. На одну датаграмму обычно одна строка,
  но парсер лучше делать устойчивым к нескольким строкам в пакете (split по `\n`).

## Пример читателя — Python

```python
import socket, json

PORT = 3490
sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
# Для нескольких слушателей на одном порту (где поддерживается):
try:
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEPORT, 1)
except (AttributeError, OSError):
    pass
sock.bind(("", PORT))  # 0.0.0.0:3490 — обязательно, чтобы ловить broadcast

while True:
    data, _addr = sock.recvfrom(2048)
    for line in data.decode("utf-8", "replace").splitlines():
        line = line.strip()
        if not line:
            continue
        try:
            m = json.loads(line)
        except json.JSONDecodeError:
            continue
        # m["sns2"], m["column_temp"], m["cycle_time"], ...
        print(m)
```

## Пример читателя — Rust

```rust
use std::net::UdpSocket;

fn main() -> std::io::Result<()> {
    // SO_REUSEADDR при необходимости ставится через socket2; для одного читателя не нужен.
    let sock = UdpSocket::bind("0.0.0.0:3490")?;
    let mut buf = [0u8; 2048];
    loop {
        let (n, _addr) = sock.recv_from(&mut buf)?;
        for line in String::from_utf8_lossy(&buf[..n]).lines() {
            let line = line.trim();
            if line.is_empty() { continue; }
            // Разбор JSON, например через serde_json::Value:
            // let v: serde_json::Value = serde_json::from_str(line)?;
            println!("{line}");
        }
    }
}
```

## Быстрая проверка из терминала

```bash
socat -u UDP-RECV:3490,reuseaddr -
# или
nc -ul 3490
```

Если ничего не приходит: проверь, что читатель слушает `0.0.0.0` (не `127.0.0.1`),
firewall не режет UDP/3490, и что `mgaSerial` реально получает ответы на `RDPOLL`
(идёт опрос — не фаза до `:TEST OK`).
