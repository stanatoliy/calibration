//! Подписи времени замеров для списков монитора: дата и время до минут.

/// Формат времени начала, который пишут агент и монитор: дата + время до минут.
pub const START_FMT: &str = "%Y-%m-%d %H:%M";

/// Подпись времени до минут, без секунд и их долей:
/// «2026-07-01 10:50:23.123» → «2026-07-01 10:50», «10:50:23» → «10:50».
/// Что не похоже на время — без изменений.
pub fn minutes(label: &str) -> String {
    let s = label.trim();
    let (date, time) = match s.split_once(|c: char| c == ' ' || c == 'T') {
        Some((d, t)) => (Some(d), t.trim()),
        None => (None, s),
    };
    let mut parts = time.split(':');
    let (Some(h), Some(m)) = (parts.next(), parts.next()) else {
        return s.to_string();
    };
    // Минуты — две цифры (на случай «10:50.5» без секунд).
    let m: String = m.chars().take(2).collect();
    match date {
        Some(d) => format!("{d} {h}:{m}"),
        None => format!("{h}:{m}"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cuts_to_minutes() {
        assert_eq!(minutes("2026-07-01 10:50:23.123"), "2026-07-01 10:50");
        assert_eq!(minutes("2026-07-01T10:50:23"), "2026-07-01 10:50");
        assert_eq!(minutes("2026-07-01 10:50"), "2026-07-01 10:50");
        assert_eq!(minutes("10:50:23"), "10:50");
        assert_eq!(minutes(" 08:05:00 "), "08:05");
        assert_eq!(minutes(""), "");
        assert_eq!(minutes("2026-07-01"), "2026-07-01");
    }

    #[test]
    fn start_format_is_minutes() {
        let now = chrono::Local::now().format(START_FMT).to_string();
        assert_eq!(minutes(&now), now);
        assert_eq!(now.len(), "2026-07-01 10:50".len());
    }
}
