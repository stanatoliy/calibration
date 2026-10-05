//! Список приборов (агрегаторов poll_agent) из реестра poll_registry — для блока
//! «Приборы». Фоновый поток раз в `REFRESH` запрашивает список; при ошибке
//! остаётся последний полученный, а ошибка показывается рядом.

use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use eframe::egui::Context;

use broadcast_monitor::registry::{self, AgentInfo};

/// Как часто спрашивать реестр.
const REFRESH: Duration = Duration::from_secs(10);

#[derive(Default)]
pub struct Devices {
    /// Адрес реестра (для подписи в интерфейсе).
    pub registry: String,
    /// Последний полученный список (по возрастанию IP).
    pub agents: Vec<AgentInfo>,
    /// Ошибка последнего запроса; None — последний запрос удался.
    pub error: Option<String>,
    /// Когда список последний раз успешно получен.
    pub updated: Option<Instant>,
}

/// Запустить фоновый опрос реестра `registry_addr`; GUI будится после каждого ответа.
pub fn spawn(registry_addr: String, ctx: Context) -> Arc<Mutex<Devices>> {
    let shared = Arc::new(Mutex::new(Devices {
        registry: registry_addr.clone(),
        ..Default::default()
    }));
    let s = shared.clone();
    std::thread::spawn(move || loop {
        let res = registry::fetch_list(&registry_addr);
        if let Ok(mut d) = s.lock() {
            match res {
                Ok(agents) => {
                    d.agents = agents;
                    d.error = None;
                    d.updated = Some(Instant::now());
                }
                Err(e) => d.error = Some(e.to_string()),
            }
        }
        ctx.request_repaint();
        std::thread::sleep(REFRESH);
    });
    shared
}
