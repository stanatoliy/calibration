#![cfg_attr(not(debug_assertions), windows_subsystem = "windows")]
// hide console window on Windows in release

mod app;
mod data;
mod receiver;

use std::sync::{Arc, Mutex};

use broadcast_monitor::db;
use data::DataStore;
use receiver::Manager;

fn main() -> eframe::Result<()> {
    // Храним до 50 последних замеров, по 30 000 точек на серию в каждом.
    let store = Arc::new(Mutex::new(DataStore::new(50, 900_000)));

    // Своя БД calibration рядом с приложением: пишем все завершённые замеры
    // (услышанные напрямую и подгруженные через агент), ключ — сервер+event_id.
    let cal = match db::open_calibration("calibration.db") {
        Ok(c) => Arc::new(Mutex::new(c)),
        Err(e) => {
            eprintln!("Не удалось открыть calibration.db: {e}");
            std::process::exit(1);
        }
    };

    let mut viewport = eframe::egui::ViewportBuilder::default();
    if let Some(icon) = load_icon() {
        viewport = viewport.with_icon(Arc::new(icon));
    }
    let native_options = eframe::NativeOptions {
        viewport,
        ..Default::default()
    };
    eframe::run_native(
        "harg monitor",
        native_options,
        Box::new(move |cc| {
            cc.egui_ctx.set_visuals(eframe::egui::Visuals::light());
            let manager = Manager::new(store.clone(), cal.clone(), cc.egui_ctx.clone());
            Ok(Box::new(app::App::new(store, manager)))
        }),
    )
}

/// Иконка окна: декодируем встроенный PNG (assets/icon.png) в RGBA.
/// None — если декод не удался (окно просто останется без иконки).
fn load_icon() -> Option<eframe::egui::IconData> {
    let img = image::load_from_memory(include_bytes!("../assets/icon.png"))
        .ok()?
        .into_rgba8();
    let (width, height) = img.dimensions();
    Some(eframe::egui::IconData {
        rgba: img.into_raw(),
        width,
        height,
    })
}
