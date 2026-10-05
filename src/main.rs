#![cfg_attr(not(debug_assertions), windows_subsystem = "windows")]
// hide console window on Windows in release

mod app;
mod calibui;
mod chroma;
mod data;
mod devices;
mod receiver;

use std::sync::{Arc, Mutex};

use broadcast_monitor::db;
use broadcast_monitor::registry::DEFAULT_REGISTRY;
use data::DataStore;
use receiver::Manager;

fn main() -> eframe::Result<()> {
    // Храним до 50 последних замеров, по 30 000 точек на серию в каждом.
    let store = Arc::new(Mutex::new(DataStore::new(50, 900_000)));

    // Своя БД calibration рядом с приложением: пишем все завершённые замеры
    // (услышанные напрямую и подгруженные через агент), ключ — сервер+event_id.
    let cal = match db::CalDb::open("calibration.db") {
        Ok(c) => Arc::new(Mutex::new(c)),
        Err(e) => {
            eprintln!("Не удалось открыть calibration.db: {e}");
            std::process::exit(1);
        }
    };

    // Версия — из Cargo.toml (package.version), в скобках в заголовке окна.
    let title = format!("harg monitor ({})", env!("CARGO_PKG_VERSION"));
    // Иконка: в окно (Windows, X11) и — для Wayland, где оконный менеджер берёт её из
    // .desktop-файла по идентификатору приложения, — в ~/.local/share.
    let mut viewport = eframe::egui::ViewportBuilder::default()
        .with_title(title)
        .with_app_id(APP_ID);
    if let Some(icon) = load_icon() {
        viewport = viewport.with_icon(Arc::new(icon));
    }
    #[cfg(target_os = "linux")]
    install_desktop_entry();
    let native_options = eframe::NativeOptions {
        viewport,
        ..Default::default()
    };
    eframe::run_native(
        "harg monitor",
        native_options,
        Box::new(move |cc| {
            app::apply_style(&cc.egui_ctx);
            let manager = Manager::new(store.clone(), cal.clone(), cc.egui_ctx.clone());
            // «Приборы» — список агрегаторов из реестра на 10.1.0.1.
            let devices = devices::spawn(DEFAULT_REGISTRY.to_string(), cc.egui_ctx.clone());
            Ok(Box::new(app::App::new(store, manager, devices, cal)))
        }),
    )
}

/// Идентификатор приложения (Wayland app_id, класс окна X11) — по нему оконный
/// менеджер находит harg-monitor.desktop и иконку.
const APP_ID: &str = "harg-monitor";

/// Иконка приложения (PNG) — в окно и в ~/.local/share.
const ICON_PNG: &[u8] = include_bytes!("../assets/icon.png");

/// Linux: положить иконку и harg-monitor.desktop в  (обычно
/// ~/.local/share), если их нет или они другие (новая сборка, другой путь к программе).
/// Под Wayland иконку окна оконный менеджер берёт оттуда, а не из программы. Не
/// получилось — только сообщение в консоль.
#[cfg(target_os = "linux")]
fn install_desktop_entry() {
    use std::path::PathBuf;
    let data = std::env::var_os("XDG_DATA_HOME")
        .map(PathBuf::from)
        .filter(|p| p.is_absolute())
        .or_else(|| std::env::var_os("HOME").map(|h| PathBuf::from(h).join(".local/share")));
    let (Some(data), Ok(exe)) = (data, std::env::current_exe()) else {
        return;
    };
    let icon = data.join(APP_ID).join("icon.png");
    let desktop = data.join("applications").join(format!("{APP_ID}.desktop"));
    let entry = format!(
        "[Desktop Entry]\nType=Application\nName=harg monitor\nComment=Монитор хроматографов\n\
         Exec=\"{}\"\nIcon={}\nStartupWMClass={APP_ID}\nTerminal=false\nCategories=Utility;\n",
        exe.display(),
        icon.display()
    );
    // Пишем, только если отличается: не трогаем файлы при каждом запуске.
    let write = |path: &PathBuf, data: &[u8]| -> std::io::Result<()> {
        if std::fs::read(path).ok().as_deref() == Some(data) {
            return Ok(());
        }
        if let Some(dir) = path.parent() {
            std::fs::create_dir_all(dir)?;
        }
        std::fs::write(path, data)
    };
    for (path, bytes) in [(&icon, ICON_PNG), (&desktop, entry.as_bytes())] {
        if let Err(e) = write(path, bytes) {
            eprintln!("иконка приложения: не записан {}: {e}", path.display());
        }
    }
}

/// Иконка окна: декодируем встроенный PNG (assets/icon.png) в RGBA.
/// None — если декод не удался (окно просто останется без иконки).
fn load_icon() -> Option<eframe::egui::IconData> {
    let img = image::load_from_memory(ICON_PNG)
        .ok()?
        .into_rgba8();
    let (width, height) = img.dimensions();
    Some(eframe::egui::IconData {
        rgba: img.into_raw(),
        width,
        height,
    })
}
