//! Сборочный скрипт: встраивает иконку приложения в .exe при сборке под Windows.
//!
//! Проверяем ЦЕЛЕВУЮ ОС (`CARGO_CFG_TARGET_OS`), а не хостовую — чтобы иконка
//! встраивалась и при кросс-сборке (`--target x86_64-pc-windows-gnu`). Для gnu-цели
//! на машине сборки нужен `windres` (из mingw-w64); при его отсутствии просто
//! печатаем предупреждение и продолжаем без иконки .exe (иконка окна не зависит
//! от этого шага). Ресурс линкуется во все бинарники пакета.

fn main() {
    println!("cargo:rerun-if-changed=assets/icon.ico");
    println!("cargo:rerun-if-changed=build.rs");

    if std::env::var("CARGO_CFG_TARGET_OS").as_deref() == Ok("windows") {
        let mut res = winresource::WindowsResource::new();
        res.set_icon("assets/icon.ico");
        if let Err(e) = res.compile() {
            println!("cargo:warning=не удалось встроить иконку .exe (нужен windres/rc): {e}");
        }
    }
}
