//! poll_registry — реестр агрегаторов (агрегатор второго типа), работает на 10.1.0.1.
//!
//!   poll_agent ──announce: имя + IP «sup», раз в 10 с──► poll_registry ◄──list── harg-monitor
//!
//! Держит список живых poll_agent (кто не объявлялся дольше `registry::EXPIRE` —
//! выпадает) и отдаёт его монитору для блока «Приборы». Протокол — `registry`.
//!
//! Запуск: poll_registry [--listen 0.0.0.0:3492]

use std::net::TcpListener;
use std::sync::{Arc, Mutex};

use broadcast_monitor::registry::{serve_conn, Directory};

fn arg_value(args: &[String], key: &str) -> Option<String> {
    args.iter().position(|a| a == key).and_then(|i| args.get(i + 1).cloned())
}

fn main() {
    let args: Vec<String> = std::env::args().collect();
    let listen = arg_value(&args, "--listen").unwrap_or_else(|| "0.0.0.0:3492".to_string());

    let listener = match TcpListener::bind(&listen) {
        Ok(l) => l,
        Err(e) => {
            eprintln!("Не удалось занять {listen}: {e}");
            std::process::exit(1);
        }
    };
    eprintln!("poll_registry: слушаю {listen}");

    let dir = Arc::new(Mutex::new(Directory::default()));
    for conn in listener.incoming() {
        match conn {
            Ok(stream) => {
                let dir = dir.clone();
                // Каждое соединение короткое (одно сообщение), но не держим приём.
                std::thread::spawn(move || {
                    if let Err(e) = serve_conn(stream, &dir) {
                        eprintln!("реестр: {e}");
                    }
                });
            }
            Err(e) => eprintln!("accept: {e}"),
        }
    }
}
