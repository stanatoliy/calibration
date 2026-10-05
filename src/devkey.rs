//! Уникальный ключ прибора — файл `mgakey` у poll_agent.
//!
//! Создаётся один раз при первом старте агента и дальше только читается: по нему
//! прибор опознают реестр (poll_registry) и монитор, даже если сменился IP.
//! Ключ — `KEY_LEN` символов из цифр и заглавных латинских букв (алфавит Crockford
//! base32: без I, L, O, U, чтобы не путать с 1 и 0).

use std::fs::{self, OpenOptions};
use std::io::{self, Write};
use std::path::Path;

/// Длина нового ключа: 16 символов × 5 бит = 80 бит случайности.
pub const KEY_LEN: usize = 16;
const ALPHABET: &[u8; 32] = b"0123456789ABCDEFGHJKMNPQRSTVWXYZ";

/// Похоже ли на ключ: 4–64 символа из букв, цифр и «-» (на случай ключа,
/// вписанного вручную).
pub fn is_valid(s: &str) -> bool {
    (4..=64).contains(&s.len()) && s.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-')
}

/// Новый случайный ключ.
pub fn generate() -> String {
    let mut bytes = [0u8; KEY_LEN];
    if !os_random(&mut bytes) {
        fallback_random(&mut bytes);
    }
    // 256 делится на 32 нацело — распределение символов равномерное.
    bytes
        .iter()
        .map(|b| ALPHABET[(b % 32) as usize] as char)
        .collect()
}

/// Ключ из файла `path`; если файла нет — создать новый ключ и записать его.
/// Возвращает ключ и признак «создан сейчас». Ошибка — файл есть, но в нём не
/// ключ, или файл не прочитать/не записать: подменять ключ молча нельзя.
pub fn load_or_create(path: &Path) -> io::Result<(String, bool)> {
    match fs::read_to_string(path) {
        Ok(s) => parse(path, &s).map(|k| (k, false)),
        Err(e) if e.kind() == io::ErrorKind::NotFound => {
            let key = generate();
            // create_new: если файл успел появиться (второй экземпляр) — берём его ключ.
            match OpenOptions::new().write(true).create_new(true).open(path) {
                Ok(mut f) => {
                    f.write_all(format!("{key}\n").as_bytes())?;
                    f.sync_all()?;
                    Ok((key, true))
                }
                Err(e) if e.kind() == io::ErrorKind::AlreadyExists => {
                    parse(path, &fs::read_to_string(path)?).map(|k| (k, false))
                }
                Err(e) => Err(e),
            }
        }
        Err(e) => Err(e),
    }
}

fn parse(path: &Path, content: &str) -> io::Result<String> {
    let key = content.trim();
    if is_valid(key) {
        Ok(key.to_string())
    } else {
        Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "в {} не ключ ({key:?}) — исправьте или удалите файл, тогда создастся новый",
                path.display()
            ),
        ))
    }
}

/// Случайные байты от ОС (Unix: /dev/urandom). false — не получилось.
#[cfg(unix)]
fn os_random(buf: &mut [u8]) -> bool {
    use std::io::Read;
    fs::File::open("/dev/urandom")
        .and_then(|mut f| f.read_exact(buf))
        .is_ok()
}

#[cfg(not(unix))]
fn os_random(_buf: &mut [u8]) -> bool {
    false
}

/// Запасной источник: SipHash со случайными ключами std (`RandomState`) от
/// времени, pid и номера куска.
fn fallback_random(buf: &mut [u8]) {
    use std::collections::hash_map::RandomState;
    use std::hash::{BuildHasher, Hasher};
    use std::time::{SystemTime, UNIX_EPOCH};

    let t = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    for (i, chunk) in buf.chunks_mut(8).enumerate() {
        let mut h = RandomState::new().build_hasher();
        h.write_u128(t);
        h.write_u32(std::process::id());
        h.write_usize(i);
        let v = h.finish().to_le_bytes();
        chunk.copy_from_slice(&v[..chunk.len()]);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn generated_keys_look_right_and_differ() {
        let a = generate();
        let b = generate();
        assert_eq!(a.len(), KEY_LEN);
        assert!(a.bytes().all(|c| ALPHABET.contains(&c)), "{a}");
        assert!(is_valid(&a));
        assert_ne!(a, b);

        let mut buf = [0u8; 16];
        fallback_random(&mut buf);
        assert_ne!(buf, [0u8; 16]);
    }

    #[test]
    fn file_created_once_then_read() {
        let dir = std::env::temp_dir().join(format!("mgakey-test-{}", std::process::id()));
        fs::create_dir_all(&dir).unwrap();
        let path = dir.join("mgakey");
        let _ = fs::remove_file(&path);

        let (k1, created) = load_or_create(&path).unwrap();
        assert!(created);
        let (k2, created) = load_or_create(&path).unwrap();
        assert!(!created);
        assert_eq!(k1, k2, "ключ не меняется между запусками");
        assert_eq!(fs::read_to_string(&path).unwrap(), format!("{k1}\n"));

        // Испорченный файл — ошибка, а не молчаливая замена ключа.
        fs::write(&path, "не ключ!").unwrap();
        assert!(load_or_create(&path).is_err());
        assert_eq!(fs::read_to_string(&path).unwrap(), "не ключ!");

        fs::remove_dir_all(&dir).unwrap();
    }
}
