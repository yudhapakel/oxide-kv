use std::fs::{self, File};
use std::io::{self, BufReader, BufWriter, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use crate::db::{Db, SnapshotEntry};

const RDB_MAGIC: &[u8; 8] = b"OXRDB001";
const MAX_RDB_STRING_LEN: usize = 64 * 1024 * 1024;

/// RAII guard ensuring the `in_progress` flag is always cleared even on error or panic.
struct ResetFlagGuard(Arc<AtomicBool>);

impl Drop for ResetFlagGuard {
    fn drop(&mut self) {
        self.0.store(false, Ordering::SeqCst);
    }
}

#[derive(Clone)]
pub struct RdbSaver {
    path: Arc<PathBuf>,
    in_progress: Arc<AtomicBool>,
}

impl RdbSaver {
    pub fn new<P: Into<PathBuf>>(path: P) -> Self {
        Self {
            path: Arc::new(path.into()),
            in_progress: Arc::new(AtomicBool::new(false)),
        }
    }

    #[allow(dead_code)]
    pub fn is_saving(&self) -> bool {
        self.in_progress.load(Ordering::SeqCst)
    }

    /// Trigger a non-blocking background snapshot (`BGSAVE`).
    ///
    /// Captures a point-in-time snapshot under a brief shared read lock, then
    /// offloads serialization, fsync, and atomic temp-file rename (`dump.rdb.tmp` -> `dump.rdb`)
    /// to Tokio's blocking thread pool so the event loop and client writes are never blocked.
    pub async fn bgsave(
        &self,
        db: &Db,
    ) -> Result<tokio::task::JoinHandle<Result<usize, io::Error>>, &'static str> {
        if self
            .in_progress
            .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
            .is_err()
        {
            return Err("Background save already in progress");
        }

        let guard = ResetFlagGuard(Arc::clone(&self.in_progress));
        let snapshot = db.snapshot_entries().await;
        let target_path = (*self.path).clone();

        let handle = tokio::task::spawn_blocking(move || {
            let _guard = guard;
            write_snapshot_atomic(&target_path, &snapshot)
        });

        Ok(handle)
    }

    /// Load an RDB snapshot file into `db` if it exists.
    pub async fn load<P: AsRef<Path>>(path: P, db: &Db) -> Result<usize, io::Error> {
        let path_ref = path.as_ref();
        if !path_ref.exists() {
            return Ok(0);
        }

        let path_owned = path_ref.to_path_buf();
        let entries = tokio::task::spawn_blocking(move || read_snapshot(&path_owned))
            .await
            .map_err(|e| io::Error::other(format!("RDB load task failed: {}", e)))??;

        let count = entries.len();
        for entry in entries {
            db.restore_snapshot_entry(entry).await;
        }
        Ok(count)
    }
}

fn temp_path_for(target: &Path) -> PathBuf {
    let mut os = target.as_os_str().to_os_string();
    os.push(".tmp");
    PathBuf::from(os)
}

fn write_snapshot_atomic(target_path: &Path, entries: &[SnapshotEntry]) -> Result<usize, io::Error> {
    let tmp_path = temp_path_for(target_path);
    let now_unix_ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64;

    let write_result = (|| -> Result<(), io::Error> {
        let file = File::create(&tmp_path)?;
        let mut writer = BufWriter::new(file);

        writer.write_all(RDB_MAGIC)?;
        writer.write_all(&(entries.len() as u64).to_le_bytes())?;

        for entry in entries {
            let key_bytes = entry.key.as_bytes();
            let val_bytes = entry.value.as_bytes();

            writer.write_all(&(key_bytes.len() as u64).to_le_bytes())?;
            writer.write_all(key_bytes)?;

            writer.write_all(&(val_bytes.len() as u64).to_le_bytes())?;
            writer.write_all(val_bytes)?;

            match entry.remaining_ttl {
                Some(rem) => {
                    let exp_ms = now_unix_ms.saturating_add(rem.as_millis() as u64);
                    writer.write_all(&[1u8])?;
                    writer.write_all(&exp_ms.to_le_bytes())?;
                }
                None => {
                    writer.write_all(&[0u8])?;
                }
            }
        }

        writer.flush()?;
        writer.get_ref().sync_all()?;
        Ok(())
    })();

    if let Err(err) = write_result {
        let _ = fs::remove_file(&tmp_path);
        return Err(err);
    }

    fs::rename(&tmp_path, target_path)?;
    Ok(entries.len())
}

fn read_u64_le<R: Read>(reader: &mut R) -> Result<u64, io::Error> {
    let mut buf = [0u8; 8];
    reader.read_exact(&mut buf)?;
    Ok(u64::from_le_bytes(buf))
}

fn read_string<R: Read>(reader: &mut R) -> Result<String, io::Error> {
    let len = read_u64_le(reader)? as usize;
    if len > MAX_RDB_STRING_LEN {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "RDB string exceeds maximum allowed length",
        ));
    }
    let mut bytes = vec![0u8; len];
    reader.read_exact(&mut bytes)?;
    String::from_utf8(bytes)
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "Invalid UTF-8 in RDB file"))
}

fn read_snapshot(path: &Path) -> Result<Vec<SnapshotEntry>, io::Error> {
    let file = File::open(path)?;
    let mut reader = BufReader::new(file);

    let mut magic = [0u8; 8];
    reader.read_exact(&mut magic)?;
    if &magic != RDB_MAGIC {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "Invalid RDB magic header",
        ));
    }

    let count = read_u64_le(&mut reader)? as usize;
    let now_unix_ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64;

    let mut entries = Vec::with_capacity(count.min(4096));
    for _ in 0..count {
        let key = read_string(&mut reader)?;
        let value = read_string(&mut reader)?;

        let mut has_expiry = [0u8; 1];
        reader.read_exact(&mut has_expiry)?;

        let remaining_ttl = match has_expiry[0] {
            0 => None,
            1 => {
                let exp_ms = read_u64_le(&mut reader)?;
                if exp_ms <= now_unix_ms {
                    // Already expired on disk; skip restoring.
                    continue;
                }
                Some(Duration::from_millis(exp_ms - now_unix_ms))
            }
            _ => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "Invalid expiry flag in RDB file",
                ));
            }
        };

        entries.push(SnapshotEntry {
            key,
            value,
            remaining_ttl,
        });
    }

    Ok(entries)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn unique_rdb_path(label: &str) -> PathBuf {
        std::env::temp_dir().join(format!(
            "oxide_kv_{}_{}.rdb",
            label,
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ))
    }

    #[tokio::test]
    async fn bgsave_writes_atomically_and_loads_roundtrip() {
        let path = unique_rdb_path("roundtrip");
        let tmp_path = temp_path_for(&path);
        let saver = RdbSaver::new(&path);

        let db = Db::new();
        db.set("user:1".into(), "yudha".into()).await;
        db.set_with_ttl("session:1".into(), "tok".into(), Some(120))
            .await;
        db.set_with_ttl("expired:1".into(), "gone".into(), Some(0))
            .await;

        let handle = saver.bgsave(&db).await.expect("bgsave should start");
        let saved = handle.await.unwrap().expect("bgsave write should succeed");
        assert_eq!(saved, 2);
        assert!(!saver.is_saving());
        assert!(path.exists());
        assert!(!tmp_path.exists());

        let restored_db = Db::new();
        let loaded = RdbSaver::load(&path, &restored_db).await.unwrap();
        assert_eq!(loaded, 2);
        assert_eq!(restored_db.get("user:1").await.as_deref(), Some("yudha"));
        assert_eq!(restored_db.get("session:1").await.as_deref(), Some("tok"));
        assert!(restored_db.ttl("session:1").await > 0);
        assert_eq!(restored_db.get("expired:1").await, None);

        let _ = fs::remove_file(&path);
    }

    #[tokio::test]
    async fn bgsave_rejects_concurrent_save_when_in_progress() {
        let path = unique_rdb_path("concurrent");
        let saver = RdbSaver::new(&path);
        let db = Db::new();
        db.set("k".into(), "v".into()).await;

        // Simulate an active background save.
        saver.in_progress.store(true, Ordering::SeqCst);
        let err = saver.bgsave(&db).await.unwrap_err();
        assert_eq!(err, "Background save already in progress");

        // Once cleared, bgsave succeeds normally.
        saver.in_progress.store(false, Ordering::SeqCst);
        let handle = saver.bgsave(&db).await.expect("bgsave should start");
        let saved = handle.await.unwrap().unwrap();
        assert_eq!(saved, 1);
        assert!(!saver.is_saving());

        let _ = fs::remove_file(&path);
    }

    #[tokio::test]
    async fn bgsave_captures_point_in_time_without_blocking_writes() {
        let path = unique_rdb_path("pit");
        let saver = RdbSaver::new(&path);
        let db = Db::new();
        db.set("snap".into(), "before".into()).await;

        let handle = saver.bgsave(&db).await.unwrap();
        // Immediately mutate the database while the background thread writes to disk.
        db.set("snap".into(), "after".into()).await;
        db.set("new_key".into(), "concurrent_write".into()).await;

        let saved = handle.await.unwrap().unwrap();
        assert_eq!(saved, 1);

        let restored = Db::new();
        RdbSaver::load(&path, &restored).await.unwrap();
        assert_eq!(restored.get("snap").await.as_deref(), Some("before"));
        assert_eq!(restored.get("new_key").await, None);

        let _ = fs::remove_file(&path);
    }
}
