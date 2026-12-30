use std::fs::{self, File};
use std::io::{self, BufWriter, Cursor, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use crate::db::{Db, DbSnapshot, MAX_VALUE_LEN, SnapshotEntry};

const RDB_MAGIC_V1: &[u8; 8] = b"OXRDB001";
const RDB_MAGIC_V2: &[u8; 8] = b"OXRDB002";

/// Standard IEEE 802.3 CRC-32 checksum used by both RDB snapshots and AOF records.
pub fn crc32(data: &[u8]) -> u32 {
    let mut crc: u32 = 0xFFFF_FFFF;
    for &byte in data {
        crc ^= u32::from(byte);
        for _ in 0..8 {
            let mask = (crc & 1).wrapping_neg();
            crc = (crc >> 1) ^ (0xEDB8_8320 & mask);
        }
    }
    !crc
}

/// RAII guard ensuring the `in_progress` flag is always cleared even on error or panic.
struct ResetFlagGuard(Arc<AtomicBool>);

impl Drop for ResetFlagGuard {
    fn drop(&mut self) {
        self.0.store(false, Ordering::SeqCst);
    }
}

/// Result of loading an RDB v2 snapshot from disk.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LoadedRdb {
    pub snapshot_seq: u64,
    pub entries: Vec<SnapshotEntry>,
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
    pub fn path(&self) -> &Path {
        self.path.as_path()
    }

    #[allow(dead_code)]
    pub fn is_saving(&self) -> bool {
        self.in_progress.load(Ordering::SeqCst)
    }

    /// Trigger a non-blocking background snapshot (`BGSAVE`).
    ///
    /// Captures a point-in-time `(snapshot_seq, entries_with_abs_deadlines)` snapshot
    /// under a brief shared read lock, then offloads serialization, CRC-32 framing,
    /// fsync, atomic rename (`dump.rdb.tmp` -> `dump.rdb`), and parent directory sync
    /// to Tokio's blocking pool so the event loop and client writes are never blocked.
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
        let snapshot = db.snapshot().await;
        let target_path = (*self.path).clone();

        let handle = tokio::task::spawn_blocking(move || {
            let _guard = guard;
            write_snapshot_atomic(&target_path, &snapshot)
        });

        Ok(handle)
    }

    #[cfg(test)]
    pub async fn bgsave_with_worker_delay(
        &self,
        db: &Db,
        delay: std::time::Duration,
    ) -> Result<tokio::task::JoinHandle<Result<usize, io::Error>>, &'static str> {
        if self
            .in_progress
            .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
            .is_err()
        {
            return Err("Background save already in progress");
        }

        let guard = ResetFlagGuard(Arc::clone(&self.in_progress));
        let snapshot = db.snapshot().await;
        let target_path = (*self.path).clone();

        let handle = tokio::task::spawn_blocking(move || {
            let _guard = guard;
            std::thread::sleep(delay);
            write_snapshot_atomic(&target_path, &snapshot)
        });

        Ok(handle)
    }

    /// Read and validate an RDB snapshot file from disk.
    /// Returns `Ok(None)` ONLY when the file does not exist (`ErrorKind::NotFound`).
    /// Any corruption, truncation, bad checksum, unreadable permission error, or
    /// unsupported format version returns `Err`.
    pub async fn read_file<P: AsRef<Path>>(path: P) -> Result<Option<LoadedRdb>, io::Error> {
        let path_owned = path.as_ref().to_path_buf();
        tokio::task::spawn_blocking(move || match fs::read(&path_owned) {
            Ok(bytes) => decode_snapshot(&bytes).map(Some),
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(e),
        })
        .await
        .map_err(|e| io::Error::other(format!("RDB load task failed: {}", e)))?
    }

    /// Load an RDB snapshot directly into `db`, returning `(restored_count, snapshot_seq)`.
    /// Used by standalone tests and recovery orchestration.
    #[allow(dead_code)]
    pub async fn load<P: AsRef<Path>>(path: P, db: &Db) -> Result<Option<(usize, u64)>, io::Error> {
        let Some(loaded) = Self::read_file(path).await? else {
            return Ok(None);
        };

        let mut restored = 0usize;
        for entry in loaded.entries {
            let before_key = entry.key.clone();
            let had_exp = entry.expires_at_unix_ms.is_some();
            db.restore_snapshot_entry(entry)
                .await
                .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e.to_string()))?;
            // Count keys that were not already expired on disk.
            if !had_exp || db.exists(&[before_key]).await == 1 {
                restored += 1;
            }
        }
        db.set_applied_seq(loaded.snapshot_seq).await;
        Ok(Some((restored, loaded.snapshot_seq)))
    }
}

fn temp_path_for(target: &Path) -> PathBuf {
    let mut os = target.as_os_str().to_os_string();
    os.push(".tmp");
    PathBuf::from(os)
}

fn encode_snapshot(snapshot: &DbSnapshot) -> Result<Vec<u8>, io::Error> {
    let mut payload = Vec::with_capacity(24 + snapshot.entries.len() * 32);
    payload.extend_from_slice(RDB_MAGIC_V2);
    payload.extend_from_slice(&snapshot.snapshot_seq.to_le_bytes());
    payload.extend_from_slice(&(snapshot.entries.len() as u64).to_le_bytes());

    for entry in &snapshot.entries {
        let key_bytes = entry.key.as_bytes();
        let val_bytes = entry.value.as_bytes();

        if key_bytes.len() > MAX_VALUE_LEN || val_bytes.len() > MAX_VALUE_LEN {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "RDB entry exceeds maximum allowed length of {} bytes",
                    MAX_VALUE_LEN
                ),
            ));
        }

        payload.extend_from_slice(&(key_bytes.len() as u64).to_le_bytes());
        payload.extend_from_slice(key_bytes);

        payload.extend_from_slice(&(val_bytes.len() as u64).to_le_bytes());
        payload.extend_from_slice(val_bytes);

        match entry.expires_at_unix_ms {
            Some(exp_ms) => {
                payload.push(1u8);
                payload.extend_from_slice(&exp_ms.to_le_bytes());
            }
            None => {
                payload.push(0u8);
            }
        }
    }

    let checksum = crc32(&payload);
    payload.extend_from_slice(&checksum.to_le_bytes());
    Ok(payload)
}

fn sync_parent_dir(target_path: &Path) -> Result<(), io::Error> {
    if let Some(parent) = target_path.parent() {
        let dir_path = if parent.as_os_str().is_empty() {
            Path::new(".")
        } else {
            parent
        };
        if let Ok(dir) = File::open(dir_path) {
            dir.sync_all()?;
        }
    }
    Ok(())
}

fn write_snapshot_atomic(target_path: &Path, snapshot: &DbSnapshot) -> Result<usize, io::Error> {
    let encoded = encode_snapshot(snapshot)?;
    let tmp_path = temp_path_for(target_path);

    let write_result = (|| -> Result<(), io::Error> {
        let file = File::create(&tmp_path)?;
        let mut writer = BufWriter::new(file);
        writer.write_all(&encoded)?;
        writer.flush()?;
        writer.get_ref().sync_all()?;
        Ok(())
    })();

    if let Err(err) = write_result {
        let _ = fs::remove_file(&tmp_path);
        return Err(err);
    }

    fs::rename(&tmp_path, target_path)?;
    sync_parent_dir(target_path)?;
    Ok(snapshot.entries.len())
}

fn read_u64_le<R: Read>(reader: &mut R) -> Result<u64, io::Error> {
    let mut buf = [0u8; 8];
    reader.read_exact(&mut buf)?;
    Ok(u64::from_le_bytes(buf))
}

fn read_string<R: Read>(reader: &mut R, remaining_bytes: usize) -> Result<String, io::Error> {
    let len_u64 = read_u64_le(reader)?;
    let len = usize::try_from(len_u64).map_err(|_| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            "RDB string length overflows usize",
        )
    })?;
    if len > MAX_VALUE_LEN {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "RDB string exceeds maximum allowed length of {} bytes",
                MAX_VALUE_LEN
            ),
        ));
    }
    if len > remaining_bytes {
        return Err(io::Error::new(
            io::ErrorKind::UnexpectedEof,
            "RDB string truncated before end of payload",
        ));
    }
    let mut bytes = vec![0u8; len];
    reader.read_exact(&mut bytes)?;
    String::from_utf8(bytes)
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "Invalid UTF-8 in RDB file"))
}

fn decode_snapshot(bytes: &[u8]) -> Result<LoadedRdb, io::Error> {
    const MIN_LEN: usize = 8 + 8 + 8 + 4;
    if bytes.len() < MIN_LEN {
        return Err(io::Error::new(
            io::ErrorKind::UnexpectedEof,
            "RDB file is truncated or empty",
        ));
    }

    let (payload, checksum_bytes) = bytes.split_at(bytes.len() - 4);
    let expected_crc = u32::from_le_bytes(
        checksum_bytes
            .try_into()
            .expect("checksum slice is 4 bytes"),
    );

    if &payload[..8] == RDB_MAGIC_V1 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "Unsupported legacy RDB v1 format (OXRDB001 lacks snapshot sequence number and checksum); refuse unsafe recovery",
        ));
    }
    if &payload[..8] != RDB_MAGIC_V2 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "Invalid RDB magic header",
        ));
    }

    let actual_crc = crc32(payload);
    if actual_crc != expected_crc {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "RDB checksum mismatch (expected {:08x}, got {:08x})",
                expected_crc, actual_crc
            ),
        ));
    }

    let mut cursor = Cursor::new(&payload[8..]);
    let snapshot_seq = read_u64_le(&mut cursor)?;
    let count_u64 = read_u64_le(&mut cursor)?;
    let count = usize::try_from(count_u64).map_err(|_| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            "RDB entry count overflows usize",
        )
    })?;

    let mut entries = Vec::with_capacity(count.min(4096));
    for _ in 0..count {
        let rem = payload[8..]
            .len()
            .saturating_sub(cursor.position() as usize);
        let key = read_string(&mut cursor, rem)?;
        let rem = payload[8..]
            .len()
            .saturating_sub(cursor.position() as usize);
        let value = read_string(&mut cursor, rem)?;

        let mut has_expiry = [0u8; 1];
        cursor.read_exact(&mut has_expiry)?;

        let expires_at_unix_ms = match has_expiry[0] {
            0 => None,
            1 => Some(read_u64_le(&mut cursor)?),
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
            expires_at_unix_ms,
        });
    }

    if cursor.position() as usize != payload[8..].len() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "RDB file contains unexpected trailing bytes",
        ));
    }

    Ok(LoadedRdb {
        snapshot_seq,
        entries,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::{Duration, SystemTime, UNIX_EPOCH};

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
        db.set("user:1".into(), "yudha".into()).await.unwrap();
        db.set_with_ttl("session:1".into(), "tok".into(), Some(120))
            .await
            .unwrap();
        db.set_with_ttl("expired:1".into(), "gone".into(), Some(0))
            .await
            .unwrap();
        db.set_applied_seq(42).await;

        let handle = saver.bgsave(&db).await.expect("bgsave should start");
        let saved = handle.await.unwrap().expect("bgsave write should succeed");
        assert_eq!(saved, 2);
        assert!(!saver.is_saving());
        assert!(path.exists());
        assert!(!tmp_path.exists());

        let restored_db = Db::new();
        let (loaded, seq) = RdbSaver::load(&path, &restored_db).await.unwrap().unwrap();
        assert_eq!(loaded, 2);
        assert_eq!(seq, 42);
        assert_eq!(restored_db.applied_seq().await, 42);
        assert_eq!(restored_db.get("user:1").await.as_deref(), Some("yudha"));
        assert_eq!(restored_db.get("session:1").await.as_deref(), Some("tok"));
        assert!(restored_db.ttl("session:1").await > 0);
        assert_eq!(restored_db.get("expired:1").await, None);

        let _ = fs::remove_file(&path);
    }

    #[tokio::test]
    async fn bgsave_rejects_actual_competing_bgsave_requests() {
        let path = unique_rdb_path("competing");
        let saver = RdbSaver::new(&path);
        let db = Db::new();
        db.set("k".into(), "v".into()).await.unwrap();

        // Start an actual delayed background save worker.
        let handle = saver
            .bgsave_with_worker_delay(&db, Duration::from_millis(80))
            .await
            .expect("first bgsave should start");

        // A competing real BGSAVE request while the first is in flight must be rejected.
        let err = saver.bgsave(&db).await.unwrap_err();
        assert_eq!(err, "Background save already in progress");

        let saved = handle.await.unwrap().unwrap();
        assert_eq!(saved, 1);
        assert!(!saver.is_saving());

        // After completion, a subsequent BGSAVE succeeds cleanly.
        let handle2 = saver
            .bgsave(&db)
            .await
            .expect("subsequent bgsave should start");
        assert_eq!(handle2.await.unwrap().unwrap(), 1);

        let _ = fs::remove_file(&path);
    }

    #[tokio::test]
    async fn bgsave_captures_point_in_time_without_blocking_writes() {
        let path = unique_rdb_path("pit");
        let saver = RdbSaver::new(&path);
        let db = Db::new();
        db.set("snap".into(), "before".into()).await.unwrap();

        let handle = saver
            .bgsave_with_worker_delay(&db, Duration::from_millis(40))
            .await
            .unwrap();
        // Immediately mutate the database while the background thread writes to disk.
        db.set("snap".into(), "after".into()).await.unwrap();
        db.set("new_key".into(), "concurrent_write".into())
            .await
            .unwrap();

        let saved = handle.await.unwrap().unwrap();
        assert_eq!(saved, 1);

        let restored = Db::new();
        RdbSaver::load(&path, &restored).await.unwrap();
        assert_eq!(restored.get("snap").await.as_deref(), Some("before"));
        assert_eq!(restored.get("new_key").await, None);

        let _ = fs::remove_file(&path);
    }

    #[tokio::test]
    async fn reg_03_worker_delay_does_not_extend_snapshot_deadlines() {
        let path = unique_rdb_path("deadline_delay");
        let saver = RdbSaver::new(&path);
        let db = Db::new();
        db.set_with_ttl("short".into(), "val".into(), Some(10))
            .await
            .unwrap();

        let capture_snapshot = db.snapshot().await;
        let captured_deadline = capture_snapshot.entries[0].expires_at_unix_ms.unwrap();

        // Delay the background worker by 150ms; the persisted deadline must stay pinned
        // to the original capture deadline and NOT be shifted forward by the delay.
        let handle = saver
            .bgsave_with_worker_delay(&db, Duration::from_millis(150))
            .await
            .unwrap();
        handle.await.unwrap().unwrap();

        let loaded = RdbSaver::read_file(&path).await.unwrap().unwrap();
        assert_eq!(loaded.entries.len(), 1);
        assert_eq!(
            loaded.entries[0].expires_at_unix_ms,
            Some(captured_deadline)
        );

        let _ = fs::remove_file(&path);
    }

    #[tokio::test]
    async fn reg_02_max_value_len_roundtrips_through_rdb() {
        let path = unique_rdb_path("max_val");
        let saver = RdbSaver::new(&path);
        let db = Db::new();
        let exact = "x".repeat(MAX_VALUE_LEN);
        db.set("big".into(), exact.clone()).await.unwrap();

        let handle = saver.bgsave(&db).await.unwrap();
        assert_eq!(handle.await.unwrap().unwrap(), 1);

        let restored = Db::new();
        let (count, _) = RdbSaver::load(&path, &restored).await.unwrap().unwrap();
        assert_eq!(count, 1);
        assert_eq!(restored.strlen("big").await, MAX_VALUE_LEN as i64);

        let _ = fs::remove_file(&path);
    }

    #[tokio::test]
    async fn p_06_rejects_corrupted_truncated_and_legacy_rdb_files() {
        let path = unique_rdb_path("corrupt");
        let saver = RdbSaver::new(&path);
        let db = Db::new();
        db.set("a".into(), "1".into()).await.unwrap();
        saver.bgsave(&db).await.unwrap().await.unwrap().unwrap();

        let orig = fs::read(&path).unwrap();

        // 1. Bit flip triggers CRC mismatch.
        let mut flipped = orig.clone();
        flipped[10] ^= 0x01;
        fs::write(&path, &flipped).unwrap();
        assert!(RdbSaver::read_file(&path).await.is_err());

        // 2. Truncated file fails closed.
        fs::write(&path, &orig[..orig.len() - 5]).unwrap();
        assert!(RdbSaver::read_file(&path).await.is_err());

        // 3. Legacy v1 header fails closed with explicit diagnostic.
        let mut legacy = orig.clone();
        legacy[..8].copy_from_slice(RDB_MAGIC_V1);
        fs::write(&path, &legacy).unwrap();
        let err = RdbSaver::read_file(&path).await.unwrap_err();
        assert!(err.to_string().contains("legacy RDB v1"));

        let _ = fs::remove_file(&path);
    }
}
