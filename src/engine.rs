use std::fmt;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use tokio::sync::Mutex;

use crate::aof::Aof;
use crate::db::{Db, DbConfig, DbError, PreparedMutation, is_deterministic_aof_command};
use crate::rdb::RdbSaver;

/// Summary returned after successful fail-closed startup recovery.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RecoveryReport {
    pub rdb_entries_loaded: usize,
    pub rdb_snapshot_seq: Option<u64>,
    pub aof_records_replayed: usize,
    pub aof_records_skipped: usize,
    pub final_seq: u64,
}

#[derive(Debug)]
pub enum EngineError {
    Db(DbError),
    Persistence(io::Error),
    Recovery(String),
}

impl fmt::Display for EngineError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            EngineError::Db(e) => write!(f, "{}", e),
            EngineError::Persistence(e) => write!(f, "persistence error: {}", e),
            EngineError::Recovery(msg) => write!(f, "recovery error: {}", msg),
        }
    }
}

impl std::error::Error for EngineError {}

impl From<DbError> for EngineError {
    fn from(err: DbError) -> Self {
        EngineError::Db(err)
    }
}

/// Authoritative storage engine coordinating in-memory [`Db`], durable [`Aof`],
/// and background [`RdbSaver`] snapshots under a single mutation linearization gate.
///
/// ## Linearization & Concurrency Model
/// - **Reads** (`get`, `mget`, `exists`, `ttl`, `strlen`, `keys`, `dbsize`) bypass
///   `mutation_gate` and execute concurrently under `Db`'s shared `RwLock::read()`.
/// - **Mutations** acquire `mutation_gate` and execute a 3-phase protocol:
///   1. **Plan & Admit** (brief `Db` read lock): validate sizes, arithmetic, strict
///      capacity admission, exact eviction victims, and absolute expiration deadlines.
///   2. **Persist** (no `Db` lock held): write CRC-32 framed AOF v2 record with
///      monotonic `seq` and call `flush` + `sync_data` (`fdatasync`). On failure,
///      partial writes are truncated back or the AOF enters fail-closed faulted state,
///      and `Db` is never mutated.
///   3. **Commit** (brief `Db` write lock): apply the pre-validated mutation + exact
///      eviction victims and advance `applied_seq = seq`.
/// - **Snapshots (`BGSAVE`)** capture `(applied_seq, entries_with_abs_deadlines)` under
///   a brief `Db` read lock and persist `OXRDB002` atomically on Tokio's blocking pool.
#[derive(Clone)]
pub struct StorageEngine {
    db: Db,
    aof: Aof,
    rdb: RdbSaver,
    mutation_gate: Arc<Mutex<()>>,
}

impl StorageEngine {
    /// Recover persisted state with fail-closed validation and open the engine.
    ///
    /// Missing files on a fresh install succeed cleanly (`final_seq = 0`).
    /// Any corrupted, truncated, unreadable, legacy-incompatible, sequence-gapped,
    /// or over-capacity recovery state fails closed without modifying existing files.
    pub async fn open<P1: AsRef<Path>, P2: AsRef<Path>>(
        rdb_path: P1,
        aof_path: P2,
        config: DbConfig,
    ) -> Result<(Self, RecoveryReport), EngineError> {
        let rdb_path_buf: PathBuf = rdb_path.as_ref().to_path_buf();
        let aof_path_buf: PathBuf = aof_path.as_ref().to_path_buf();

        let db = Db::with_config(config);

        // 1. Validate & load RDB snapshot if present (fail closed on any error).
        let loaded_rdb = RdbSaver::read_file(&rdb_path_buf).await.map_err(|e| {
            EngineError::Recovery(format!("failed to load RDB {:?}: {}", rdb_path_buf, e))
        })?;

        // 2. Validate ALL AOF records if present (fail closed on any error).
        let loaded_aof = Aof::read_records(&aof_path_buf).await.map_err(|e| {
            EngineError::Recovery(format!("failed to load AOF {:?}: {}", aof_path_buf, e))
        })?;

        let mut rdb_entries_loaded = 0usize;
        let mut rdb_snapshot_seq = None;
        let mut aof_records_replayed = 0usize;
        let mut aof_records_skipped = 0usize;

        let base_seq = if let Some(rdb_data) = loaded_rdb {
            let snap_seq = rdb_data.snapshot_seq;
            for entry in rdb_data.entries {
                let key_copy = entry.key.clone();
                let had_exp = entry.expires_at_unix_ms.is_some();
                db.restore_snapshot_entry(entry)
                    .await
                    .map_err(|e| EngineError::Recovery(format!("invalid RDB entry: {}", e)))?;
                if !had_exp || db.exists(&[key_copy]).await == 1 {
                    rdb_entries_loaded += 1;
                }
            }
            db.set_applied_seq(snap_seq).await;
            rdb_snapshot_seq = Some(snap_seq);
            snap_seq
        } else {
            0
        };

        let mut final_seq = base_seq;

        if let Some(records) = loaded_aof
            && !records.is_empty()
        {
            let first_seq = records.first().expect("non-empty").seq;
            let last_aof_seq = records.last().expect("non-empty").seq;

            if rdb_snapshot_seq.is_none() {
                if first_seq != 1 {
                    return Err(EngineError::Recovery(format!(
                        "AOF {:?} starts at seq={} without an accompanying RDB snapshot covering seq 1..={}",
                        aof_path_buf,
                        first_seq,
                        first_seq - 1
                    )));
                }
            } else {
                // Verify strict sequence continuity between RDB checkpoint and AOF tail.
                if first_seq > base_seq + 1 {
                    return Err(EngineError::Recovery(format!(
                        "recovery sequence gap: RDB snapshot_seq={} but AOF starts at seq={}",
                        base_seq, first_seq
                    )));
                }
                if last_aof_seq < base_seq {
                    return Err(EngineError::Recovery(format!(
                        "inconsistent persistence state: RDB snapshot_seq={} is ahead of AOF last seq={}",
                        base_seq, last_aof_seq
                    )));
                }
            }

            for rec in records {
                if rec.seq <= base_seq {
                    aof_records_skipped += 1;
                    continue;
                }
                if !is_deterministic_aof_command(&rec.cmd_args) {
                    let op = rec.cmd_args.first().map(String::as_str).unwrap_or("");
                    return Err(EngineError::Recovery(format!(
                        "AOF seq={} contains legacy state-dependent command '{}' which cannot be deterministically recovered under expiration semantics; archive or migrate legacy OXAOF2 files via an up-to-date snapshot before upgrading",
                        rec.seq, op
                    )));
                }
                db.apply_recovered_record(rec.seq, &rec.evicted_keys, &rec.cmd_args)
                    .await
                    .map_err(|e| {
                        EngineError::Recovery(format!("AOF replay error at seq={}: {}", rec.seq, e))
                    })?;
                aof_records_replayed += 1;
                final_seq = rec.seq;
            }
        }

        // 3. Validate that the faithfully recovered live dataset fits the configured limits.
        // Fail closed rather than silently discarding persisted user data or violating limits.
        db.validate_capacity_after_recovery()
            .await
            .map_err(|e| EngineError::Recovery(e.to_string()))?;

        // 4. Only after recovery succeeds do we open the AOF handle for live appends.
        let aof = Aof::new(&aof_path_buf)
            .await
            .map_err(EngineError::Persistence)?;
        let rdb = RdbSaver::new(&rdb_path_buf);

        let report = RecoveryReport {
            rdb_entries_loaded,
            rdb_snapshot_seq,
            aof_records_replayed,
            aof_records_skipped,
            final_seq,
        };

        let engine = Self {
            db,
            aof,
            rdb,
            mutation_gate: Arc::new(Mutex::new(())),
        };
        Ok((engine, report))
    }

    pub fn db(&self) -> &Db {
        &self.db
    }

    #[allow(dead_code)]
    pub fn aof(&self) -> &Aof {
        &self.aof
    }

    #[allow(dead_code)]
    pub fn rdb(&self) -> &RdbSaver {
        &self.rdb
    }

    /// Persist then commit a prepared mutation while `mutation_gate` is already held.
    async fn persist_and_commit(&self, prepared: &PreparedMutation) -> Result<u64, EngineError> {
        let next_seq = self.db.applied_seq().await + 1;
        let cmd_tokens = prepared.to_aof_command();
        self.aof
            .append_record(next_seq, prepared.evicted_keys(), &cmd_tokens)
            .await
            .map_err(EngineError::Persistence)?;
        self.db.commit_prepared(prepared, Some(next_seq)).await;
        Ok(next_seq)
    }

    pub async fn set(
        &self,
        key: String,
        value: String,
        ttl_secs: Option<u64>,
    ) -> Result<(), EngineError> {
        let _gate = self.mutation_gate.lock().await;
        let prepared = self.db.plan_set(key, value, ttl_secs).await?;
        self.persist_and_commit(&prepared).await?;
        Ok(())
    }

    #[cfg(test)]
    pub async fn set_with_ttl_ms(
        &self,
        key: String,
        value: String,
        ttl_ms: u64,
    ) -> Result<(), EngineError> {
        let _gate = self.mutation_gate.lock().await;
        let prepared = self.db.plan_set_with_ttl_ms(key, value, ttl_ms).await?;
        self.persist_and_commit(&prepared).await?;
        Ok(())
    }

    pub async fn mset(&self, pairs: &[(String, String)]) -> Result<(), EngineError> {
        let _gate = self.mutation_gate.lock().await;
        let prepared = self.db.plan_mset(pairs).await?;
        self.persist_and_commit(&prepared).await?;
        Ok(())
    }

    pub async fn del(&self, keys: &[String]) -> Result<i64, EngineError> {
        let _gate = self.mutation_gate.lock().await;
        let Some(prepared) = self.db.plan_del(keys).await else {
            return Ok(0);
        };
        let count = match &prepared {
            PreparedMutation::Del { deleted_count, .. } => *deleted_count,
            _ => unreachable!(),
        };
        self.persist_and_commit(&prepared).await?;
        Ok(count)
    }

    pub async fn incrby(&self, key: String, delta: i64) -> Result<i64, EngineError> {
        let _gate = self.mutation_gate.lock().await;
        let prepared = self.db.plan_incrby(key, delta).await?;
        let new_num = match &prepared {
            PreparedMutation::IncrBy { new_num, .. } => *new_num,
            _ => unreachable!(),
        };
        self.persist_and_commit(&prepared).await?;
        Ok(new_num)
    }

    pub async fn decrby(&self, key: String, delta: i64) -> Result<i64, EngineError> {
        let _gate = self.mutation_gate.lock().await;
        let prepared = self.db.plan_decrby(key, delta).await?;
        let new_num = match &prepared {
            PreparedMutation::DecrBy { new_num, .. } => *new_num,
            _ => unreachable!(),
        };
        self.persist_and_commit(&prepared).await?;
        Ok(new_num)
    }

    pub async fn append(&self, key: String, suffix: String) -> Result<i64, EngineError> {
        let _gate = self.mutation_gate.lock().await;
        let prepared = self.db.plan_append(key, suffix).await?;
        let new_len = match &prepared {
            PreparedMutation::Append { new_len, .. } => *new_len,
            _ => unreachable!(),
        };
        self.persist_and_commit(&prepared).await?;
        Ok(new_len)
    }

    pub async fn expire(&self, key: &str, seconds: u64) -> Result<i64, EngineError> {
        let _gate = self.mutation_gate.lock().await;
        let Some(prepared) = self.db.plan_expire(key, seconds).await else {
            return Ok(0);
        };
        self.persist_and_commit(&prepared).await?;
        Ok(1)
    }

    pub async fn persist(&self, key: &str) -> Result<i64, EngineError> {
        let _gate = self.mutation_gate.lock().await;
        let Some(prepared) = self.db.plan_persist(key).await else {
            return Ok(0);
        };
        self.persist_and_commit(&prepared).await?;
        Ok(1)
    }

    pub async fn flushdb(&self) -> Result<(), EngineError> {
        let _gate = self.mutation_gate.lock().await;
        let prepared = self.db.plan_flushdb();
        self.persist_and_commit(&prepared).await?;
        Ok(())
    }

    pub async fn bgsave(
        &self,
    ) -> Result<tokio::task::JoinHandle<Result<usize, io::Error>>, &'static str> {
        self.rdb.bgsave(&self.db).await
    }

    /// Actively purge expired keys from memory, serialized on `mutation_gate`
    /// so the background reaper never races with an in-flight mutation commit
    /// while preserving strict lock ordering (`mutation_gate` -> `Db::inner`).
    pub async fn purge_expired(&self) -> usize {
        let _gate = self.mutation_gate.lock().await;
        self.db.purge_expired().await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::aof::AofFaultMode;
    use crate::db::EvictionPolicy;
    use std::time::{SystemTime, UNIX_EPOCH};

    fn unique_paths(label: &str) -> (PathBuf, PathBuf) {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let dir = std::env::temp_dir().join(format!("oxide_kv_eng_{}_{}", label, nanos));
        std::fs::create_dir_all(&dir).unwrap();
        (dir.join("dump.rdb"), dir.join("appendonly.aof"))
    }

    fn cleanup_paths(rdb: &Path, aof: &Path) {
        let _ = std::fs::remove_file(rdb);
        let _ = std::fs::remove_file(aof);
        if let Some(parent) = rdb.parent() {
            let _ = std::fs::remove_dir(parent);
        }
    }

    // -------------------------------------------------------------------------
    // NEW-01: RDB + AOF No Double Replay (INCRBY and APPEND)
    // -------------------------------------------------------------------------

    #[tokio::test]
    async fn new_01_combined_rdb_aof_recovery_does_not_double_replay_incrby_or_append() {
        let (rdb_path, aof_path) = unique_paths("new01");

        {
            let (engine, _) = StorageEngine::open(&rdb_path, &aof_path, DbConfig::default())
                .await
                .unwrap();

            assert_eq!(engine.incrby("counter".into(), 10).await.unwrap(), 10);
            assert_eq!(engine.incrby("counter".into(), 5).await.unwrap(), 15);
            assert_eq!(engine.append("log".into(), "foo".into()).await.unwrap(), 3);
            assert_eq!(engine.append("log".into(), "-bar".into()).await.unwrap(), 7);

            // Take BGSAVE snapshot at seq=4 and wait for completion.
            let handle = engine.bgsave().await.unwrap();
            let saved = handle.await.unwrap().unwrap();
            assert_eq!(saved, 2);

            // Execute post-snapshot non-idempotent mutations (seq=5, seq=6).
            assert_eq!(engine.incrby("counter".into(), 2).await.unwrap(), 17);
            assert_eq!(
                engine.append("log".into(), "-baz".into()).await.unwrap(),
                11
            );
        }

        // Restart and recover from both RDB and AOF.
        let (recovered, report) = StorageEngine::open(&rdb_path, &aof_path, DbConfig::default())
            .await
            .unwrap();

        assert_eq!(report.rdb_snapshot_seq, Some(4));
        assert_eq!(report.aof_records_skipped, 4);
        assert_eq!(report.aof_records_replayed, 2);
        assert_eq!(report.final_seq, 6);

        // Must be 17 (NOT 32!) and "foo-bar-baz" (NOT "foo-barfoo-bar-baz"!).
        assert_eq!(recovered.db().get("counter").await.as_deref(), Some("17"));
        assert_eq!(
            recovered.db().get("log").await.as_deref(),
            Some("foo-bar-baz")
        );

        cleanup_paths(&rdb_path, &aof_path);
    }

    // -------------------------------------------------------------------------
    // NEW-03: Eviction Recovery Equivalence + Over-Capacity Restart Handling
    // -------------------------------------------------------------------------

    #[tokio::test]
    async fn new_03_eviction_recovery_equivalence_without_persisting_gets() {
        let (rdb_path, aof_path) = unique_paths("new03");
        let cfg = DbConfig {
            max_memory_bytes: None,
            max_keys: Some(2),
            eviction_policy: EvictionPolicy::AllKeysLru,
        };

        {
            let (engine, _) = StorageEngine::open(&rdb_path, &aof_path, cfg)
                .await
                .unwrap();

            engine.set("A".into(), "1".into(), None).await.unwrap();
            engine.set("B".into(), "2".into(), None).await.unwrap();
            // Touch A via read lock (NOT persisted to AOF).
            assert_eq!(engine.db().get("A").await.as_deref(), Some("1"));
            // Inserting C must evict B and persist that exact eviction outcome in AOF.
            engine.set("C".into(), "3".into(), None).await.unwrap();

            assert_eq!(engine.db().get("A").await.as_deref(), Some("1"));
            assert_eq!(engine.db().get("C").await.as_deref(), Some("3"));
            assert_eq!(engine.db().get("B").await, None);
        }

        // Restart with the same config -> must recover exact {A, C} with B absent.
        let (recovered, _) = StorageEngine::open(&rdb_path, &aof_path, cfg)
            .await
            .unwrap();
        assert_eq!(recovered.db().get("A").await.as_deref(), Some("1"));
        assert_eq!(recovered.db().get("C").await.as_deref(), Some("3"));
        assert_eq!(recovered.db().get("B").await, None);

        // Restart with a tighter config (max_keys=1) -> fails closed explicitly rather
        // than silently discarding persisted keys or violating the limit.
        let tighter = DbConfig {
            max_memory_bytes: None,
            max_keys: Some(1),
            eviction_policy: EvictionPolicy::AllKeysLru,
        };
        let err = StorageEngine::open(&rdb_path, &aof_path, tighter)
            .await
            .err()
            .expect("must fail closed when recovered state exceeds capacity");
        assert!(err.to_string().contains("exceeds configured limits"));

        cleanup_paths(&rdb_path, &aof_path);
    }

    // -------------------------------------------------------------------------
    // P-02: Authoritative Concurrent Mutation Ordering & Recovery Equivalence
    // -------------------------------------------------------------------------

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn p_02_concurrent_mutations_and_bgsave_preserve_exact_recovery_equivalence() {
        tokio::time::timeout(std::time::Duration::from_secs(15), async {
            let (rdb_path, aof_path) = unique_paths("p02");
            let (engine, _) = StorageEngine::open(&rdb_path, &aof_path, DbConfig::default())
                .await
                .unwrap();

            let mut handles = Vec::new();
            for worker in 0..4usize {
                let eng = engine.clone();
                handles.push(tokio::spawn(async move {
                    for i in 0..20usize {
                        eng.set("shared".into(), format!("w{}-{}", worker, i), None)
                            .await
                            .unwrap();
                        eng.incrby("total".into(), 1).await.unwrap();
                        eng.append("trace".into(), format!("{},", worker))
                            .await
                            .unwrap();
                        if worker == 0 && i == 10 {
                            let h = eng.bgsave().await.expect("bgsave must start");
                            let saved = h
                                .await
                                .expect("bgsave worker task panicked")
                                .expect("bgsave I/O failed");
                            assert!(saved > 0, "bgsave must snapshot active keys");
                        }
                    }
                }));
            }

            // Concurrent readers running alongside contended mutations and BGSAVE.
            for _ in 0..2 {
                let eng = engine.clone();
                handles.push(tokio::spawn(async move {
                    for _ in 0..40 {
                        let _ = eng.db().get("shared").await;
                        let _ = eng.db().get("total").await;
                    }
                }));
            }

            for h in handles {
                h.await.unwrap();
            }

            let live_shared = engine.db().get("shared").await;
            let live_total = engine.db().get("total").await;
            let live_trace = engine.db().get("trace").await;
            let live_seq = engine.db().applied_seq().await;

            assert_eq!(live_total.as_deref(), Some("80"));
            drop(engine);

            // Recover and assert bit-for-bit equivalence with final live state,
            // explicitly verifying the RDB snapshot sequence was loaded.
            let (recovered, report) =
                StorageEngine::open(&rdb_path, &aof_path, DbConfig::default())
                    .await
                    .unwrap();
            let snap_seq = report
                .rdb_snapshot_seq
                .expect("recovery must include the RDB snapshot created during concurrent writes");
            assert!(snap_seq > 0 && snap_seq <= live_seq);
            assert_eq!(report.aof_records_skipped as u64, snap_seq);
            assert_eq!(report.aof_records_replayed as u64, live_seq - snap_seq);
            assert_eq!(report.final_seq, live_seq);
            assert_eq!(recovered.db().get("shared").await, live_shared);
            assert_eq!(recovered.db().get("total").await, live_total);
            assert_eq!(recovered.db().get("trace").await, live_trace);

            cleanup_paths(&rdb_path, &aof_path);
        })
        .await
        .expect("concurrent mutation ordering test timed out");
    }

    // -------------------------------------------------------------------------
    // P-03: Persistence Failure Handling & Failure Injection
    // -------------------------------------------------------------------------

    #[tokio::test]
    async fn p_03_persistence_failure_does_not_mutate_memory_or_acknowledge() {
        let (rdb_path, aof_path) = unique_paths("p03");
        let (engine, _) = StorageEngine::open(&rdb_path, &aof_path, DbConfig::default())
            .await
            .unwrap();

        engine
            .set("k".into(), "initial".into(), None)
            .await
            .unwrap();
        assert_eq!(engine.db().applied_seq().await, 1);

        // 1. Injected sync failure -> rolled back cleanly, memory unchanged, client gets Err.
        engine.aof().set_next_fault(AofFaultMode::FailOnSync).await;
        assert!(matches!(
            engine.set("k".into(), "lost".into(), None).await,
            Err(EngineError::Persistence(_))
        ));
        assert_eq!(engine.db().get("k").await.as_deref(), Some("initial"));
        assert_eq!(engine.db().applied_seq().await, 1);

        // 2. Subsequent write succeeds after clean rollback.
        engine
            .set("k".into(), "committed".into(), None)
            .await
            .unwrap();
        assert_eq!(engine.db().get("k").await.as_deref(), Some("committed"));
        assert_eq!(engine.db().applied_seq().await, 2);

        // 3. Partial write + rollback failure -> AOF enters fail-closed faulted state.
        engine
            .aof()
            .set_next_fault(AofFaultMode::FailAfterPartialWriteAndRollbackFail)
            .await;
        assert!(matches!(
            engine.incrby("cnt".into(), 1).await,
            Err(EngineError::Persistence(_))
        ));
        assert_eq!(engine.db().get("cnt").await, None);
        assert_eq!(engine.db().applied_seq().await, 2);

        // Subsequent writes fail closed while AOF is faulted.
        assert!(matches!(
            engine.set("other".into(), "v".into(), None).await,
            Err(EngineError::Persistence(_))
        ));
        assert_eq!(engine.db().get("other").await, None);

        cleanup_paths(&rdb_path, &aof_path);
    }

    // -------------------------------------------------------------------------
    // P-06: Fail-Closed Startup Recovery on Corrupted / Inconsistent Files
    // -------------------------------------------------------------------------

    #[tokio::test]
    async fn p_06_fail_closed_on_corrupted_truncated_or_inconsistent_files() {
        let (rdb_path, aof_path) = unique_paths("p06");

        // Create valid RDB at seq=2 and valid AOF seq=1..=2.
        {
            let (engine, _) = StorageEngine::open(&rdb_path, &aof_path, DbConfig::default())
                .await
                .unwrap();
            engine.set("a".into(), "1".into(), None).await.unwrap();
            engine.set("b".into(), "2".into(), None).await.unwrap();
            engine.bgsave().await.unwrap().await.unwrap().unwrap();
        }

        let orig_aof = std::fs::read(&aof_path).unwrap();
        let orig_rdb = std::fs::read(&rdb_path).unwrap();

        // 1. Truncated AOF must fail closed and NOT modify the file.
        std::fs::write(&aof_path, &orig_aof[..orig_aof.len() - 4]).unwrap();
        assert!(matches!(
            StorageEngine::open(&rdb_path, &aof_path, DbConfig::default()).await,
            Err(EngineError::Recovery(_))
        ));
        assert_eq!(std::fs::read(&aof_path).unwrap().len(), orig_aof.len() - 4);

        // 2. Restore AOF, corrupt RDB -> must fail closed.
        std::fs::write(&aof_path, &orig_aof).unwrap();
        let mut bad_rdb = orig_rdb.clone();
        bad_rdb[12] ^= 0xFF;
        std::fs::write(&rdb_path, &bad_rdb).unwrap();
        assert!(matches!(
            StorageEngine::open(&rdb_path, &aof_path, DbConfig::default()).await,
            Err(EngineError::Recovery(_))
        ));

        // 3. Restore RDB (seq=2), pair with stale AOF containing only seq=1 -> must fail closed.
        std::fs::write(&rdb_path, &orig_rdb).unwrap();
        let first_line_end = orig_aof.iter().position(|&b| b == b'\n').unwrap() + 1;
        std::fs::write(&aof_path, &orig_aof[..first_line_end]).unwrap();
        let err = StorageEngine::open(&rdb_path, &aof_path, DbConfig::default())
            .await
            .err()
            .expect("stale AOF behind RDB must fail closed");
        assert!(err.to_string().contains("inconsistent persistence state"));

        cleanup_paths(&rdb_path, &aof_path);
    }

    // -------------------------------------------------------------------------
    // Batch 3.2 Regression Tests: TTL-R01 .. TTL-R08 (B31-01 & B31-03)
    // -------------------------------------------------------------------------

    #[tokio::test]
    async fn ttl_r01_set_ex_then_persist_survives_past_original_deadline_on_restart() {
        let (rdb_path, aof_path) = unique_paths("ttl_r01");
        {
            let (engine, _) = StorageEngine::open(&rdb_path, &aof_path, DbConfig::default())
                .await
                .unwrap();
            engine
                .set_with_ttl_ms("session".into(), "active".into(), 180)
                .await
                .unwrap();
            // Confirm key is active before calling PERSIST.
            assert_eq!(engine.db().exists(&["session".into()]).await, 1);
            assert_eq!(engine.persist("session").await.unwrap(), 1);
            assert_eq!(engine.db().ttl("session").await, -1);
            assert_eq!(engine.db().get("session").await.as_deref(), Some("active"));
        }

        // Wait past the original 180ms expiration deadline.
        tokio::time::sleep(std::time::Duration::from_millis(260)).await;

        let (recovered, _) = StorageEngine::open(&rdb_path, &aof_path, DbConfig::default())
            .await
            .unwrap();
        assert_eq!(
            recovered.db().get("session").await.as_deref(),
            Some("active")
        );
        assert_eq!(recovered.db().ttl("session").await, -1);

        cleanup_paths(&rdb_path, &aof_path);
    }

    #[tokio::test]
    async fn ttl_r02_set_ex_then_incrby_before_and_after_expiry_recovery() {
        let (rdb_path, aof_path) = unique_paths("ttl_r02");
        {
            let (engine, _) = StorageEngine::open(&rdb_path, &aof_path, DbConfig::default())
                .await
                .unwrap();

            // Key 1: INCRBY executed strictly BEFORE expiration -> must inherit TTL and expire.
            engine
                .set_with_ttl_ms("before_exp".into(), "100".into(), 180)
                .await
                .unwrap();
            assert_eq!(engine.db().exists(&["before_exp".into()]).await, 1);
            assert_eq!(engine.incrby("before_exp".into(), 5).await.unwrap(), 105);
            assert_eq!(engine.db().get("before_exp").await.as_deref(), Some("105"));
            assert!(engine.db().ttl("before_exp").await >= 0);

            // Key 2: INCRBY executed strictly AFTER expiration -> must create persistent key = 5.
            engine
                .set_with_ttl_ms("after_exp".into(), "100".into(), 60)
                .await
                .unwrap();
            tokio::time::sleep(std::time::Duration::from_millis(90)).await;
            assert_eq!(engine.db().exists(&["after_exp".into()]).await, 0);
            assert_eq!(engine.incrby("after_exp".into(), 5).await.unwrap(), 5);
            assert_eq!(engine.db().ttl("after_exp").await, -1);
        }

        // Wait past `before_exp`'s deadline as well.
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;

        let (recovered, _) = StorageEngine::open(&rdb_path, &aof_path, DbConfig::default())
            .await
            .unwrap();
        // Pre-expiry INCRBY must NOT resurrect as permanent "5".
        assert_eq!(recovered.db().get("before_exp").await, None);
        assert_eq!(recovered.db().ttl("before_exp").await, -2);
        // Post-expiry INCRBY must remain persistent "5".
        assert_eq!(recovered.db().get("after_exp").await.as_deref(), Some("5"));
        assert_eq!(recovered.db().ttl("after_exp").await, -1);

        cleanup_paths(&rdb_path, &aof_path);
    }

    #[tokio::test]
    async fn ttl_r03_set_ex_then_decrby_before_and_after_expiry_recovery() {
        let (rdb_path, aof_path) = unique_paths("ttl_r03");
        {
            let (engine, _) = StorageEngine::open(&rdb_path, &aof_path, DbConfig::default())
                .await
                .unwrap();

            engine
                .set_with_ttl_ms("before_exp".into(), "100".into(), 180)
                .await
                .unwrap();
            assert_eq!(engine.db().exists(&["before_exp".into()]).await, 1);
            assert_eq!(engine.decrby("before_exp".into(), 5).await.unwrap(), 95);

            engine
                .set_with_ttl_ms("after_exp".into(), "100".into(), 60)
                .await
                .unwrap();
            tokio::time::sleep(std::time::Duration::from_millis(90)).await;
            assert_eq!(engine.db().exists(&["after_exp".into()]).await, 0);
            assert_eq!(engine.decrby("after_exp".into(), 5).await.unwrap(), -5);
            assert_eq!(engine.db().ttl("after_exp").await, -1);
        }

        tokio::time::sleep(std::time::Duration::from_millis(200)).await;

        let (recovered, _) = StorageEngine::open(&rdb_path, &aof_path, DbConfig::default())
            .await
            .unwrap();
        assert_eq!(recovered.db().get("before_exp").await, None);
        assert_eq!(recovered.db().ttl("before_exp").await, -2);
        assert_eq!(recovered.db().get("after_exp").await.as_deref(), Some("-5"));
        assert_eq!(recovered.db().ttl("after_exp").await, -1);

        cleanup_paths(&rdb_path, &aof_path);
    }

    #[tokio::test]
    async fn ttl_r04_set_ex_then_append_before_and_after_expiry_recovery() {
        let (rdb_path, aof_path) = unique_paths("ttl_r04");
        {
            let (engine, _) = StorageEngine::open(&rdb_path, &aof_path, DbConfig::default())
                .await
                .unwrap();

            engine
                .set_with_ttl_ms("before_exp".into(), "hello".into(), 180)
                .await
                .unwrap();
            assert_eq!(engine.db().exists(&["before_exp".into()]).await, 1);
            assert_eq!(
                engine
                    .append("before_exp".into(), "_world".into())
                    .await
                    .unwrap(),
                11
            );

            engine
                .set_with_ttl_ms("after_exp".into(), "hello".into(), 60)
                .await
                .unwrap();
            tokio::time::sleep(std::time::Duration::from_millis(90)).await;
            assert_eq!(engine.db().exists(&["after_exp".into()]).await, 0);
            assert_eq!(
                engine
                    .append("after_exp".into(), "_fresh".into())
                    .await
                    .unwrap(),
                6
            );
            assert_eq!(engine.db().ttl("after_exp").await, -1);
        }

        tokio::time::sleep(std::time::Duration::from_millis(200)).await;

        let (recovered, _) = StorageEngine::open(&rdb_path, &aof_path, DbConfig::default())
            .await
            .unwrap();
        assert_eq!(recovered.db().get("before_exp").await, None);
        assert_eq!(recovered.db().ttl("before_exp").await, -2);
        assert_eq!(
            recovered.db().get("after_exp").await.as_deref(),
            Some("_fresh")
        );
        assert_eq!(recovered.db().ttl("after_exp").await, -1);

        cleanup_paths(&rdb_path, &aof_path);
    }

    #[tokio::test]
    async fn ttl_r05_set_ex_then_extend_expiration_survives_old_deadline_on_restart() {
        let (rdb_path, aof_path) = unique_paths("ttl_r05");
        {
            let (engine, _) = StorageEngine::open(&rdb_path, &aof_path, DbConfig::default())
                .await
                .unwrap();
            engine
                .set_with_ttl_ms("token".into(), "v1".into(), 180)
                .await
                .unwrap();
            assert_eq!(engine.db().exists(&["token".into()]).await, 1);
            // Extend expiration to 60 seconds before the original 180ms deadline passes.
            assert_eq!(engine.expire("token", 60).await.unwrap(), 1);
            assert!(engine.db().ttl("token").await > 30);
        }

        // Wait past the old 180ms deadline.
        tokio::time::sleep(std::time::Duration::from_millis(260)).await;

        let (recovered, _) = StorageEngine::open(&rdb_path, &aof_path, DbConfig::default())
            .await
            .unwrap();
        assert_eq!(recovered.db().get("token").await.as_deref(), Some("v1"));
        assert!(recovered.db().ttl("token").await > 30);

        cleanup_paths(&rdb_path, &aof_path);
    }

    #[tokio::test]
    async fn ttl_r06_snapshot_expiring_key_then_persist_survives_old_deadline_on_restart() {
        let (rdb_path, aof_path) = unique_paths("ttl_r06");
        {
            let (engine, _) = StorageEngine::open(&rdb_path, &aof_path, DbConfig::default())
                .await
                .unwrap();
            engine
                .set_with_ttl_ms("session".into(), "active".into(), 220)
                .await
                .unwrap();

            // Take RDB snapshot while the expiring key is active.
            let saved = engine.bgsave().await.unwrap().await.unwrap().unwrap();
            assert_eq!(saved, 1);

            // PERSIST while still active, strictly after the snapshot sequence.
            assert_eq!(engine.db().exists(&["session".into()]).await, 1);
            assert_eq!(engine.persist("session").await.unwrap(), 1);
            assert_eq!(engine.db().ttl("session").await, -1);
        }

        // Wait past the original 220ms deadline.
        tokio::time::sleep(std::time::Duration::from_millis(300)).await;

        let (recovered, report) = StorageEngine::open(&rdb_path, &aof_path, DbConfig::default())
            .await
            .unwrap();
        assert_eq!(report.rdb_snapshot_seq, Some(1));
        assert_eq!(report.aof_records_skipped, 1);
        assert_eq!(report.aof_records_replayed, 1);
        assert_eq!(
            recovered.db().get("session").await.as_deref(),
            Some("active")
        );
        assert_eq!(recovered.db().ttl("session").await, -1);

        cleanup_paths(&rdb_path, &aof_path);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn ttl_r07_reaper_running_during_delayed_persist_preserves_consistent_state() {
        tokio::time::timeout(std::time::Duration::from_secs(10), async {
            let (rdb_path, aof_path) = unique_paths("ttl_r07");
            let (engine, _) = StorageEngine::open(&rdb_path, &aof_path, DbConfig::default())
                .await
                .unwrap();

            engine
                .set_with_ttl_ms("session".into(), "active".into(), 120)
                .await
                .unwrap();
            assert_eq!(engine.db().exists(&["session".into()]).await, 1);

            // Pause PERSIST deterministically right before AOF sync_data finishes.
            let (entered_sync, allow_finish) = engine.aof().arm_next_sync_barrier().await;
            let persist_task = {
                let eng = engine.clone();
                tokio::spawn(async move { eng.persist("session").await })
            };

            // Wait until PERSIST has planned and entered AOF disk I/O.
            entered_sync.notified().await;

            // Wait past the original 120ms expiration deadline while PERSIST is in-flight.
            tokio::time::sleep(std::time::Duration::from_millis(180)).await;

            // 1. Explicitly run the DB reaper directly while PERSIST is still in AOF sync.
            let purged = engine.db().purge_expired().await;
            assert_eq!(
                purged, 1,
                "direct reaper should have removed the expired historical entry during AOF delay"
            );

            // 2. Also launch the serialized engine reaper concurrently; it must wait behind
            //    mutation_gate until PERSIST commits and then purge 0 keys (no deadlock).
            let engine_reaper = {
                let eng = engine.clone();
                tokio::spawn(async move { eng.purge_expired().await })
            };

            // Release the delayed AOF sync so PERSIST finishes and commits.
            allow_finish.notify_one();
            let res = persist_task.await.unwrap().unwrap();
            assert_eq!(res, 1);
            assert_eq!(engine_reaper.await.unwrap(), 0);

            // Response, live state, and recovered state must all match!
            assert_eq!(engine.db().get("session").await.as_deref(), Some("active"));
            assert_eq!(engine.db().ttl("session").await, -1);
            drop(engine);

            let (recovered, _) = StorageEngine::open(&rdb_path, &aof_path, DbConfig::default())
                .await
                .unwrap();
            assert_eq!(
                recovered.db().get("session").await.as_deref(),
                Some("active")
            );
            assert_eq!(recovered.db().ttl("session").await, -1);

            cleanup_paths(&rdb_path, &aof_path);
        })
        .await
        .expect("TTL-R07 timed out");
    }

    #[tokio::test]
    async fn ttl_r08_repeated_recovery_produces_equivalent_logical_state() {
        let (rdb_path, aof_path) = unique_paths("ttl_r08");
        {
            let (engine, _) = StorageEngine::open(&rdb_path, &aof_path, DbConfig::default())
                .await
                .unwrap();

            engine
                .set_with_ttl_ms("persisted".into(), "keep".into(), 160)
                .await
                .unwrap();
            engine.persist("persisted").await.unwrap();

            engine
                .set_with_ttl_ms("expiring_cnt".into(), "10".into(), 160)
                .await
                .unwrap();
            engine.incrby("expiring_cnt".into(), 5).await.unwrap();

            engine
                .set_with_ttl_ms("extended".into(), "still_here".into(), 160)
                .await
                .unwrap();
            engine.expire("extended", 120).await.unwrap();

            // Key snapshotted while expiring, then persisted AFTER snapshot.
            engine
                .set_with_ttl_ms("post_snap_persist".into(), "saved".into(), 160)
                .await
                .unwrap();

            engine.bgsave().await.unwrap().await.unwrap().unwrap();

            engine.persist("post_snap_persist").await.unwrap();
            engine
                .append("persisted".into(), "_v2".into())
                .await
                .unwrap();
            engine.set("plain".into(), "ok".into(), None).await.unwrap();

            // Post-snapshot expiring key incremented before expiry -> must vanish after expiry.
            engine
                .set_with_ttl_ms("post_snap_exp".into(), "50".into(), 160)
                .await
                .unwrap();
            engine.incrby("post_snap_exp".into(), 7).await.unwrap();
        }

        // Let the short 160ms deadlines expire.
        tokio::time::sleep(std::time::Duration::from_millis(240)).await;

        let (rec1, rep1) = StorageEngine::open(&rdb_path, &aof_path, DbConfig::default())
            .await
            .unwrap();
        let (rec2, rep2) = StorageEngine::open(&rdb_path, &aof_path, DbConfig::default())
            .await
            .unwrap();

        assert_eq!(rep1, rep2);
        assert_eq!(rec1.db().keys("*").await, rec2.db().keys("*").await);
        for key in [
            "persisted",
            "expiring_cnt",
            "extended",
            "post_snap_persist",
            "post_snap_exp",
            "plain",
        ] {
            assert_eq!(rec1.db().get(key).await, rec2.db().get(key).await);
            let t1 = rec1.db().ttl(key).await;
            let t2 = rec2.db().ttl(key).await;
            assert_eq!(t1.signum(), t2.signum());
            assert!((t1 - t2).abs() <= 1);
        }
        assert_eq!(rec1.db().get("persisted").await.as_deref(), Some("keep_v2"));
        assert_eq!(rec1.db().ttl("persisted").await, -1);
        assert_eq!(rec1.db().get("expiring_cnt").await, None);
        assert_eq!(
            rec1.db().get("extended").await.as_deref(),
            Some("still_here")
        );
        assert!(rec1.db().ttl("extended").await > 60);
        assert_eq!(
            rec1.db().get("post_snap_persist").await.as_deref(),
            Some("saved")
        );
        assert_eq!(rec1.db().ttl("post_snap_persist").await, -1);
        assert_eq!(rec1.db().get("post_snap_exp").await, None);
        assert_eq!(rec1.db().get("plain").await.as_deref(), Some("ok"));

        cleanup_paths(&rdb_path, &aof_path);
    }

    #[tokio::test]
    async fn immediate_expiration_persists_del_and_recovers_missing() {
        let (rdb_path, aof_path) = unique_paths("imm_exp");
        {
            let (engine, _) = StorageEngine::open(&rdb_path, &aof_path, DbConfig::default())
                .await
                .unwrap();

            engine.set("k1".into(), "old".into(), None).await.unwrap();
            engine
                .set("k1".into(), "gone".into(), Some(0))
                .await
                .unwrap();
            assert_eq!(engine.db().get("k1").await, None);

            engine.set("k2".into(), "alive".into(), None).await.unwrap();
            assert_eq!(engine.expire("k2", 0).await.unwrap(), 1);
            assert_eq!(engine.db().get("k2").await, None);
            // EXPIRE 0 on already-missing key is a no-op returning 0.
            assert_eq!(engine.expire("k2", 0).await.unwrap(), 0);
        }

        let (recovered, _) = StorageEngine::open(&rdb_path, &aof_path, DbConfig::default())
            .await
            .unwrap();
        assert_eq!(recovered.db().get("k1").await, None);
        assert_eq!(recovered.db().get("k2").await, None);

        cleanup_paths(&rdb_path, &aof_path);
    }

    #[tokio::test]
    async fn legacy_state_dependent_oxaof2_fails_closed_without_modifying_file() {
        let (rdb_path, aof_path) = unique_paths("legacy_oxaof2");

        for legacy_cmd in [
            vec!["INCRBY".to_string(), "c".to_string(), "5".to_string()],
            vec!["DECRBY".to_string(), "c".to_string(), "5".to_string()],
            vec!["APPEND".to_string(), "s".to_string(), "x".to_string()],
            vec!["PERSIST".to_string(), "k".to_string()],
            vec![
                "PEXPIREAT".to_string(),
                "k".to_string(),
                "9999999999999".to_string(),
            ],
        ] {
            let line = crate::aof::encode_record(1, &[], &legacy_cmd);
            std::fs::write(&aof_path, &line).unwrap();
            let before = std::fs::read(&aof_path).unwrap();

            let err = StorageEngine::open(&rdb_path, &aof_path, DbConfig::default())
                .await
                .err()
                .expect("legacy state-dependent OXAOF2 command must fail closed");
            assert!(
                err.to_string().contains("legacy state-dependent command"),
                "unexpected error: {}",
                err
            );
            // Existing persistence file must remain untouched.
            assert_eq!(std::fs::read(&aof_path).unwrap(), before);
        }

        cleanup_paths(&rdb_path, &aof_path);
    }
}
