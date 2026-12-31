use std::collections::{HashMap, HashSet};
use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio::sync::RwLock;

/// Single authoritative maximum byte length for a stored key or value across
/// RESP parsing, in-memory storage, and RDB snapshot serialization/recovery.
pub const MAX_VALUE_LEN: usize = 16 * 1024 * 1024;

/// Structured errors returned by storage mutation and capacity admission paths.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum DbError {
    OutOfMemory(String),
    ValueTooLarge(String),
    NotAnInteger(&'static str),
    Overflow(&'static str),
}

impl fmt::Display for DbError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            DbError::OutOfMemory(msg) | DbError::ValueTooLarge(msg) => write!(f, "{}", msg),
            DbError::NotAnInteger(msg) | DbError::Overflow(msg) => write!(f, "{}", msg),
        }
    }
}

impl std::error::Error for DbError {}

/// Eviction strategy applied when logical memory or key capacity limits are exceeded.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EvictionPolicy {
    /// Evict only keys with an explicit TTL (nearest expiration first, LRU tie-breaker).
    /// Rejects mutations with OOM if no eligible volatile keys can satisfy the budget.
    VolatileTtl,
    /// Evict only keys with an explicit TTL, choosing the least recently accessed first.
    /// Rejects mutations with OOM if no eligible volatile keys can satisfy the budget.
    VolatileLru,
    /// Evict least recently accessed keys across the entire keyspace.
    AllKeysLru,
}

/// Runtime capacity and eviction configuration for [`Db`].
///
/// Note: `max_memory_bytes` enforces **logical dataset memory** (sum of key bytes,
/// value bytes, and per-entry metadata struct size), which is distinct from total
/// OS process RSS (allocator fragmentation, HashMap buckets, runtime stacks, TCP buffers).
#[derive(Clone, Copy, Debug)]
pub struct DbConfig {
    pub max_memory_bytes: Option<usize>,
    pub max_keys: Option<usize>,
    pub eviction_policy: EvictionPolicy,
}

impl Default for DbConfig {
    fn default() -> Self {
        Self {
            max_memory_bytes: None,
            max_keys: None,
            eviction_policy: EvictionPolicy::VolatileTtl,
        }
    }
}

/// Point-in-time representation of an active keyspace entry for RDB snapshotting.
/// Captures the absolute expiration deadline in Unix epoch milliseconds at the
/// logical snapshot capture instant so worker scheduling delays never extend TTLs.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SnapshotEntry {
    pub key: String,
    pub value: String,
    pub expires_at_unix_ms: Option<u64>,
}

/// Consistent point-in-time snapshot of the keyspace paired with the authoritative
/// mutation sequence number reflected by the snapshot.
#[derive(Clone, Debug)]
pub struct DbSnapshot {
    pub snapshot_seq: u64,
    pub entries: Vec<SnapshotEntry>,
}

/// Expiration representation pairing a monotonic `Instant` (used for live checks)
/// with its corresponding wall-clock Unix epoch millisecond deadline (used for
/// RDB snapshots and absolute AOF expiration persistence).
#[derive(Clone, Copy, Debug)]
pub struct Deadline {
    pub instant: Instant,
    pub unix_ms: u64,
}

impl Deadline {
    pub fn from_ttl_secs(secs: u64) -> Self {
        Self::from_ttl_ms(secs.saturating_mul(1000))
    }

    pub fn from_ttl_ms(ms: u64) -> Self {
        let now_instant = Instant::now();
        let now_ms = current_unix_ms();
        let dur = Duration::from_millis(ms);
        Self {
            instant: now_instant + dur,
            unix_ms: now_ms.saturating_add(ms),
        }
    }

    pub fn from_unix_ms(unix_ms: u64) -> Option<Self> {
        let now_ms = current_unix_ms();
        if unix_ms <= now_ms {
            return None;
        }
        let remaining = Duration::from_millis(unix_ms - now_ms);
        Some(Self {
            instant: Instant::now() + remaining,
            unix_ms,
        })
    }
}

pub fn current_unix_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

/// Validated, pre-admitted mutation ready to be persisted to AOF and committed to memory.
///
/// Every variant carries its complete deterministic resulting state (computed value
/// and resulting absolute deadline) so both AOF persistence and in-memory commit
/// represent the exact same state-independent outcome.
#[derive(Clone, Debug)]
pub enum PreparedMutation {
    Set {
        key: String,
        value: String,
        deadline: Option<Deadline>,
        evict: Vec<String>,
    },
    Mset {
        /// Deduplicated final pairs (last-write-wins for duplicate keys in one MSET).
        pairs: Vec<(String, String)>,
        evict: Vec<String>,
    },
    Del {
        keys: Vec<String>,
        deleted_count: i64,
    },
    IncrBy {
        key: String,
        new_value: String,
        new_num: i64,
        deadline: Option<Deadline>,
        evict: Vec<String>,
    },
    DecrBy {
        key: String,
        new_value: String,
        new_num: i64,
        deadline: Option<Deadline>,
        evict: Vec<String>,
    },
    Append {
        key: String,
        new_value: String,
        new_len: i64,
        deadline: Option<Deadline>,
        evict: Vec<String>,
    },
    Expire {
        key: String,
        value: String,
        deadline: Deadline,
    },
    Persist {
        key: String,
        value: String,
    },
    FlushDb,
}

fn format_deterministic_set(key: &str, value: &str, deadline: Option<Deadline>) -> Vec<String> {
    match deadline {
        Some(d) => vec![
            "SET".into(),
            key.to_string(),
            value.to_string(),
            "PXAT".into(),
            d.unix_ms.to_string(),
        ],
        None => vec!["SET".into(), key.to_string(), value.to_string()],
    }
}

/// Returns `true` if `cmd_args` is a state-independent deterministic AOF command
/// whose replay outcome never depends on whether prior historical entries expired.
pub fn is_deterministic_aof_command(cmd_args: &[String]) -> bool {
    let Some(first) = cmd_args.first() else {
        return false;
    };
    let cmd = first.to_uppercase();
    match cmd.as_str() {
        "SET" => {
            cmd_args.len() == 3 || (cmd_args.len() == 5 && cmd_args[3].eq_ignore_ascii_case("PXAT"))
        }
        "MSET" => cmd_args.len() >= 3 && (cmd_args.len() - 1).is_multiple_of(2),
        "DEL" => cmd_args.len() >= 2,
        "FLUSHDB" => cmd_args.len() == 1,
        _ => false,
    }
}

impl PreparedMutation {
    /// Returns the list of keys evicted to admit this mutation.
    pub fn evicted_keys(&self) -> &[String] {
        match self {
            PreparedMutation::Set { evict, .. }
            | PreparedMutation::Mset { evict, .. }
            | PreparedMutation::IncrBy { evict, .. }
            | PreparedMutation::DecrBy { evict, .. }
            | PreparedMutation::Append { evict, .. } => evict,
            PreparedMutation::Del { .. }
            | PreparedMutation::Expire { .. }
            | PreparedMutation::Persist { .. }
            | PreparedMutation::FlushDb => &[],
        }
    }

    /// Converts the prepared mutation into deterministic, state-independent AOF command
    /// tokens (emitting resulting `SET [PXAT]`, `MSET`, `DEL`, or `FLUSHDB` records).
    pub fn to_aof_command(&self) -> Vec<String> {
        match self {
            PreparedMutation::Set {
                key,
                value,
                deadline,
                ..
            } => format_deterministic_set(key, value, *deadline),
            PreparedMutation::Mset { pairs, .. } => {
                let mut cmd = Vec::with_capacity(1 + pairs.len() * 2);
                cmd.push("MSET".into());
                for (k, v) in pairs {
                    cmd.push(k.clone());
                    cmd.push(v.clone());
                }
                cmd
            }
            PreparedMutation::Del { keys, .. } => {
                let mut cmd = Vec::with_capacity(1 + keys.len());
                cmd.push("DEL".into());
                cmd.extend(keys.iter().cloned());
                cmd
            }
            PreparedMutation::IncrBy {
                key,
                new_value,
                deadline,
                ..
            }
            | PreparedMutation::DecrBy {
                key,
                new_value,
                deadline,
                ..
            }
            | PreparedMutation::Append {
                key,
                new_value,
                deadline,
                ..
            } => format_deterministic_set(key, new_value, *deadline),
            PreparedMutation::Expire {
                key,
                value,
                deadline,
            } => format_deterministic_set(key, value, Some(*deadline)),
            PreparedMutation::Persist { key, value } => format_deterministic_set(key, value, None),
            PreparedMutation::FlushDb => vec!["FLUSHDB".into()],
        }
    }
}

struct Entry {
    value: String,
    deadline: Option<Deadline>,
    /// Logical access timestamp updated monotonically via `fetch_max` under shared read locks.
    last_accessed: AtomicU64,
}

impl Entry {
    fn is_expired(&self) -> bool {
        self.is_expired_at(Instant::now())
    }

    fn is_expired_at(&self, now: Instant) -> bool {
        if let Some(d) = self.deadline {
            now >= d.instant
        } else {
            false
        }
    }

    fn touch(&self, clock: &AtomicU64) {
        let tick = clock.fetch_add(1, Ordering::Relaxed) + 1;
        // Monotonic update prevents stale concurrent readers from regressing the timestamp.
        self.last_accessed.fetch_max(tick, Ordering::Relaxed);
    }

    fn set_access_tick(&self, tick: u64) {
        self.last_accessed.fetch_max(tick, Ordering::Relaxed);
    }

    fn last_access_tick(&self) -> u64 {
        self.last_accessed.load(Ordering::Relaxed)
    }
}

pub fn entry_memory_bytes(key_len: usize, value_len: usize) -> usize {
    key_len
        .saturating_add(value_len)
        .saturating_add(std::mem::size_of::<Entry>())
}

fn exceeds_limits(keys: usize, mem: usize, config: &DbConfig) -> bool {
    if let Some(max_mem) = config.max_memory_bytes
        && mem > max_mem
    {
        return true;
    }
    if let Some(max_keys) = config.max_keys
        && keys > max_keys
    {
        return true;
    }
    false
}

fn validate_key_value_sizes(key: &str, value_len: usize) -> Result<(), DbError> {
    if key.len() > MAX_VALUE_LEN {
        return Err(DbError::ValueTooLarge(format!(
            "key exceeds maximum allowed size of {} bytes",
            MAX_VALUE_LEN
        )));
    }
    if value_len > MAX_VALUE_LEN {
        return Err(DbError::ValueTooLarge(format!(
            "value exceeds maximum allowed size of {} bytes",
            MAX_VALUE_LEN
        )));
    }
    Ok(())
}

struct DbInner {
    entries: HashMap<String, Entry>,
    used_memory: usize,
    applied_seq: u64,
}

impl DbInner {
    fn new() -> Self {
        Self {
            entries: HashMap::new(),
            used_memory: 0,
            applied_seq: 0,
        }
    }

    fn insert_entry(&mut self, key: String, value: String, deadline: Option<Deadline>, tick: u64) {
        let key_len = key.len();
        let new_bytes = entry_memory_bytes(key_len, value.len());
        if let Some(old) = self.entries.insert(
            key,
            Entry {
                value,
                deadline,
                last_accessed: AtomicU64::new(tick),
            },
        ) {
            let old_bytes = entry_memory_bytes(key_len, old.value.len());
            self.used_memory = self.used_memory.saturating_sub(old_bytes);
        }
        self.used_memory = self.used_memory.saturating_add(new_bytes);
    }

    fn remove_entry(&mut self, key: &str) -> Option<Entry> {
        if let Some(old) = self.entries.remove(key) {
            let old_bytes = entry_memory_bytes(key.len(), old.value.len());
            self.used_memory = self.used_memory.saturating_sub(old_bytes);
            Some(old)
        } else {
            None
        }
    }

    fn purge_expired_inner(&mut self) -> usize {
        let now = Instant::now();
        let before = self.entries.len();
        let mut freed = 0usize;
        self.entries.retain(|k, entry| {
            if entry.is_expired_at(now) {
                freed = freed.saturating_add(entry_memory_bytes(k.len(), entry.value.len()));
                false
            } else {
                true
            }
        });
        self.used_memory = self.used_memory.saturating_sub(freed);
        before - self.entries.len()
    }

    /// Strict pre-commit capacity admission planner.
    ///
    /// Computes projected live key count and logical memory for a batch of deduplicated
    /// `(key, new_value_len)` writes. If limits would be exceeded, selects the exact ordered
    /// set of eviction victims according to `config.eviction_policy` without mutating state.
    /// Returns `Err(DbError::OutOfMemory)` if no valid eviction set can satisfy the limits.
    fn plan_evictions(
        &self,
        config: &DbConfig,
        writes: &[(&str, usize)],
        now: Instant,
    ) -> Result<Vec<String>, DbError> {
        if config.max_memory_bytes.is_none() && config.max_keys.is_none() {
            return Ok(Vec::new());
        }

        let protected: HashSet<&str> = writes.iter().map(|(k, _)| *k).collect();

        // Compute current live dataset metrics (excluding already-expired keys).
        let mut live_keys: usize = 0;
        let mut live_mem: usize = 0;
        for (k, e) in &self.entries {
            if !e.is_expired_at(now) {
                live_keys += 1;
                live_mem = live_mem.saturating_add(entry_memory_bytes(k.len(), e.value.len()));
            }
        }

        // Apply projected deltas for all deduplicated writes in this command.
        let mut proj_keys = live_keys;
        let mut proj_mem = live_mem;
        for &(k, new_val_len) in writes {
            let new_bytes = entry_memory_bytes(k.len(), new_val_len);
            if let Some(existing) = self.entries.get(k)
                && !existing.is_expired_at(now)
            {
                let old_bytes = entry_memory_bytes(k.len(), existing.value.len());
                proj_mem = proj_mem.saturating_sub(old_bytes).saturating_add(new_bytes);
            } else {
                proj_keys += 1;
                proj_mem = proj_mem.saturating_add(new_bytes);
            }
        }

        if !exceeds_limits(proj_keys, proj_mem, config) {
            return Ok(Vec::new());
        }

        // Gather eligible live eviction candidates (never evicting keys from the current command).
        struct Candidate<'a> {
            key: &'a str,
            mem_bytes: usize,
            deadline_instant: Option<Instant>,
            last_access: u64,
        }

        let mut candidates: Vec<Candidate<'_>> = self
            .entries
            .iter()
            .filter(|(k, e)| {
                !e.is_expired_at(now)
                    && !protected.contains(k.as_str())
                    && match config.eviction_policy {
                        EvictionPolicy::VolatileTtl | EvictionPolicy::VolatileLru => {
                            e.deadline.is_some()
                        }
                        EvictionPolicy::AllKeysLru => true,
                    }
            })
            .map(|(k, e)| Candidate {
                key: k.as_str(),
                mem_bytes: entry_memory_bytes(k.len(), e.value.len()),
                deadline_instant: e.deadline.map(|d| d.instant),
                last_access: e.last_access_tick(),
            })
            .collect();

        match config.eviction_policy {
            EvictionPolicy::VolatileTtl => {
                candidates.sort_by(|a, b| {
                    a.deadline_instant
                        .cmp(&b.deadline_instant)
                        .then_with(|| a.last_access.cmp(&b.last_access))
                        .then_with(|| a.key.cmp(b.key))
                });
            }
            EvictionPolicy::VolatileLru | EvictionPolicy::AllKeysLru => {
                candidates.sort_by(|a, b| {
                    a.last_access
                        .cmp(&b.last_access)
                        .then_with(|| a.key.cmp(b.key))
                });
            }
        }

        let mut evictions = Vec::new();
        let mut sim_keys = proj_keys;
        let mut sim_mem = proj_mem;

        for c in candidates {
            if !exceeds_limits(sim_keys, sim_mem, config) {
                break;
            }
            sim_keys = sim_keys.saturating_sub(1);
            sim_mem = sim_mem.saturating_sub(c.mem_bytes);
            evictions.push(c.key.to_string());
        }

        if exceeds_limits(sim_keys, sim_mem, config) {
            return Err(DbError::OutOfMemory(
                "OOM command not allowed when configured memory or key capacity limit is exceeded"
                    .to_string(),
            ));
        }

        Ok(evictions)
    }

    fn apply_prepared(&mut self, prepared: &PreparedMutation, tick: u64, seq: Option<u64>) {
        // Reclaim expired keys if we are evicting so live memory accounting stays tight.
        if !prepared.evicted_keys().is_empty() {
            self.purge_expired_inner();
            for victim in prepared.evicted_keys() {
                self.remove_entry(victim);
            }
        }

        match prepared {
            PreparedMutation::Set {
                key,
                value,
                deadline,
                ..
            } => {
                self.insert_entry(key.clone(), value.clone(), *deadline, tick);
            }
            PreparedMutation::Mset { pairs, .. } => {
                for (k, v) in pairs {
                    self.insert_entry(k.clone(), v.clone(), None, tick);
                }
            }
            PreparedMutation::Del { keys, .. } => {
                for k in keys {
                    self.remove_entry(k);
                }
            }
            PreparedMutation::IncrBy {
                key,
                new_value,
                deadline,
                ..
            }
            | PreparedMutation::DecrBy {
                key,
                new_value,
                deadline,
                ..
            }
            | PreparedMutation::Append {
                key,
                new_value,
                deadline,
                ..
            } => {
                self.insert_entry(key.clone(), new_value.clone(), *deadline, tick);
            }
            PreparedMutation::Expire {
                key,
                value,
                deadline,
            } => {
                // Deterministically write captured value + new deadline so an intervening
                // purge_expired() cannot silently drop the intended mutation outcome.
                self.insert_entry(key.clone(), value.clone(), Some(*deadline), tick);
            }
            PreparedMutation::Persist { key, value } => {
                // Deterministically write captured value with no deadline so an intervening
                // purge_expired() cannot silently drop the persisted entry.
                self.insert_entry(key.clone(), value.clone(), None, tick);
            }
            PreparedMutation::FlushDb => {
                self.entries.clear();
                self.used_memory = 0;
            }
        }

        if let Some(s) = seq {
            self.applied_seq = s;
        }
    }
}

/// Deduplicate `MSET` pairs with last-write-wins semantics, preserving deterministic order.
pub fn deduplicate_mset_pairs(pairs: &[(String, String)]) -> Vec<(String, String)> {
    let mut last_idx: HashMap<&str, usize> = HashMap::with_capacity(pairs.len());
    for (idx, (k, _)) in pairs.iter().enumerate() {
        last_idx.insert(k.as_str(), idx);
    }
    let mut deduped = Vec::with_capacity(last_idx.len());
    for (idx, (k, v)) in pairs.iter().enumerate() {
        if last_idx.get(k.as_str()) == Some(&idx) {
            deduped.push((k.clone(), v.clone()));
        }
    }
    deduped
}

#[derive(Clone)]
pub struct Db {
    inner: Arc<RwLock<DbInner>>,
    access_clock: Arc<AtomicU64>,
    config: DbConfig,
}

impl Db {
    #[allow(dead_code)]
    pub fn new() -> Self {
        Self::with_config(DbConfig::default())
    }

    pub fn with_config(config: DbConfig) -> Self {
        Db {
            inner: Arc::new(RwLock::new(DbInner::new())),
            access_clock: Arc::new(AtomicU64::new(0)),
            config,
        }
    }

    #[allow(dead_code)]
    pub fn config(&self) -> DbConfig {
        self.config
    }

    fn next_tick(&self) -> u64 {
        self.access_clock.fetch_add(1, Ordering::Relaxed) + 1
    }

    #[allow(dead_code)]
    pub async fn used_memory(&self) -> usize {
        self.inner.read().await.used_memory
    }

    pub async fn applied_seq(&self) -> u64 {
        self.inner.read().await.applied_seq
    }

    pub async fn set_applied_seq(&self, seq: u64) {
        self.inner.write().await.applied_seq = seq;
    }

    /// Check whether the current live dataset (after purging expired entries)
    /// satisfies the configured `max_keys` and `max_memory_bytes` limits.
    pub async fn validate_capacity_after_recovery(&self) -> Result<(), DbError> {
        let mut inner = self.inner.write().await;
        inner.purge_expired_inner();
        let keys = inner.entries.len();
        let mem = inner.used_memory;
        if exceeds_limits(keys, mem, &self.config) {
            return Err(DbError::OutOfMemory(format!(
                "recovered dataset (keys={}, logical_memory_bytes={}) exceeds configured limits (max_keys={:?}, max_memory_bytes={:?})",
                keys, mem, self.config.max_keys, self.config.max_memory_bytes
            )));
        }
        Ok(())
    }

    /// Capture a point-in-time snapshot of all non-expired keys along with the exact
    /// `applied_seq` and absolute Unix millisecond deadlines under a brief shared read lock.
    pub async fn snapshot(&self) -> DbSnapshot {
        let inner = self.inner.read().await;
        let now = Instant::now();
        let mut entries = Vec::with_capacity(inner.entries.len());
        for (key, entry) in &inner.entries {
            if let Some(d) = entry.deadline {
                if now >= d.instant {
                    continue;
                }
                entries.push(SnapshotEntry {
                    key: key.clone(),
                    value: entry.value.clone(),
                    expires_at_unix_ms: Some(d.unix_ms),
                });
            } else {
                entries.push(SnapshotEntry {
                    key: key.clone(),
                    value: entry.value.clone(),
                    expires_at_unix_ms: None,
                });
            }
        }
        DbSnapshot {
            snapshot_seq: inner.applied_seq,
            entries,
        }
    }

    /// Restore an entry loaded from an RDB snapshot without running policy eviction.
    /// Already-expired entries are skipped; capacity is validated once recovery completes.
    pub async fn restore_snapshot_entry(&self, entry: SnapshotEntry) -> Result<(), DbError> {
        validate_key_value_sizes(&entry.key, entry.value.len())?;
        let deadline = match entry.expires_at_unix_ms {
            Some(ms) => match Deadline::from_unix_ms(ms) {
                Some(d) => Some(d),
                None => return Ok(()), // Already expired on disk.
            },
            None => None,
        };
        let mut inner = self.inner.write().await;
        let tick = self.next_tick();
        inner.insert_entry(entry.key, entry.value, deadline, tick);
        Ok(())
    }

    // -------------------------------------------------------------------------
    // Phase 1: Pure validation & pre-commit capacity admission (under read lock)
    // -------------------------------------------------------------------------

    pub async fn plan_set(
        &self,
        key: String,
        value: String,
        ttl_secs: Option<u64>,
    ) -> Result<PreparedMutation, DbError> {
        validate_key_value_sizes(&key, value.len())?;
        // Immediate expiration (`EX 0`) resolves deterministically to `DEL key`.
        if ttl_secs == Some(0) {
            return Ok(PreparedMutation::Del {
                keys: vec![key],
                deleted_count: 0,
            });
        }
        let deadline = ttl_secs.map(Deadline::from_ttl_secs);
        let now = Instant::now();
        let inner = self.inner.read().await;
        let evict = inner.plan_evictions(&self.config, &[(&key, value.len())], now)?;
        Ok(PreparedMutation::Set {
            key,
            value,
            deadline,
            evict,
        })
    }

    #[cfg(test)]
    pub async fn plan_set_with_ttl_ms(
        &self,
        key: String,
        value: String,
        ttl_ms: u64,
    ) -> Result<PreparedMutation, DbError> {
        validate_key_value_sizes(&key, value.len())?;
        let deadline = Some(Deadline::from_ttl_ms(ttl_ms));
        let now = Instant::now();
        let inner = self.inner.read().await;
        let evict = inner.plan_evictions(&self.config, &[(&key, value.len())], now)?;
        Ok(PreparedMutation::Set {
            key,
            value,
            deadline,
            evict,
        })
    }

    pub async fn plan_mset(&self, pairs: &[(String, String)]) -> Result<PreparedMutation, DbError> {
        let deduped = deduplicate_mset_pairs(pairs);
        for (k, v) in &deduped {
            validate_key_value_sizes(k, v.len())?;
        }
        let writes: Vec<(&str, usize)> =
            deduped.iter().map(|(k, v)| (k.as_str(), v.len())).collect();
        let now = Instant::now();
        let inner = self.inner.read().await;
        let evict = inner.plan_evictions(&self.config, &writes, now)?;
        Ok(PreparedMutation::Mset {
            pairs: deduped,
            evict,
        })
    }

    pub async fn plan_del(&self, keys: &[String]) -> Option<PreparedMutation> {
        let now = Instant::now();
        let inner = self.inner.read().await;
        let mut seen = HashSet::with_capacity(keys.len());
        let mut deleted_count = 0i64;
        for key in keys {
            if !seen.insert(key.as_str()) {
                continue;
            }
            if let Some(entry) = inner.entries.get(key)
                && !entry.is_expired_at(now)
            {
                deleted_count += 1;
            }
        }
        if deleted_count == 0 {
            None
        } else {
            Some(PreparedMutation::Del {
                keys: keys.to_vec(),
                deleted_count,
            })
        }
    }

    pub async fn plan_incrby(&self, key: String, delta: i64) -> Result<PreparedMutation, DbError> {
        validate_key_value_sizes(&key, 0)?;
        let now = Instant::now();
        let inner = self.inner.read().await;
        let (new_num, deadline) = match inner.entries.get(&key) {
            Some(entry) if !entry.is_expired_at(now) => {
                let num: i64 = entry.value.parse().map_err(|_| {
                    DbError::NotAnInteger("value is not an integer or out of range")
                })?;
                let next = num
                    .checked_add(delta)
                    .ok_or(DbError::Overflow("increment or decrement would overflow"))?;
                (next, entry.deadline)
            }
            _ => (delta, None),
        };
        let new_value = new_num.to_string();
        validate_key_value_sizes(&key, new_value.len())?;
        let evict = inner.plan_evictions(&self.config, &[(&key, new_value.len())], now)?;
        Ok(PreparedMutation::IncrBy {
            key,
            new_value,
            new_num,
            deadline,
            evict,
        })
    }

    pub async fn plan_decrby(&self, key: String, delta: i64) -> Result<PreparedMutation, DbError> {
        validate_key_value_sizes(&key, 0)?;
        let now = Instant::now();
        let inner = self.inner.read().await;
        let (new_num, deadline) = match inner.entries.get(&key) {
            Some(entry) if !entry.is_expired_at(now) => {
                let num: i64 = entry.value.parse().map_err(|_| {
                    DbError::NotAnInteger("value is not an integer or out of range")
                })?;
                let next = num
                    .checked_sub(delta)
                    .ok_or(DbError::Overflow("increment or decrement would overflow"))?;
                (next, entry.deadline)
            }
            _ => {
                let next = 0_i64
                    .checked_sub(delta)
                    .ok_or(DbError::Overflow("increment or decrement would overflow"))?;
                (next, None)
            }
        };
        let new_value = new_num.to_string();
        validate_key_value_sizes(&key, new_value.len())?;
        let evict = inner.plan_evictions(&self.config, &[(&key, new_value.len())], now)?;
        Ok(PreparedMutation::DecrBy {
            key,
            new_value,
            new_num,
            deadline,
            evict,
        })
    }

    pub async fn plan_append(
        &self,
        key: String,
        suffix: String,
    ) -> Result<PreparedMutation, DbError> {
        let now = Instant::now();
        let inner = self.inner.read().await;
        let (base, deadline) = match inner.entries.get(&key) {
            Some(entry) if !entry.is_expired_at(now) => (entry.value.as_str(), entry.deadline),
            _ => ("", None),
        };
        let projected_len = base.len().checked_add(suffix.len()).ok_or_else(|| {
            DbError::ValueTooLarge(format!(
                "value exceeds maximum allowed size of {} bytes",
                MAX_VALUE_LEN
            ))
        })?;
        validate_key_value_sizes(&key, projected_len)?;
        let evict = inner.plan_evictions(&self.config, &[(&key, projected_len)], now)?;
        let mut new_value = String::with_capacity(projected_len);
        new_value.push_str(base);
        new_value.push_str(&suffix);
        Ok(PreparedMutation::Append {
            key,
            new_len: projected_len as i64,
            new_value,
            deadline,
            evict,
        })
    }

    pub async fn plan_expire(&self, key: &str, seconds: u64) -> Option<PreparedMutation> {
        let now = Instant::now();
        let inner = self.inner.read().await;
        match inner.entries.get(key) {
            Some(entry) if !entry.is_expired_at(now) => {
                if seconds == 0 {
                    // Immediate expiration deletes the active key deterministically.
                    Some(PreparedMutation::Del {
                        keys: vec![key.to_string()],
                        deleted_count: 1,
                    })
                } else {
                    Some(PreparedMutation::Expire {
                        key: key.to_string(),
                        value: entry.value.clone(),
                        deadline: Deadline::from_ttl_secs(seconds),
                    })
                }
            }
            _ => None,
        }
    }

    pub async fn plan_persist(&self, key: &str) -> Option<PreparedMutation> {
        let now = Instant::now();
        let inner = self.inner.read().await;
        match inner.entries.get(key) {
            Some(entry) if !entry.is_expired_at(now) && entry.deadline.is_some() => {
                Some(PreparedMutation::Persist {
                    key: key.to_string(),
                    value: entry.value.clone(),
                })
            }
            _ => None,
        }
    }

    pub fn plan_flushdb(&self) -> PreparedMutation {
        PreparedMutation::FlushDb
    }

    // -------------------------------------------------------------------------
    // Phase 2: Commit pre-validated mutation under write lock
    // -------------------------------------------------------------------------

    pub async fn commit_prepared(&self, prepared: &PreparedMutation, seq: Option<u64>) {
        let mut inner = self.inner.write().await;
        let tick = self.next_tick();
        inner.apply_prepared(prepared, tick, seq);
    }

    // -------------------------------------------------------------------------
    // Recovery replay: deterministic application without policy-driven eviction
    // -------------------------------------------------------------------------

    pub async fn apply_recovered_record(
        &self,
        seq: u64,
        evicted_keys: &[String],
        cmd_args: &[String],
    ) -> Result<(), String> {
        if cmd_args.is_empty() {
            return Err(format!("empty command in AOF record seq={}", seq));
        }

        let mut inner = self.inner.write().await;
        let tick = self.next_tick();
        let now = Instant::now();

        for victim in evicted_keys {
            inner.remove_entry(victim);
        }

        let cmd = cmd_args[0].to_uppercase();
        match cmd.as_str() {
            "SET" if cmd_args.len() == 3 => {
                validate_key_value_sizes(&cmd_args[1], cmd_args[2].len())
                    .map_err(|e| e.to_string())?;
                inner.insert_entry(cmd_args[1].clone(), cmd_args[2].clone(), None, tick);
            }
            "SET" if cmd_args.len() == 5 && cmd_args[3].eq_ignore_ascii_case("PXAT") => {
                validate_key_value_sizes(&cmd_args[1], cmd_args[2].len())
                    .map_err(|e| e.to_string())?;
                let exp_ms: u64 = cmd_args[4]
                    .parse()
                    .map_err(|_| format!("invalid PXAT timestamp in AOF seq={}", seq))?;
                if let Some(deadline) = Deadline::from_unix_ms(exp_ms) {
                    inner.insert_entry(
                        cmd_args[1].clone(),
                        cmd_args[2].clone(),
                        Some(deadline),
                        tick,
                    );
                } else {
                    // Key deadline already elapsed before recovery; remove any stale prior value.
                    inner.remove_entry(&cmd_args[1]);
                }
            }
            "MSET" if cmd_args.len() >= 3 && (cmd_args.len() - 1).is_multiple_of(2) => {
                for pair in cmd_args[1..].as_chunks::<2>().0 {
                    validate_key_value_sizes(&pair[0], pair[1].len()).map_err(|e| e.to_string())?;
                    inner.insert_entry(pair[0].clone(), pair[1].clone(), None, tick);
                }
            }
            "DEL" if cmd_args.len() >= 2 => {
                for k in &cmd_args[1..] {
                    inner.remove_entry(k);
                }
            }
            "INCR" if cmd_args.len() == 2 => {
                apply_recovered_delta(&mut inner, &cmd_args[1], 1, true, tick, now, seq)?;
            }
            "DECR" if cmd_args.len() == 2 => {
                apply_recovered_delta(&mut inner, &cmd_args[1], 1, false, tick, now, seq)?;
            }
            "INCRBY" if cmd_args.len() == 3 => {
                let delta: i64 = cmd_args[2]
                    .parse()
                    .map_err(|_| format!("invalid INCRBY delta in AOF seq={}", seq))?;
                apply_recovered_delta(&mut inner, &cmd_args[1], delta, true, tick, now, seq)?;
            }
            "DECRBY" if cmd_args.len() == 3 => {
                let delta: i64 = cmd_args[2]
                    .parse()
                    .map_err(|_| format!("invalid DECRBY delta in AOF seq={}", seq))?;
                apply_recovered_delta(&mut inner, &cmd_args[1], delta, false, tick, now, seq)?;
            }
            "APPEND" if cmd_args.len() == 3 => {
                let key = &cmd_args[1];
                let suffix = &cmd_args[2];
                let (base, deadline) = match inner.entries.get(key) {
                    Some(entry) if !entry.is_expired_at(now) => {
                        (entry.value.as_str(), entry.deadline)
                    }
                    _ => ("", None),
                };
                let projected = base
                    .len()
                    .checked_add(suffix.len())
                    .ok_or_else(|| format!("APPEND overflow in AOF seq={}", seq))?;
                validate_key_value_sizes(key, projected).map_err(|e| e.to_string())?;
                let mut combined = String::with_capacity(projected);
                combined.push_str(base);
                combined.push_str(suffix);
                inner.insert_entry(key.clone(), combined, deadline, tick);
            }
            "PEXPIREAT" if cmd_args.len() == 3 => {
                let exp_ms: u64 = cmd_args[2]
                    .parse()
                    .map_err(|_| format!("invalid PEXPIREAT timestamp in AOF seq={}", seq))?;
                if let Some(deadline) = Deadline::from_unix_ms(exp_ms) {
                    if let Some(entry) = inner.entries.get_mut(&cmd_args[1])
                        && !entry.is_expired_at(now)
                    {
                        entry.deadline = Some(deadline);
                        entry.set_access_tick(tick);
                    }
                } else {
                    inner.remove_entry(&cmd_args[1]);
                }
            }
            "PERSIST" if cmd_args.len() == 2 => {
                if let Some(entry) = inner.entries.get_mut(&cmd_args[1]) {
                    if entry.is_expired_at(now) {
                        inner.remove_entry(&cmd_args[1]);
                    } else {
                        entry.deadline = None;
                        entry.set_access_tick(tick);
                    }
                }
            }
            "FLUSHDB" if cmd_args.len() == 1 => {
                inner.entries.clear();
                inner.used_memory = 0;
            }
            _ => {
                return Err(format!(
                    "unsupported or malformed command '{}' in AOF seq={}",
                    cmd, seq
                ));
            }
        }

        inner.applied_seq = seq;
        Ok(())
    }

    // -------------------------------------------------------------------------
    // Direct in-memory convenience methods (also enforce strict admission)
    // -------------------------------------------------------------------------

    #[allow(dead_code)]
    pub async fn set(&self, key: String, value: String) -> Result<(), DbError> {
        self.set_with_ttl(key, value, None).await
    }

    #[allow(dead_code)]
    pub async fn set_with_ttl(
        &self,
        key: String,
        value: String,
        ttl_secs: Option<u64>,
    ) -> Result<(), DbError> {
        validate_key_value_sizes(&key, value.len())?;
        let deadline = ttl_secs.map(Deadline::from_ttl_secs);
        let mut inner = self.inner.write().await;
        let now = Instant::now();
        let evict = inner.plan_evictions(&self.config, &[(&key, value.len())], now)?;
        let prepared = PreparedMutation::Set {
            key,
            value,
            deadline,
            evict,
        };
        let tick = self.next_tick();
        inner.apply_prepared(&prepared, tick, None);
        Ok(())
    }

    pub async fn get(&self, key: &str) -> Option<String> {
        let inner = self.inner.read().await;
        match inner.entries.get(key) {
            Some(entry) if !entry.is_expired() => {
                entry.touch(&self.access_clock);
                Some(entry.value.clone())
            }
            _ => None,
        }
    }

    #[allow(dead_code)]
    pub async fn del(&self, keys: &[String]) -> i64 {
        let mut inner = self.inner.write().await;
        let mut count = 0;
        for key in keys {
            if let Some(entry) = inner.remove_entry(key)
                && !entry.is_expired()
            {
                count += 1;
            }
        }
        count
    }

    pub async fn exists(&self, keys: &[String]) -> i64 {
        let inner = self.inner.read().await;
        let mut count = 0;
        for key in keys {
            if let Some(entry) = inner.entries.get(key)
                && !entry.is_expired()
            {
                count += 1;
            }
        }
        count
    }

    #[allow(dead_code)]
    pub async fn incr(&self, key: String) -> Result<i64, DbError> {
        self.incrby(key, 1).await
    }

    #[allow(dead_code)]
    pub async fn incrby(&self, key: String, delta: i64) -> Result<i64, DbError> {
        validate_key_value_sizes(&key, 0)?;
        let mut inner = self.inner.write().await;
        let now = Instant::now();
        let (new_num, deadline) = match inner.entries.get(&key) {
            Some(entry) if !entry.is_expired_at(now) => {
                let num: i64 = entry.value.parse().map_err(|_| {
                    DbError::NotAnInteger("value is not an integer or out of range")
                })?;
                let next = num
                    .checked_add(delta)
                    .ok_or(DbError::Overflow("increment or decrement would overflow"))?;
                (next, entry.deadline)
            }
            _ => (delta, None),
        };
        let new_value = new_num.to_string();
        validate_key_value_sizes(&key, new_value.len())?;
        let evict = inner.plan_evictions(&self.config, &[(&key, new_value.len())], now)?;
        let prepared = PreparedMutation::IncrBy {
            key,
            new_value,
            new_num,
            deadline,
            evict,
        };
        let tick = self.next_tick();
        inner.apply_prepared(&prepared, tick, None);
        Ok(new_num)
    }

    #[allow(dead_code)]
    pub async fn decr(&self, key: String) -> Result<i64, DbError> {
        self.decrby(key, 1).await
    }

    #[allow(dead_code)]
    pub async fn decrby(&self, key: String, delta: i64) -> Result<i64, DbError> {
        validate_key_value_sizes(&key, 0)?;
        let mut inner = self.inner.write().await;
        let now = Instant::now();
        let (new_num, deadline) = match inner.entries.get(&key) {
            Some(entry) if !entry.is_expired_at(now) => {
                let num: i64 = entry.value.parse().map_err(|_| {
                    DbError::NotAnInteger("value is not an integer or out of range")
                })?;
                let next = num
                    .checked_sub(delta)
                    .ok_or(DbError::Overflow("increment or decrement would overflow"))?;
                (next, entry.deadline)
            }
            _ => {
                let next = 0_i64
                    .checked_sub(delta)
                    .ok_or(DbError::Overflow("increment or decrement would overflow"))?;
                (next, None)
            }
        };
        let new_value = new_num.to_string();
        validate_key_value_sizes(&key, new_value.len())?;
        let evict = inner.plan_evictions(&self.config, &[(&key, new_value.len())], now)?;
        let prepared = PreparedMutation::DecrBy {
            key,
            new_value,
            new_num,
            deadline,
            evict,
        };
        let tick = self.next_tick();
        inner.apply_prepared(&prepared, tick, None);
        Ok(new_num)
    }

    #[allow(dead_code)]
    pub async fn expire(&self, key: &str, seconds: u64) -> i64 {
        let mut inner = self.inner.write().await;
        if let Some(entry) = inner.entries.get_mut(key) {
            if entry.is_expired() {
                inner.remove_entry(key);
                0
            } else {
                entry.deadline = Some(Deadline::from_ttl_secs(seconds));
                1
            }
        } else {
            0
        }
    }

    #[allow(dead_code)]
    pub async fn persist(&self, key: &str) -> i64 {
        let mut inner = self.inner.write().await;
        if let Some(entry) = inner.entries.get_mut(key) {
            if entry.is_expired() {
                inner.remove_entry(key);
                0
            } else if entry.deadline.is_some() {
                entry.deadline = None;
                1
            } else {
                0
            }
        } else {
            0
        }
    }

    pub async fn ttl(&self, key: &str) -> i64 {
        let inner = self.inner.read().await;
        if let Some(entry) = inner.entries.get(key) {
            if entry.is_expired() {
                -2
            } else if let Some(d) = entry.deadline {
                let remaining = d.instant.saturating_duration_since(Instant::now());
                remaining.as_secs() as i64
            } else {
                -1
            }
        } else {
            -2
        }
    }

    pub async fn keys(&self, pattern: &str) -> Vec<String> {
        let inner = self.inner.read().await;
        let mut matched: Vec<String> = inner
            .entries
            .iter()
            .filter(|(k, e)| !e.is_expired() && glob_match(pattern, k))
            .map(|(k, _)| k.clone())
            .collect();
        matched.sort();
        matched
    }

    pub async fn purge_expired(&self) -> usize {
        let mut inner = self.inner.write().await;
        inner.purge_expired_inner()
    }

    pub async fn dbsize(&self) -> i64 {
        let inner = self.inner.read().await;
        inner.entries.values().filter(|e| !e.is_expired()).count() as i64
    }

    #[allow(dead_code)]
    pub async fn flushdb(&self) {
        let mut inner = self.inner.write().await;
        inner.entries.clear();
        inner.used_memory = 0;
    }

    #[allow(dead_code)]
    pub async fn mset(&self, pairs: &[(String, String)]) -> Result<(), DbError> {
        let deduped = deduplicate_mset_pairs(pairs);
        for (k, v) in &deduped {
            validate_key_value_sizes(k, v.len())?;
        }
        let writes: Vec<(&str, usize)> =
            deduped.iter().map(|(k, v)| (k.as_str(), v.len())).collect();
        let mut inner = self.inner.write().await;
        let now = Instant::now();
        let evict = inner.plan_evictions(&self.config, &writes, now)?;
        let prepared = PreparedMutation::Mset {
            pairs: deduped,
            evict,
        };
        let tick = self.next_tick();
        inner.apply_prepared(&prepared, tick, None);
        Ok(())
    }

    pub async fn mget(&self, keys: &[String]) -> Vec<Option<String>> {
        let inner = self.inner.read().await;
        keys.iter()
            .map(|key| match inner.entries.get(key) {
                Some(entry) if !entry.is_expired() => {
                    entry.touch(&self.access_clock);
                    Some(entry.value.clone())
                }
                _ => None,
            })
            .collect()
    }

    #[allow(dead_code)]
    pub async fn len(&self) -> usize {
        self.inner.read().await.entries.len()
    }

    #[allow(dead_code)]
    pub async fn stats_snapshot(&self) -> (usize, usize, usize, usize) {
        let inner = self.inner.read().await;
        let mut total = 0usize;
        let mut expired = 0usize;
        let mut active = 0usize;
        let mut size = 0usize;
        for entry in inner.entries.values() {
            total += 1;
            if entry.is_expired() {
                expired += 1;
            } else {
                active += 1;
                size += entry.value.len();
            }
        }
        (total, expired, active, size)
    }

    pub async fn strlen(&self, key: &str) -> i64 {
        let inner = self.inner.read().await;
        if let Some(entry) = inner.entries.get(key) {
            if entry.is_expired() {
                0
            } else {
                entry.value.len() as i64
            }
        } else {
            0
        }
    }

    #[allow(dead_code)]
    pub async fn append(&self, key: String, val: String) -> Result<i64, DbError> {
        let mut inner = self.inner.write().await;
        let now = Instant::now();
        let (base, deadline) = match inner.entries.get(&key) {
            Some(entry) if !entry.is_expired_at(now) => (entry.value.as_str(), entry.deadline),
            _ => ("", None),
        };
        let projected_len = base.len().checked_add(val.len()).ok_or_else(|| {
            DbError::ValueTooLarge(format!(
                "value exceeds maximum allowed size of {} bytes",
                MAX_VALUE_LEN
            ))
        })?;
        validate_key_value_sizes(&key, projected_len)?;
        let evict = inner.plan_evictions(&self.config, &[(&key, projected_len)], now)?;
        let mut new_value = String::with_capacity(projected_len);
        new_value.push_str(base);
        new_value.push_str(&val);
        let prepared = PreparedMutation::Append {
            key,
            new_len: projected_len as i64,
            new_value,
            deadline,
            evict,
        };
        let tick = self.next_tick();
        inner.apply_prepared(&prepared, tick, None);
        Ok(projected_len as i64)
    }
}

fn apply_recovered_delta(
    inner: &mut DbInner,
    key: &str,
    delta: i64,
    is_add: bool,
    tick: u64,
    now: Instant,
    seq: u64,
) -> Result<(), String> {
    let (new_num, deadline) = match inner.entries.get(key) {
        Some(entry) if !entry.is_expired_at(now) => {
            let num: i64 = entry
                .value
                .parse()
                .map_err(|_| format!("non-integer value in AOF seq={}", seq))?;
            let next = if is_add {
                num.checked_add(delta)
            } else {
                num.checked_sub(delta)
            }
            .ok_or_else(|| format!("integer overflow in AOF seq={}", seq))?;
            (next, entry.deadline)
        }
        _ => {
            let next = if is_add {
                delta
            } else {
                0_i64
                    .checked_sub(delta)
                    .ok_or_else(|| format!("integer overflow in AOF seq={}", seq))?
            };
            (next, None)
        }
    };
    let val = new_num.to_string();
    validate_key_value_sizes(key, val.len()).map_err(|e| e.to_string())?;
    inner.insert_entry(key.to_string(), val, deadline, tick);
    Ok(())
}

fn glob_match(pattern: &str, text: &str) -> bool {
    let p: Vec<char> = pattern.chars().collect();
    let t: Vec<char> = text.chars().collect();
    let (mut pi, mut ti) = (0, 0);
    let mut star_pi: Option<usize> = None;
    let mut star_ti = 0;

    while ti < t.len() {
        if pi < p.len() && (p[pi] == '?' || p[pi] == t[ti]) {
            pi += 1;
            ti += 1;
        } else if pi < p.len() && p[pi] == '*' {
            star_pi = Some(pi);
            star_ti = ti;
            pi += 1;
        } else if let Some(sp) = star_pi {
            pi = sp + 1;
            star_ti += 1;
            ti = star_ti;
        } else {
            return false;
        }
    }

    while pi < p.len() && p[pi] == '*' {
        pi += 1;
    }

    pi == p.len()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn set_get_del_and_exists_work() {
        let db = Db::new();
        db.set("user:1".into(), "yudha".into()).await.unwrap();
        assert_eq!(db.get("user:1").await.as_deref(), Some("yudha"));
        assert_eq!(db.exists(&["user:1".into(), "missing".into()]).await, 1);
        assert_eq!(db.del(&["user:1".into()]).await, 1);
        assert_eq!(db.get("user:1").await, None);
    }

    #[tokio::test]
    async fn incr_decr_and_persist_work() {
        let db = Db::new();
        assert_eq!(db.incr("hits".into()).await.unwrap(), 1);
        assert_eq!(db.incr("hits".into()).await.unwrap(), 2);
        assert_eq!(db.decr("hits".into()).await.unwrap(), 1);

        assert_eq!(db.expire("hits", 60).await, 1);
        assert!(db.ttl("hits").await >= 0);
        assert_eq!(db.persist("hits").await, 1);
        assert_eq!(db.ttl("hits").await, -1);
        assert_eq!(db.persist("hits").await, 0);
    }

    #[tokio::test]
    async fn decrby_works() {
        let db = Db::new();
        assert_eq!(db.decrby("counter".to_string(), 5).await.unwrap(), -5);
        assert_eq!(db.decrby("counter".to_string(), 3).await.unwrap(), -8);
        assert_eq!(db.decr("counter".to_string()).await.unwrap(), -9);
    }

    #[tokio::test]
    async fn decrby_i64_min_does_not_panic() {
        let db = Db::new();
        // New key
        assert_eq!(
            db.decrby("k".into(), i64::MIN).await,
            Err(DbError::Overflow("increment or decrement would overflow"))
        );
        assert_eq!(db.get("k").await, None);
        // Existing key
        db.set("e".into(), "0".into()).await.unwrap();
        assert_eq!(
            db.decrby("e".into(), i64::MIN).await,
            Err(DbError::Overflow("increment or decrement would overflow"))
        );
        assert_eq!(db.get("e").await.as_deref(), Some("0"));
        // Expired key
        db.set_with_ttl("x".into(), "5".into(), Some(0))
            .await
            .unwrap();
        assert_eq!(
            db.decrby("x".into(), i64::MIN).await,
            Err(DbError::Overflow("increment or decrement would overflow"))
        );
    }

    #[tokio::test]
    async fn del_on_expired_key_returns_zero() {
        let db = Db::new();
        db.set_with_ttl("x".into(), "v".into(), Some(0))
            .await
            .unwrap();
        db.set("y".into(), "v".into()).await.unwrap();
        assert_eq!(db.del(&["x".to_string(), "y".to_string()]).await, 1);
        assert_eq!(db.del(&["x".to_string()]).await, 0);
        assert_eq!(db.len().await, 0);
    }

    #[tokio::test]
    async fn reads_of_expired_key_return_none_without_mutation() {
        let db = Db::new();
        db.set_with_ttl("x".into(), "v".into(), Some(0))
            .await
            .unwrap();
        assert_eq!(db.get("x").await, None);
        assert_eq!(db.mget(&["x".to_string()]).await, vec![None]);
        assert_eq!(db.exists(&["x".to_string()]).await, 0);
        assert_eq!(db.ttl("x").await, -2);
        assert_eq!(db.strlen("x").await, 0);
        assert_eq!(db.dbsize().await, 0);
        // Physical cleanup is left to the reaper.
        assert_eq!(db.len().await, 1);
        assert_eq!(db.purge_expired().await, 1);
    }

    #[tokio::test]
    async fn incrby_works() {
        let db = Db::new();
        assert_eq!(db.incrby("counter".into(), 5).await.unwrap(), 5);
        assert_eq!(db.incrby("counter".into(), 3).await.unwrap(), 8);
        assert_eq!(db.incrby("counter".into(), -2).await.unwrap(), 6);
        assert_eq!(db.incrby("neg".into(), -10).await.unwrap(), -10);
        assert_eq!(db.incrby("neg".into(), 5).await.unwrap(), -5);
    }

    #[tokio::test]
    async fn keys_glob_matching_and_expiration_work() {
        let db = Db::new();
        db.mset(&[
            ("user:1".into(), "a".into()),
            ("user:2".into(), "b".into()),
            ("session:9".into(), "c".into()),
        ])
        .await
        .unwrap();
        db.set_with_ttl("temp".into(), "x".into(), Some(0))
            .await
            .unwrap();

        assert_eq!(db.keys("user:*").await, vec!["user:1", "user:2"]);
        assert_eq!(db.keys("user:?").await, vec!["user:1", "user:2"]);
        assert_eq!(db.keys("*").await, vec!["session:9", "user:1", "user:2"]);
        assert_eq!(db.dbsize().await, 3);
    }

    #[tokio::test]
    async fn strlen_and_append_work() {
        let db = Db::new();
        assert_eq!(db.strlen("mystr").await, 0);

        assert_eq!(db.append("mystr".into(), "Hello".into()).await.unwrap(), 5);
        assert_eq!(db.strlen("mystr").await, 5);
        assert_eq!(db.get("mystr").await, Some("Hello".into()));

        assert_eq!(
            db.append("mystr".into(), " World".into()).await.unwrap(),
            11
        );
        assert_eq!(db.strlen("mystr").await, 11);
        assert_eq!(db.get("mystr").await, Some("Hello World".into()));

        db.set_with_ttl("temp_str".into(), "abc".into(), Some(0))
            .await
            .unwrap();
        assert_eq!(db.strlen("temp_str").await, 0);
        assert_eq!(db.append("temp_str".into(), "xyz".into()).await.unwrap(), 3);
        assert_eq!(db.get("temp_str").await, Some("xyz".into()));
    }

    #[tokio::test]
    async fn eviction_volatile_ttl_prioritizes_earliest_expiring_keys() {
        let db = Db::with_config(DbConfig {
            max_memory_bytes: None,
            max_keys: Some(3),
            eviction_policy: EvictionPolicy::VolatileTtl,
        });

        db.set("persist".into(), "keep".into()).await.unwrap();
        db.set_with_ttl("ttl_long".into(), "v1".into(), Some(300))
            .await
            .unwrap();
        db.set_with_ttl("ttl_short".into(), "v2".into(), Some(10))
            .await
            .unwrap();

        db.set("new_key".into(), "v3".into()).await.unwrap();

        assert_eq!(db.len().await, 3);
        assert_eq!(db.get("ttl_short").await, None);
        assert_eq!(db.get("persist").await.as_deref(), Some("keep"));
        assert_eq!(db.get("ttl_long").await.as_deref(), Some("v1"));
        assert_eq!(db.get("new_key").await.as_deref(), Some("v3"));

        db.set("another".into(), "v4".into()).await.unwrap();
        assert_eq!(db.get("ttl_long").await, None);
        assert_eq!(db.len().await, 3);
    }

    #[tokio::test]
    async fn eviction_allkeys_lru_evicts_least_recently_accessed() {
        let db = Db::with_config(DbConfig {
            max_memory_bytes: None,
            max_keys: Some(2),
            eviction_policy: EvictionPolicy::AllKeysLru,
        });

        db.set("k1".into(), "v1".into()).await.unwrap();
        db.set("k2".into(), "v2".into()).await.unwrap();

        assert_eq!(db.get("k1").await.as_deref(), Some("v1"));

        db.set("k3".into(), "v3".into()).await.unwrap();

        assert_eq!(db.len().await, 2);
        assert_eq!(db.get("k2").await, None);
        assert_eq!(db.get("k1").await.as_deref(), Some("v1"));
        assert_eq!(db.get("k3").await.as_deref(), Some("v3"));
    }

    #[tokio::test]
    async fn eviction_volatile_lru_preserves_persistent_keys() {
        let db = Db::with_config(DbConfig {
            max_memory_bytes: None,
            max_keys: Some(3),
            eviction_policy: EvictionPolicy::VolatileLru,
        });

        db.set("persist".into(), "p".into()).await.unwrap();
        db.set_with_ttl("v1".into(), "a".into(), Some(100))
            .await
            .unwrap();
        db.set_with_ttl("v2".into(), "b".into(), Some(100))
            .await
            .unwrap();

        assert_eq!(db.get("v1").await.as_deref(), Some("a"));

        db.set("v3".into(), "c".into()).await.unwrap();
        assert_eq!(db.get("v2").await, None);
        assert_eq!(db.get("persist").await.as_deref(), Some("p"));
        assert_eq!(db.get("v1").await.as_deref(), Some("a"));
        assert_eq!(db.get("v3").await.as_deref(), Some("c"));
    }

    #[tokio::test]
    async fn eviction_enforces_max_memory_bytes_and_tracks_usage() {
        let single_entry_size = entry_memory_bytes(2, 100);
        let db = Db::with_config(DbConfig {
            max_memory_bytes: Some(single_entry_size * 2),
            max_keys: None,
            eviction_policy: EvictionPolicy::AllKeysLru,
        });

        let payload = "x".repeat(100);
        db.set("k1".into(), payload.clone()).await.unwrap();
        db.set("k2".into(), payload.clone()).await.unwrap();
        assert_eq!(db.used_memory().await, single_entry_size * 2);

        let _ = db.get("k1").await;
        db.set("k3".into(), payload).await.unwrap();

        assert!(db.used_memory().await <= single_entry_size * 2);
        assert_eq!(db.get("k2").await, None);
        assert!(db.get("k1").await.is_some());
        assert!(db.get("k3").await.is_some());

        db.flushdb().await;
        assert_eq!(db.used_memory().await, 0);
    }

    #[tokio::test]
    async fn concurrent_reads_and_evictions_do_not_deadlock() {
        let db = Db::with_config(DbConfig {
            max_memory_bytes: None,
            max_keys: Some(8),
            eviction_policy: EvictionPolicy::AllKeysLru,
        });

        let mut handles = Vec::new();
        for writer_id in 0..4 {
            let db_w = db.clone();
            handles.push(tokio::spawn(async move {
                for i in 0..50 {
                    let _ = db_w
                        .set(format!("k:{}:{}", writer_id, i), format!("v:{}", i))
                        .await;
                }
            }));
        }
        for reader_id in 0..4 {
            let db_r = db.clone();
            handles.push(tokio::spawn(async move {
                for i in 0..50 {
                    let _ = db_r.get(&format!("k:{}:{}", reader_id, i % 10)).await;
                }
            }));
        }

        for h in handles {
            h.await.unwrap();
        }
        assert!(db.len().await <= 8);
    }

    // -------------------------------------------------------------------------
    // Batch 3.1 Regression Tests: NEW-04A, NEW-04B, REG-02, NEW-05
    // -------------------------------------------------------------------------

    #[tokio::test]
    async fn new_04a_rejects_oversized_value_without_evicting_existing_keys() {
        let limit = entry_memory_bytes(2, 20) * 2;
        let db = Db::with_config(DbConfig {
            max_memory_bytes: Some(limit),
            max_keys: None,
            eviction_policy: EvictionPolicy::AllKeysLru,
        });

        db.set("k1".into(), "hello".into()).await.unwrap();
        db.set("k2".into(), "world".into()).await.unwrap();

        // Single value exceeds total memory budget -> must fail without evicting k1/k2.
        let oversized = "z".repeat(limit + 10);
        assert!(matches!(
            db.set("k3".into(), oversized.clone()).await,
            Err(DbError::OutOfMemory(_))
        ));
        assert_eq!(db.get("k1").await.as_deref(), Some("hello"));
        assert_eq!(db.get("k2").await.as_deref(), Some("world"));
        assert_eq!(db.get("k3").await, None);

        // Overwriting existing key k1 with oversized value preserves original value.
        assert!(matches!(
            db.set("k1".into(), oversized).await,
            Err(DbError::OutOfMemory(_))
        ));
        assert_eq!(db.get("k1").await.as_deref(), Some("hello"));
        assert_eq!(db.get("k2").await.as_deref(), Some("world"));
    }

    #[tokio::test]
    async fn new_04a_rejects_mutations_when_max_keys_is_zero() {
        let db = Db::with_config(DbConfig {
            max_memory_bytes: None,
            max_keys: Some(0),
            eviction_policy: EvictionPolicy::AllKeysLru,
        });

        assert!(matches!(
            db.set("a".into(), "1".into()).await,
            Err(DbError::OutOfMemory(_))
        ));
        assert!(matches!(
            db.incr("counter".into()).await,
            Err(DbError::OutOfMemory(_))
        ));
        assert!(matches!(
            db.append("s".into(), "hi".into()).await,
            Err(DbError::OutOfMemory(_))
        ));
        assert_eq!(db.len().await, 0);
    }

    #[tokio::test]
    async fn new_04a_volatile_policies_reject_when_no_volatile_keys_exist() {
        for policy in [EvictionPolicy::VolatileTtl, EvictionPolicy::VolatileLru] {
            let db = Db::with_config(DbConfig {
                max_memory_bytes: None,
                max_keys: Some(2),
                eviction_policy: policy,
            });
            db.set("p1".into(), "v1".into()).await.unwrap();
            db.set("p2".into(), "v2".into()).await.unwrap();

            assert!(matches!(
                db.set("p3".into(), "v3".into()).await,
                Err(DbError::OutOfMemory(_))
            ));
            assert_eq!(db.len().await, 2);
            assert_eq!(db.get("p1").await.as_deref(), Some("v1"));
            assert_eq!(db.get("p2").await.as_deref(), Some("v2"));
            assert_eq!(db.get("p3").await, None);
        }
    }

    #[tokio::test]
    async fn new_04a_append_exceeding_memory_budget_preserves_state() {
        let budget = entry_memory_bytes(2, 20) + entry_memory_bytes(2, 5);
        let db = Db::with_config(DbConfig {
            max_memory_bytes: Some(budget),
            max_keys: None,
            eviction_policy: EvictionPolicy::AllKeysLru,
        });

        db.set("k1".into(), "12345".into()).await.unwrap();
        db.set("k2".into(), "abcde".into()).await.unwrap();

        // Appending enough bytes so k1 alone exceeds `budget` must fail without
        // mutating k1 or evicting k2.
        let huge_suffix = "x".repeat(budget);
        assert!(matches!(
            db.append("k1".into(), huge_suffix).await,
            Err(DbError::OutOfMemory(_))
        ));
        assert_eq!(db.get("k1").await.as_deref(), Some("12345"));
        assert_eq!(db.get("k2").await.as_deref(), Some("abcde"));
    }

    #[tokio::test]
    async fn new_04b_mset_atomic_capacity_admission_and_duplicate_keys() {
        let db = Db::with_config(DbConfig {
            max_memory_bytes: None,
            max_keys: Some(2),
            eviction_policy: EvictionPolicy::AllKeysLru,
        });

        db.set("keep".into(), "orig".into()).await.unwrap();

        // Impossible 3-key MSET must fail atomically without evicting `keep` or partial commit.
        let err = db
            .mset(&[
                ("a".into(), "1".into()),
                ("b".into(), "2".into()),
                ("c".into(), "3".into()),
            ])
            .await;
        assert!(matches!(err, Err(DbError::OutOfMemory(_))));
        assert_eq!(db.get("keep").await.as_deref(), Some("orig"));
        assert_eq!(db.get("a").await, None);
        assert_eq!(db.get("b").await, None);
        assert_eq!(db.get("c").await, None);

        // Duplicate keys in one MSET collapse to 2 distinct keys (last-write-wins) and succeed.
        db.mset(&[
            ("a".into(), "first".into()),
            ("b".into(), "two".into()),
            ("a".into(), "second".into()),
        ])
        .await
        .unwrap();
        assert_eq!(db.len().await, 2);
        assert_eq!(db.get("a").await.as_deref(), Some("second"));
        assert_eq!(db.get("b").await.as_deref(), Some("two"));
        assert_eq!(db.get("keep").await, None);
    }

    #[tokio::test]
    async fn reg_02_enforces_consistent_max_value_len_on_set_and_append() {
        let db = Db::new();
        let exact = "a".repeat(MAX_VALUE_LEN);
        db.set("exact".into(), exact).await.unwrap();
        assert_eq!(db.strlen("exact").await, MAX_VALUE_LEN as i64);

        // Appending 1 more byte exceeds MAX_VALUE_LEN and must fail without mutating.
        assert!(matches!(
            db.append("exact".into(), "b".into()).await,
            Err(DbError::ValueTooLarge(_))
        ));
        assert_eq!(db.strlen("exact").await, MAX_VALUE_LEN as i64);

        // Direct SET over MAX_VALUE_LEN is rejected.
        let too_big = "a".repeat(MAX_VALUE_LEN + 1);
        assert!(matches!(
            db.set("too_big".into(), too_big).await,
            Err(DbError::ValueTooLarge(_))
        ));
        assert_eq!(db.get("too_big").await, None);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn new_05_concurrent_lru_timestamps_never_regress() {
        tokio::time::timeout(Duration::from_secs(10), async {
            let clock = Arc::new(AtomicU64::new(0));
            let entry = Arc::new(Entry {
                value: "hot".into(),
                deadline: None,
                last_accessed: AtomicU64::new(0),
            });

            let mut handles = Vec::new();
            for _ in 0..4 {
                let clock = Arc::clone(&clock);
                let entry = Arc::clone(&entry);
                handles.push(tokio::spawn(async move {
                    let mut observed_prev = 0u64;
                    for _ in 0..25_000 {
                        entry.touch(&clock);
                        let cur = entry.last_access_tick();
                        assert!(
                            cur >= observed_prev,
                            "LRU timestamp regressed: {} < {}",
                            cur,
                            observed_prev
                        );
                        observed_prev = cur;
                    }
                }));
            }

            for h in handles {
                h.await.unwrap();
            }
            assert_eq!(entry.last_access_tick(), 100_000);
        })
        .await
        .expect("concurrent LRU test timed out (possible deadlock)");
    }
}
