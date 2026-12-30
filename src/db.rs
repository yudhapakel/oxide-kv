use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};
use tokio::sync::RwLock;

/// Eviction strategy applied when memory or key capacity limits are exceeded.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EvictionPolicy {
    /// Prioritize evicting keys with an explicit TTL (nearest expiration first),
    /// falling back to least recently accessed (LRU) if no volatile keys remain.
    VolatileTtl,
    /// Evict least recently accessed keys among those that have an explicit TTL.
    VolatileLru,
    /// Evict least recently accessed keys across the entire keyspace.
    AllKeysLru,
}

/// Runtime capacity and eviction configuration for [`Db`].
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
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SnapshotEntry {
    pub key: String,
    pub value: String,
    pub remaining_ttl: Option<Duration>,
}

struct Entry {
    value: String,
    expires_at: Option<Instant>,
    /// Logical access timestamp updated atomically under a read lock (zero lock upgrades).
    last_accessed: AtomicU64,
}

impl Entry {
    fn is_expired(&self) -> bool {
        if let Some(exp) = self.expires_at {
            Instant::now() >= exp
        } else {
            false
        }
    }

    fn touch(&self, clock: &AtomicU64) {
        let tick = clock.fetch_add(1, Ordering::Relaxed) + 1;
        self.last_accessed.store(tick, Ordering::Relaxed);
    }

    fn last_access_tick(&self) -> u64 {
        self.last_accessed.load(Ordering::Relaxed)
    }
}

fn entry_memory_bytes(key_len: usize, value_len: usize) -> usize {
    key_len + value_len + std::mem::size_of::<Entry>()
}

struct DbInner {
    entries: HashMap<String, Entry>,
    used_memory: usize,
}

impl DbInner {
    fn new() -> Self {
        Self {
            entries: HashMap::new(),
            used_memory: 0,
        }
    }

    fn insert_entry(
        &mut self,
        key: String,
        value: String,
        expires_at: Option<Instant>,
        tick: u64,
    ) {
        let key_len = key.len();
        let new_bytes = entry_memory_bytes(key_len, value.len());
        if let Some(old) = self.entries.insert(
            key,
            Entry {
                value,
                expires_at,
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
        let before = self.entries.len();
        let mut freed = 0usize;
        self.entries.retain(|k, entry| {
            if entry.is_expired() {
                freed = freed.saturating_add(entry_memory_bytes(k.len(), entry.value.len()));
                false
            } else {
                true
            }
        });
        self.used_memory = self.used_memory.saturating_sub(freed);
        before - self.entries.len()
    }

    fn is_over_limit(&self, config: &DbConfig) -> bool {
        if let Some(max_mem) = config.max_memory_bytes {
            if self.used_memory > max_mem {
                return true;
            }
        }
        if let Some(max_keys) = config.max_keys {
            if self.entries.len() > max_keys {
                return true;
            }
        }
        false
    }

    fn select_victim(&self, policy: EvictionPolicy, protected_key: Option<&str>) -> Option<String> {
        let is_eligible = |k: &String| protected_key.is_none_or(|p| k.as_str() != p);

        match policy {
            EvictionPolicy::VolatileTtl => {
                // Prioritize keys with an explicit TTL (earliest expiration first, tie-break LRU).
                let volatile_victim = self
                    .entries
                    .iter()
                    .filter(|(k, e)| is_eligible(k) && e.expires_at.is_some())
                    .min_by_key(|(_, e)| (e.expires_at.unwrap(), e.last_access_tick()))
                    .map(|(k, _)| k.clone());

                if volatile_victim.is_some() {
                    return volatile_victim;
                }

                // Fall back to all-keys LRU if no volatile keys remain.
                self.entries
                    .iter()
                    .filter(|(k, _)| is_eligible(k))
                    .min_by_key(|(_, e)| e.last_access_tick())
                    .map(|(k, _)| k.clone())
            }
            EvictionPolicy::VolatileLru => self
                .entries
                .iter()
                .filter(|(k, e)| is_eligible(k) && e.expires_at.is_some())
                .min_by_key(|(_, e)| e.last_access_tick())
                .map(|(k, _)| k.clone()),
            EvictionPolicy::AllKeysLru => self
                .entries
                .iter()
                .filter(|(k, _)| is_eligible(k))
                .min_by_key(|(_, e)| e.last_access_tick())
                .map(|(k, _)| k.clone()),
        }
    }

    fn evict_if_needed(&mut self, config: &DbConfig, protected_key: Option<&str>) -> usize {
        if !self.is_over_limit(config) {
            return 0;
        }

        // First reclaim already-expired keys before evicting live entries.
        let mut evicted = self.purge_expired_inner();

        while self.is_over_limit(config) {
            let Some(victim) = self.select_victim(config.eviction_policy, protected_key) else {
                break;
            };
            if self.remove_entry(&victim).is_some() {
                evicted += 1;
            } else {
                break;
            }
        }

        evicted
    }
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

    fn next_tick(&self) -> u64 {
        self.access_clock.fetch_add(1, Ordering::Relaxed) + 1
    }

    #[allow(dead_code)]
    pub async fn used_memory(&self) -> usize {
        self.inner.read().await.used_memory
    }

    /// Capture a point-in-time snapshot of all non-expired keys under a brief read lock.
    pub async fn snapshot_entries(&self) -> Vec<SnapshotEntry> {
        let inner = self.inner.read().await;
        let now = Instant::now();
        let mut snapshot = Vec::with_capacity(inner.entries.len());
        for (key, entry) in &inner.entries {
            if let Some(exp) = entry.expires_at {
                if now >= exp {
                    continue;
                }
                snapshot.push(SnapshotEntry {
                    key: key.clone(),
                    value: entry.value.clone(),
                    remaining_ttl: Some(exp.saturating_duration_since(now)),
                });
            } else {
                snapshot.push(SnapshotEntry {
                    key: key.clone(),
                    value: entry.value.clone(),
                    remaining_ttl: None,
                });
            }
        }
        snapshot
    }

    /// Restore an entry loaded from an RDB snapshot with sub-second TTL precision.
    pub async fn restore_snapshot_entry(&self, entry: SnapshotEntry) {
        let mut inner = self.inner.write().await;
        let expires_at = entry.remaining_ttl.map(|d| Instant::now() + d);
        let tick = self.next_tick();
        let key_ref = entry.key.clone();
        inner.insert_entry(entry.key, entry.value, expires_at, tick);
        inner.evict_if_needed(&self.config, Some(&key_ref));
    }

    pub async fn set(&self, key: String, value: String) {
        self.set_with_ttl(key, value, None).await;
    }

    pub async fn set_with_ttl(&self, key: String, value: String, ttl_secs: Option<u64>) {
        let mut inner = self.inner.write().await;
        let expires_at = ttl_secs.map(|sec| Instant::now() + Duration::from_secs(sec));
        let tick = self.next_tick();
        let key_copy = key.clone();
        inner.insert_entry(key, value, expires_at, tick);
        inner.evict_if_needed(&self.config, Some(&key_copy));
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

    pub async fn del(&self, keys: &[String]) -> i64 {
        let mut inner = self.inner.write().await;
        let mut count = 0;
        for key in keys {
            if let Some(entry) = inner.remove_entry(key) {
                if !entry.is_expired() {
                    count += 1;
                }
            }
        }
        count
    }

    pub async fn exists(&self, keys: &[String]) -> i64 {
        let inner = self.inner.read().await;
        let mut count = 0;
        for key in keys {
            if let Some(entry) = inner.entries.get(key) {
                if !entry.is_expired() {
                    count += 1;
                }
            }
        }
        count
    }

    pub async fn incr(&self, key: String) -> Result<i64, &'static str> {
        self.incrby(key, 1).await
    }

    pub async fn incrby(&self, key: String, delta: i64) -> Result<i64, &'static str> {
        let mut inner = self.inner.write().await;
        let tick = self.next_tick();
        let key_copy = key.clone();
        if let Some(entry) = inner.entries.get_mut(&key) {
            if entry.is_expired() {
                let new_val = delta.to_string();
                let old_len = entry.value.len();
                let new_len = new_val.len();
                entry.value = new_val;
                entry.expires_at = None;
                entry.last_accessed.store(tick, Ordering::Relaxed);
                inner.used_memory = inner
                    .used_memory
                    .saturating_sub(old_len)
                    .saturating_add(new_len);
                inner.evict_if_needed(&self.config, Some(&key_copy));
                return Ok(delta);
            }
            let mut num: i64 = entry
                .value
                .parse()
                .map_err(|_| "value is not an integer or out of range")?;
            num = num
                .checked_add(delta)
                .ok_or("increment or decrement would overflow")?;
            let new_val = num.to_string();
            let old_len = entry.value.len();
            let new_len = new_val.len();
            entry.value = new_val;
            entry.last_accessed.store(tick, Ordering::Relaxed);
            inner.used_memory = inner
                .used_memory
                .saturating_sub(old_len)
                .saturating_add(new_len);
            inner.evict_if_needed(&self.config, Some(&key_copy));
            Ok(num)
        } else {
            inner.insert_entry(key, delta.to_string(), None, tick);
            inner.evict_if_needed(&self.config, Some(&key_copy));
            Ok(delta)
        }
    }

    pub async fn decr(&self, key: String) -> Result<i64, &'static str> {
        self.decrby(key, 1).await
    }

    pub async fn decrby(&self, key: String, delta: i64) -> Result<i64, &'static str> {
        let mut inner = self.inner.write().await;
        let tick = self.next_tick();
        let key_copy = key.clone();
        if let Some(entry) = inner.entries.get_mut(&key) {
            if entry.is_expired() {
                let val = 0_i64
                    .checked_sub(delta)
                    .ok_or("increment or decrement would overflow")?;
                let new_val = val.to_string();
                let old_len = entry.value.len();
                let new_len = new_val.len();
                entry.value = new_val;
                entry.expires_at = None;
                entry.last_accessed.store(tick, Ordering::Relaxed);
                inner.used_memory = inner
                    .used_memory
                    .saturating_sub(old_len)
                    .saturating_add(new_len);
                inner.evict_if_needed(&self.config, Some(&key_copy));
                return Ok(val);
            }
            let mut num: i64 = entry
                .value
                .parse()
                .map_err(|_| "value is not an integer or out of range")?;
            num = num
                .checked_sub(delta)
                .ok_or("increment or decrement would overflow")?;
            let new_val = num.to_string();
            let old_len = entry.value.len();
            let new_len = new_val.len();
            entry.value = new_val;
            entry.last_accessed.store(tick, Ordering::Relaxed);
            inner.used_memory = inner
                .used_memory
                .saturating_sub(old_len)
                .saturating_add(new_len);
            inner.evict_if_needed(&self.config, Some(&key_copy));
            Ok(num)
        } else {
            let val = 0_i64
                .checked_sub(delta)
                .ok_or("increment or decrement would overflow")?;
            inner.insert_entry(key, val.to_string(), None, tick);
            inner.evict_if_needed(&self.config, Some(&key_copy));
            Ok(val)
        }
    }

    pub async fn expire(&self, key: &str, seconds: u64) -> i64 {
        let mut inner = self.inner.write().await;
        if let Some(entry) = inner.entries.get_mut(key) {
            if entry.is_expired() {
                inner.remove_entry(key);
                0
            } else {
                entry.expires_at = Some(Instant::now() + Duration::from_secs(seconds));
                1
            }
        } else {
            0
        }
    }

    pub async fn persist(&self, key: &str) -> i64 {
        let mut inner = self.inner.write().await;
        if let Some(entry) = inner.entries.get_mut(key) {
            if entry.is_expired() {
                inner.remove_entry(key);
                0
            } else if entry.expires_at.is_some() {
                entry.expires_at = None;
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
            } else if let Some(exp) = entry.expires_at {
                let remaining = exp.saturating_duration_since(Instant::now());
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

    pub async fn flushdb(&self) {
        let mut inner = self.inner.write().await;
        inner.entries.clear();
        inner.used_memory = 0;
    }

    pub async fn mset(&self, pairs: &[(String, String)]) {
        let mut inner = self.inner.write().await;
        for (k, v) in pairs {
            let tick = self.next_tick();
            inner.insert_entry(k.clone(), v.clone(), None, tick);
            inner.evict_if_needed(&self.config, Some(k));
        }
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

    pub async fn append(&self, key: String, val: String) -> i64 {
        let mut inner = self.inner.write().await;
        let tick = self.next_tick();
        let key_copy = key.clone();
        if let Some(entry) = inner.entries.get_mut(&key) {
            if entry.is_expired() {
                let len = val.len() as i64;
                inner.insert_entry(key, val, None, tick);
                inner.evict_if_needed(&self.config, Some(&key_copy));
                len
            } else {
                let added = val.len();
                entry.value.push_str(&val);
                entry.last_accessed.store(tick, Ordering::Relaxed);
                let len = entry.value.len() as i64;
                inner.used_memory = inner.used_memory.saturating_add(added);
                inner.evict_if_needed(&self.config, Some(&key_copy));
                len
            }
        } else {
            let len = val.len() as i64;
            inner.insert_entry(key, val, None, tick);
            inner.evict_if_needed(&self.config, Some(&key_copy));
            len
        }
    }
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
        db.set("user:1".into(), "yudha".into()).await;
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
            Err("increment or decrement would overflow")
        );
        assert_eq!(db.get("k").await, None);
        // Existing key
        db.set("e".into(), "0".into()).await;
        assert_eq!(
            db.decrby("e".into(), i64::MIN).await,
            Err("increment or decrement would overflow")
        );
        assert_eq!(db.get("e").await.as_deref(), Some("0"));
        // Expired key
        db.set_with_ttl("x".into(), "5".into(), Some(0)).await;
        std::thread::sleep(std::time::Duration::from_millis(1100));
        assert_eq!(
            db.decrby("x".into(), i64::MIN).await,
            Err("increment or decrement would overflow")
        );
    }

    #[tokio::test]
    async fn del_on_expired_key_returns_zero() {
        let db = Db::new();
        db.set_with_ttl("x".into(), "v".into(), Some(0)).await;
        db.set("y".into(), "v".into()).await;
        assert_eq!(db.del(&["x".to_string(), "y".to_string()]).await, 1);
        assert_eq!(db.del(&["x".to_string()]).await, 0);
        assert_eq!(db.len().await, 0);
    }

    #[tokio::test]
    async fn reads_of_expired_key_return_none_without_mutation() {
        let db = Db::new();
        db.set_with_ttl("x".into(), "v".into(), Some(0)).await;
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
        // Test basic INCRBY
        assert_eq!(db.incrby("counter".into(), 5).await.unwrap(), 5);
        assert_eq!(db.incrby("counter".into(), 3).await.unwrap(), 8);
        // Test negative delta
        assert_eq!(db.incrby("counter".into(), -2).await.unwrap(), 6);
        // Test starting from non-existing key with negative delta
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
        .await;
        db.set_with_ttl("temp".into(), "x".into(), Some(0)).await;

        assert_eq!(db.keys("user:*").await, vec!["user:1", "user:2"]);
        assert_eq!(db.keys("user:?").await, vec!["user:1", "user:2"]);
        assert_eq!(db.keys("*").await, vec!["session:9", "user:1", "user:2"]);
        assert_eq!(db.dbsize().await, 3);
    }

    #[tokio::test]
    async fn strlen_and_append_work() {
        let db = Db::new();
        // STRLEN on non-existing key returns 0
        assert_eq!(db.strlen("mystr").await, 0);

        // APPEND to non-existing key creates it
        assert_eq!(db.append("mystr".into(), "Hello".into()).await, 5);
        assert_eq!(db.strlen("mystr").await, 5);
        assert_eq!(db.get("mystr").await, Some("Hello".into()));

        // APPEND to existing key appends value
        assert_eq!(db.append("mystr".into(), " World".into()).await, 11);
        assert_eq!(db.strlen("mystr").await, 11);
        assert_eq!(db.get("mystr").await, Some("Hello World".into()));

        // Test expired key behavior
        db.set_with_ttl("temp_str".into(), "abc".into(), Some(0)).await;
        assert_eq!(db.strlen("temp_str").await, 0);
        assert_eq!(db.append("temp_str".into(), "xyz".into()).await, 3);
        assert_eq!(db.get("temp_str").await, Some("xyz".into()));
    }

    #[tokio::test]
    async fn eviction_volatile_ttl_prioritizes_earliest_expiring_keys() {
        let db = Db::with_config(DbConfig {
            max_memory_bytes: None,
            max_keys: Some(3),
            eviction_policy: EvictionPolicy::VolatileTtl,
        });

        db.set("persist".into(), "keep".into()).await;
        db.set_with_ttl("ttl_long".into(), "v1".into(), Some(300)).await;
        db.set_with_ttl("ttl_short".into(), "v2".into(), Some(10)).await;

        // Inserting a 4th key triggers eviction of `ttl_short` (earliest TTL).
        db.set("new_key".into(), "v3".into()).await;

        assert_eq!(db.len().await, 3);
        assert_eq!(db.get("ttl_short").await, None);
        assert_eq!(db.get("persist").await.as_deref(), Some("keep"));
        assert_eq!(db.get("ttl_long").await.as_deref(), Some("v1"));
        assert_eq!(db.get("new_key").await.as_deref(), Some("v3"));

        // Inserting a 5th key evicts `ttl_long` next (remaining volatile key).
        db.set("another".into(), "v4".into()).await;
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

        db.set("k1".into(), "v1".into()).await;
        db.set("k2".into(), "v2".into()).await;

        // Touch k1 via read lock so k2 becomes the least recently used.
        assert_eq!(db.get("k1").await.as_deref(), Some("v1"));

        db.set("k3".into(), "v3".into()).await;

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

        db.set("persist".into(), "p".into()).await;
        db.set_with_ttl("v1".into(), "a".into(), Some(100)).await;
        db.set_with_ttl("v2".into(), "b".into(), Some(100)).await;

        // Touch v1 so v2 is the LRU volatile key.
        assert_eq!(db.get("v1").await.as_deref(), Some("a"));

        db.set("v3".into(), "c".into()).await;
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
        db.set("k1".into(), payload.clone()).await;
        db.set("k2".into(), payload.clone()).await;
        assert_eq!(db.used_memory().await, single_entry_size * 2);

        // Accessing k1 makes k2 the LRU victim when k3 pushes memory over the cap.
        let _ = db.get("k1").await;
        db.set("k3".into(), payload).await;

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
                    db_w.set(format!("k:{}:{}", writer_id, i), format!("v:{}", i))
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
}
