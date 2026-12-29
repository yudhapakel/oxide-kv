use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::RwLock;

#[derive(Clone)]
struct Entry {
    value: String,
    expires_at: Option<Instant>,
}

impl Entry {
    fn is_expired(&self) -> bool {
        if let Some(exp) = self.expires_at {
            Instant::now() >= exp
        } else {
            false
        }
    }
}

#[derive(Clone)]
pub struct Db {
    entries: Arc<RwLock<HashMap<String, Entry>>>,
}

impl Db {
    pub fn new() -> Self {
        Db {
            entries: Arc::new(RwLock::new(HashMap::new())),
        }
    }

    pub async fn set(&self, key: String, value: String) {
        self.set_with_ttl(key, value, None).await;
    }

    pub async fn set_with_ttl(&self, key: String, value: String, ttl_secs: Option<u64>) {
        let mut map = self.entries.write().await;
        let expires_at = ttl_secs.map(|sec| Instant::now() + Duration::from_secs(sec));
        map.insert(key, Entry { value, expires_at });
    }

    pub async fn get(&self, key: &str) -> Option<String> {
        let map = self.entries.read().await;
        match map.get(key) {
            Some(entry) if !entry.is_expired() => Some(entry.value.clone()),
            _ => None,
        }
    }

    pub async fn del(&self, keys: &[String]) -> i64 {
        let mut map = self.entries.write().await;
        let mut count = 0;
        for key in keys {
            if let Some(entry) = map.remove(key) {
                if !entry.is_expired() {
                    count += 1;
                }
            }
        }
        count
    }

    pub async fn exists(&self, keys: &[String]) -> i64 {
        let map = self.entries.read().await;
        let mut count = 0;
        for key in keys {
            if let Some(entry) = map.get(key) {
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
        let mut map = self.entries.write().await;
        if let Some(entry) = map.get_mut(&key) {
            if entry.is_expired() {
                entry.value = delta.to_string();
                entry.expires_at = None;
                return Ok(delta);
            }
            let mut num: i64 = entry
                .value
                .parse()
                .map_err(|_| "value is not an integer or out of range")?;
            num = num
                .checked_add(delta)
                .ok_or("increment or decrement would overflow")?;
            entry.value = num.to_string();
            Ok(num)
        } else {
            map.insert(
                key,
                Entry {
                    value: delta.to_string(),
                    expires_at: None,
                },
            );
            Ok(delta)
        }
    }

    pub async fn decr(&self, key: String) -> Result<i64, &'static str> {
        self.decrby(key, 1).await
    }

    pub async fn decrby(&self, key: String, delta: i64) -> Result<i64, &'static str> {
        let mut map = self.entries.write().await;
        if let Some(entry) = map.get_mut(&key) {
            if entry.is_expired() {
                let val = 0_i64
                    .checked_sub(delta)
                    .ok_or("increment or decrement would overflow")?;
                entry.value = val.to_string();
                entry.expires_at = None;
                return Ok(val);
            }
            let mut num: i64 = entry
                .value
                .parse()
                .map_err(|_| "value is not an integer or out of range")?;
            num = num
                .checked_sub(delta)
                .ok_or("increment or decrement would overflow")?;
            entry.value = num.to_string();
            Ok(num)
        } else {
            let val = 0_i64
                .checked_sub(delta)
                .ok_or("increment or decrement would overflow")?;
            map.insert(
                key,
                Entry {
                    value: val.to_string(),
                    expires_at: None,
                },
            );
            Ok(val)
        }
    }

    pub async fn expire(&self, key: &str, seconds: u64) -> i64 {
        let mut map = self.entries.write().await;
        if let Some(entry) = map.get_mut(key) {
            if entry.is_expired() {
                map.remove(key);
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
        let mut map = self.entries.write().await;
        if let Some(entry) = map.get_mut(key) {
            if entry.is_expired() {
                map.remove(key);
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
        let map = self.entries.read().await;
        if let Some(entry) = map.get(key) {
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
        let map = self.entries.read().await;
        let mut matched: Vec<String> = map
            .iter()
            .filter(|(k, e)| !e.is_expired() && glob_match(pattern, k))
            .map(|(k, _)| k.clone())
            .collect();
        matched.sort();
        matched
    }

    pub async fn purge_expired(&self) -> usize {
        let mut map = self.entries.write().await;
        let before_count = map.len();
        map.retain(|_, entry| !entry.is_expired());
        before_count - map.len()
    }

    pub async fn dbsize(&self) -> i64 {
        let map = self.entries.read().await;
        map.values().filter(|e| !e.is_expired()).count() as i64
    }

    pub async fn flushdb(&self) {
        let mut map = self.entries.write().await;
        map.clear();
    }

    pub async fn mset(&self, pairs: &[(String, String)]) {
        let mut map = self.entries.write().await;
        for (k, v) in pairs {
            map.insert(
                k.clone(),
                Entry {
                    value: v.clone(),
                    expires_at: None,
                },
            );
        }
    }

    pub async fn mget(&self, keys: &[String]) -> Vec<Option<String>> {
        let map = self.entries.read().await;
        keys.iter()
            .map(|key| match map.get(key) {
                Some(entry) if !entry.is_expired() => Some(entry.value.clone()),
                _ => None,
            })
            .collect()
    }

    pub async fn len(&self) -> usize {
        self.entries.read().await.len()
    }

    pub async fn stats_snapshot(&self) -> (usize, usize, usize, usize) {
        let entries = self.entries.read().await;
        let mut total = 0usize;
        let mut expired = 0usize;
        let mut active = 0usize;
        let mut size = 0usize;
        for entry in entries.values() {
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
        let map = self.entries.read().await;
        if let Some(entry) = map.get(key) {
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
        let mut map = self.entries.write().await;
        if let Some(entry) = map.get_mut(&key) {
            if entry.is_expired() {
                let len = val.len() as i64;
                map.insert(
                    key,
                    Entry {
                        value: val,
                        expires_at: None,
                    },
                );
                len
            } else {
                entry.value.push_str(&val);
                entry.value.len() as i64
            }
        } else {
            let len = val.len() as i64;
            map.insert(
                key,
                Entry {
                    value: val,
                    expires_at: None,
                },
            );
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
}
