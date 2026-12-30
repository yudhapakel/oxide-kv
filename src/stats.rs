use crate::db::Db;

/// Ringkasan statistik runtime dari in-memory key-value store.
#[allow(dead_code)]
#[derive(Clone, Debug, Default)]
pub struct Stats {
    pub total_keys: usize,
    pub expired_keys: usize,
    pub active_keys: usize,
    pub total_size_bytes: usize,
}

#[allow(dead_code)]
impl Stats {
    pub async fn snapshot(db: &Db) -> Self {
        let (total_keys, expired_keys, active_keys, total_size_bytes) = db.stats_snapshot().await;

        Stats {
            total_keys,
            expired_keys,
            active_keys,
            total_size_bytes,
        }
    }

    pub fn summary(&self) -> String {
        format!(
            "keys={} active={} expired={} size_bytes={}",
            self.total_keys, self.active_keys, self.expired_keys, self.total_size_bytes
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn stats_snapshot_counts_expired_and_active_keys() {
        let db = Db::new();
        db.set("active:1".into(), "hello".into()).await.unwrap();
        db.set_with_ttl("expired:1".into(), "bye".into(), Some(0))
            .await
            .unwrap();

        let stats = Stats::snapshot(&db).await;
        assert_eq!(stats.total_keys, 2);
        assert_eq!(stats.active_keys, 1);
        assert_eq!(stats.expired_keys, 1);
        assert_eq!(stats.total_size_bytes, 5);
        assert_eq!(stats.summary(), "keys=2 active=1 expired=1 size_bytes=5");
    }

    #[tokio::test]
    async fn stats_empty_db_returns_zeros() {
        let db = Db::new();
        let stats = Stats::snapshot(&db).await;
        assert_eq!(stats.total_keys, 0);
        assert_eq!(stats.active_keys, 0);
        assert_eq!(stats.expired_keys, 0);
        assert_eq!(stats.total_size_bytes, 0);
    }
}
