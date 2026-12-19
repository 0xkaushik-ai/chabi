//! Unified data store for Chabi.

use crate::commands::sorted_set::SortedSet;
use crate::RwLock;
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

pub type StringStore = Arc<RwLock<HashMap<Vec<u8>, Vec<u8>>>>;
pub type ListStore = Arc<RwLock<HashMap<Vec<u8>, VecDeque<Vec<u8>>>>>;
pub type SetStore = Arc<RwLock<HashMap<Vec<u8>, HashSet<Vec<u8>>>>>;
pub type HashStore = Arc<RwLock<HashMap<Vec<u8>, HashMap<Vec<u8>, Vec<u8>>>>>;
pub type SortedSetStore = Arc<RwLock<HashMap<Vec<u8>, SortedSet>>>;
pub type HllStore = Arc<RwLock<HashMap<Vec<u8>, Vec<u8>>>>;
pub type ExpirationStore = Arc<RwLock<HashMap<Vec<u8>, Instant>>>;

/// Unified data store holding all Redis-like data structures.
/// Each field is `Arc<RwLock<...>>`, so `Clone` is cheap (atomic ref-count bumps).
#[derive(Clone)]
pub struct DataStore {
    pub strings: StringStore,
    pub lists: ListStore,
    pub sets: SetStore,
    pub hashes: HashStore,
    pub sorted_sets: SortedSetStore,
    pub hll: HllStore,
    pub expirations: ExpirationStore,
}

impl DataStore {
    pub fn new() -> Self {
        DataStore {
            strings: Arc::new(RwLock::new(HashMap::new())),
            lists: Arc::new(RwLock::new(HashMap::new())),
            sets: Arc::new(RwLock::new(HashMap::new())),
            hashes: Arc::new(RwLock::new(HashMap::new())),
            sorted_sets: Arc::new(RwLock::new(HashMap::new())),
            hll: Arc::new(RwLock::new(HashMap::new())),
            expirations: Arc::new(RwLock::new(HashMap::new())),
        }
    }

    pub async fn flush(&self) {
        self.strings.write().await.clear();
        self.lists.write().await.clear();
        self.sets.write().await.clear();
        self.hashes.write().await.clear();
        self.sorted_sets.write().await.clear();
        self.hll.write().await.clear();
        self.expirations.write().await.clear();
    }

    pub async fn key_type(&self, key: &[u8]) -> Option<KeyType> {
        if self.strings.read().await.contains_key(key) {
            Some(KeyType::String)
        } else if self.lists.read().await.contains_key(key) {
            Some(KeyType::List)
        } else if self.sets.read().await.contains_key(key) {
            Some(KeyType::Set)
        } else if self.hashes.read().await.contains_key(key) {
            Some(KeyType::Hash)
        } else if self.sorted_sets.read().await.contains_key(key) {
            Some(KeyType::ZSet)
        } else if self.hll.read().await.contains_key(key) {
            Some(KeyType::Hll)
        } else {
            None
        }
    }

    pub async fn remove_key(&self, key: &[u8]) -> bool {
        let mut removed = self.strings.write().await.remove(key).is_some();
        removed |= self.lists.write().await.remove(key).is_some();
        removed |= self.sets.write().await.remove(key).is_some();
        removed |= self.hashes.write().await.remove(key).is_some();
        removed |= self.sorted_sets.write().await.remove(key).is_some();
        removed |= self.hll.write().await.remove(key).is_some();
        self.expirations.write().await.remove(key);
        removed
    }

    /// Deletes the key if its TTL has passed. Returns true if it was removed.
    pub async fn expire_if_needed(&self, key: &[u8]) -> bool {
        let expired = matches!(
            self.expirations.read().await.get(key),
            Some(deadline) if *deadline <= Instant::now()
        );
        if expired {
            self.remove_key(key).await;
        }
        expired
    }

    /// Deletes whichever of `keys` have expired and returns them.
    pub async fn expire_many(&self, keys: &[Vec<u8>]) -> Vec<Vec<u8>> {
        let expired: Vec<Vec<u8>> = {
            let exps = self.expirations.read().await;
            if exps.is_empty() {
                return Vec::new();
            }
            let now = Instant::now();
            keys.iter()
                .filter(|k| matches!(exps.get(k.as_slice()), Some(d) if *d <= now))
                .cloned()
                .collect()
        };
        for key in &expired {
            self.remove_key(key).await;
        }
        expired
    }

    /// Returns up to `limit` keys whose TTL has passed, without removing them.
    pub async fn collect_expired(&self, limit: usize) -> Vec<Vec<u8>> {
        let now = Instant::now();
        self.expirations
            .read()
            .await
            .iter()
            .filter(|(_, deadline)| **deadline <= now)
            .take(limit)
            .map(|(k, _)| k.clone())
            .collect()
    }

    /// Removes `key` from every type store except `keep`. The TTL is left alone.
    pub async fn remove_except(&self, key: &[u8], keep: KeyType) {
        self.remove_except_many(&[key], keep).await;
    }

    /// Like `remove_except` for several keys, taking each store's lock once.
    pub async fn remove_except_many<K: AsRef<[u8]>>(&self, keys: &[K], keep: KeyType) {
        fn drop_keys<V, K: AsRef<[u8]>>(map: &mut HashMap<Vec<u8>, V>, keys: &[K]) {
            if !map.is_empty() {
                for key in keys {
                    map.remove(key.as_ref());
                }
            }
        }
        if keep != KeyType::String {
            drop_keys(&mut *self.strings.write().await, keys);
        }
        if keep != KeyType::List {
            drop_keys(&mut *self.lists.write().await, keys);
        }
        if keep != KeyType::Set {
            drop_keys(&mut *self.sets.write().await, keys);
        }
        if keep != KeyType::Hash {
            drop_keys(&mut *self.hashes.write().await, keys);
        }
        if keep != KeyType::ZSet {
            drop_keys(&mut *self.sorted_sets.write().await, keys);
        }
        if keep != KeyType::Hll {
            drop_keys(&mut *self.hll.write().await, keys);
        }
    }

    /// Build a point-in-time snapshot of all stores. Keys that have already expired are skipped.
    pub async fn build_snapshot(&self) -> Snapshot {
        let strings_guard = self.strings.read().await;
        let lists_guard = self.lists.read().await;
        let sets_guard = self.sets.read().await;
        let hashes_guard = self.hashes.read().await;
        let sorted_sets_guard = self.sorted_sets.read().await;
        let hll_guard = self.hll.read().await;
        let expirations_guard = self.expirations.read().await;

        let now_instant = Instant::now();
        let now_ms = epoch_millis(SystemTime::now());
        let mut exps: HashMap<Vec<u8>, u64> = HashMap::new();
        let mut expired: HashSet<&Vec<u8>> = HashSet::new();
        for (k, deadline) in expirations_guard.iter() {
            if *deadline <= now_instant {
                expired.insert(k);
                continue;
            }
            let remaining = deadline.duration_since(now_instant).as_millis() as u64;
            exps.insert(k.clone(), now_ms.saturating_add(remaining));
        }

        fn live<V: Clone>(
            map: &HashMap<Vec<u8>, V>,
            expired: &HashSet<&Vec<u8>>,
        ) -> HashMap<Vec<u8>, V> {
            if expired.is_empty() {
                return map.clone();
            }
            map.iter()
                .filter(|(k, _)| !expired.contains(k))
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect()
        }

        Snapshot {
            strings: live(&strings_guard, &expired),
            lists: live(&lists_guard, &expired),
            sets: live(&sets_guard, &expired),
            hashes: live(&hashes_guard, &expired),
            sorted_sets: live(&sorted_sets_guard, &expired),
            hll: live(&hll_guard, &expired),
            expirations_epoch_ms: exps,
        }
    }

    /// Restore all stores from a snapshot. Keys whose expiry passed while offline are dropped.
    pub async fn restore_from_snapshot(&self, mut snapshot: Snapshot) {
        let now_ms = epoch_millis(SystemTime::now());
        let now_instant = Instant::now();
        let mut exp = self.expirations.write().await;
        exp.clear();
        for (k, at_ms) in std::mem::take(&mut snapshot.expirations_epoch_ms) {
            if at_ms > now_ms {
                exp.insert(k, now_instant + Duration::from_millis(at_ms - now_ms));
            } else {
                snapshot.strings.remove(&k);
                snapshot.lists.remove(&k);
                snapshot.sets.remove(&k);
                snapshot.hashes.remove(&k);
                snapshot.sorted_sets.remove(&k);
                snapshot.hll.remove(&k);
            }
        }
        drop(exp);

        *self.strings.write().await = snapshot.strings;
        *self.lists.write().await = snapshot.lists;
        *self.sets.write().await = snapshot.sets;
        *self.hashes.write().await = snapshot.hashes;
        *self.sorted_sets.write().await = snapshot.sorted_sets;
        *self.hll.write().await = snapshot.hll;
    }
}

fn epoch_millis(t: SystemTime) -> u64 {
    t.duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

impl Default for DataStore {
    fn default() -> Self {
        Self::new()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KeyType {
    String,
    List,
    Set,
    Hash,
    ZSet,
    Hll,
}

impl KeyType {
    pub fn name(self) -> &'static str {
        match self {
            KeyType::String | KeyType::Hll => "string",
            KeyType::List => "list",
            KeyType::Set => "set",
            KeyType::Hash => "hash",
            KeyType::ZSet => "zset",
        }
    }
}

/// Serializable snapshot of all data stores.
#[derive(Serialize, Deserialize, Default)]
pub struct Snapshot {
    pub strings: HashMap<Vec<u8>, Vec<u8>>,
    pub lists: HashMap<Vec<u8>, VecDeque<Vec<u8>>>,
    pub sets: HashMap<Vec<u8>, HashSet<Vec<u8>>>,
    pub hashes: HashMap<Vec<u8>, HashMap<Vec<u8>, Vec<u8>>>,
    pub sorted_sets: HashMap<Vec<u8>, SortedSet>,
    pub hll: HashMap<Vec<u8>, Vec<u8>>,
    pub expirations_epoch_ms: HashMap<Vec<u8>, u64>,
}

#[cfg(test)]
mod tests {
    use super::*;

    fn k(s: &str) -> Vec<u8> {
        s.as_bytes().to_vec()
    }

    #[tokio::test]
    async fn test_datastore_new_empty() {
        let store = DataStore::new();
        assert!(store.strings.read().await.is_empty());
        assert!(store.lists.read().await.is_empty());
        assert!(store.sets.read().await.is_empty());
        assert!(store.hashes.read().await.is_empty());
        assert!(store.sorted_sets.read().await.is_empty());
        assert!(store.hll.read().await.is_empty());
        assert!(store.expirations.read().await.is_empty());
    }

    #[tokio::test]
    async fn test_build_and_restore_snapshot() {
        let store = DataStore::new();
        store.strings.write().await.insert(k("k1"), k("v1"));
        store
            .lists
            .write()
            .await
            .insert(k("l1"), vec![k("a")].into());

        let snapshot = store.build_snapshot().await;
        assert_eq!(snapshot.strings.len(), 1);
        assert_eq!(snapshot.lists.len(), 1);

        let store2 = DataStore::new();
        store2.restore_from_snapshot(snapshot).await;
        assert_eq!(
            store2.strings.read().await.get(b"k1".as_slice()),
            Some(&k("v1"))
        );
        assert_eq!(
            store2
                .lists
                .read()
                .await
                .get(b"l1".as_slice())
                .unwrap()
                .len(),
            1
        );
    }

    #[tokio::test]
    async fn test_default_impl() {
        let store = DataStore::default();
        assert!(store.strings.read().await.is_empty());
    }

    #[tokio::test]
    async fn test_snapshot_with_expirations() {
        let store = DataStore::new();
        store.strings.write().await.insert(k("k1"), k("v1"));
        let deadline = Instant::now() + Duration::from_millis(3_600_500);
        store.expirations.write().await.insert(k("k1"), deadline);

        let snapshot = store.build_snapshot().await;
        assert_eq!(snapshot.strings.len(), 1);
        let ts = *snapshot.expirations_epoch_ms.get(b"k1".as_slice()).unwrap();
        let now_ms = epoch_millis(SystemTime::now());
        assert!(ts > now_ms + 3_600_000);
        assert!(ts < now_ms + 3_601_000);
    }

    #[tokio::test]
    async fn test_restore_snapshot_with_expirations() {
        let store = DataStore::new();
        store.strings.write().await.insert(k("k1"), k("v1"));
        let deadline = Instant::now() + Duration::from_secs(3600);
        store.expirations.write().await.insert(k("k1"), deadline);

        let snapshot = store.build_snapshot().await;

        let store2 = DataStore::new();
        store2.restore_from_snapshot(snapshot).await;
        assert_eq!(
            store2.strings.read().await.get(b"k1".as_slice()),
            Some(&k("v1"))
        );
        assert!(store2
            .expirations
            .read()
            .await
            .contains_key(b"k1".as_slice()));
    }

    #[tokio::test]
    async fn test_snapshot_skips_expired_keys() {
        let store = DataStore::new();
        store.strings.write().await.insert(k("gone"), k("v"));
        store.strings.write().await.insert(k("kept"), k("v"));
        store
            .expirations
            .write()
            .await
            .insert(k("gone"), Instant::now() - Duration::from_millis(1));

        let snapshot = store.build_snapshot().await;
        assert!(!snapshot.strings.contains_key(b"gone".as_slice()));
        assert!(snapshot.strings.contains_key(b"kept".as_slice()));
        assert!(snapshot.expirations_epoch_ms.is_empty());
    }

    #[tokio::test]
    async fn test_restore_drops_keys_expired_while_offline() {
        let mut snapshot = Snapshot::default();
        snapshot.strings.insert(k("old"), k("v"));
        snapshot.lists.insert(k("oldlist"), vec![k("a")].into());
        snapshot.strings.insert(k("live"), k("v"));
        snapshot.expirations_epoch_ms.insert(k("old"), 1);
        snapshot.expirations_epoch_ms.insert(k("oldlist"), 1);

        let store = DataStore::new();
        store.restore_from_snapshot(snapshot).await;
        assert!(!store.strings.read().await.contains_key(b"old".as_slice()));
        assert!(store.lists.read().await.is_empty());
        assert!(store.strings.read().await.contains_key(b"live".as_slice()));
        assert!(store.expirations.read().await.is_empty());
    }

    #[tokio::test]
    async fn test_snapshot_is_binary_safe() {
        let store = DataStore::new();
        store
            .strings
            .write()
            .await
            .insert(vec![0xff, 0x00], vec![0xfe, 0x0d, 0x0a]);
        let snapshot = store.build_snapshot().await;
        let store2 = DataStore::new();
        store2.restore_from_snapshot(snapshot).await;
        assert_eq!(
            store2.strings.read().await.get([0xff, 0x00].as_slice()),
            Some(&vec![0xfe, 0x0d, 0x0a])
        );
    }

    #[tokio::test]
    async fn test_snapshot_with_sorted_sets_and_hll() {
        use crate::commands::sorted_set::SortedSet;
        let store = DataStore::new();
        let mut zset = SortedSet::new();
        zset.insert(k("member1"), 1.0);
        zset.insert(k("member2"), 2.0);
        store.sorted_sets.write().await.insert(k("zkey"), zset);
        store
            .hll
            .write()
            .await
            .insert(k("hll1"), vec![1, 2, 3, 4, 5, 6, 7, 8]);

        let snapshot = store.build_snapshot().await;
        assert_eq!(snapshot.sorted_sets.len(), 1);
        assert_eq!(snapshot.hll.len(), 1);

        let store2 = DataStore::new();
        store2.restore_from_snapshot(snapshot).await;
        let ss = store2.sorted_sets.read().await;
        let zset = ss.get(b"zkey".as_slice()).unwrap();
        assert_eq!(zset.len(), 2);
        assert_eq!(zset.score(b"member1"), Some(1.0));
    }

    #[tokio::test]
    async fn test_snapshot_all_types() {
        let store = DataStore::new();
        store.strings.write().await.insert(k("s1"), k("v1"));
        store
            .lists
            .write()
            .await
            .insert(k("l1"), vec![k("a")].into());
        store
            .sets
            .write()
            .await
            .insert(k("set1"), HashSet::from([k("m1")]));
        store
            .hashes
            .write()
            .await
            .insert(k("h1"), HashMap::from([(k("f1"), k("v1"))]));

        let snapshot = store.build_snapshot().await;
        assert_eq!(snapshot.strings.len(), 1);
        assert_eq!(snapshot.lists.len(), 1);
        assert_eq!(snapshot.sets.len(), 1);
        assert_eq!(snapshot.hashes.len(), 1);

        let store2 = DataStore::new();
        store2.restore_from_snapshot(snapshot).await;
        assert_eq!(store2.strings.read().await.len(), 1);
        assert_eq!(store2.lists.read().await.len(), 1);
        assert_eq!(store2.sets.read().await.len(), 1);
        assert_eq!(store2.hashes.read().await.len(), 1);
    }

    #[tokio::test]
    async fn test_clone_is_cheap() {
        let store = DataStore::new();
        store.strings.write().await.insert(k("k"), k("v"));
        let store2 = store.clone();
        assert_eq!(
            store2.strings.read().await.get(b"k".as_slice()),
            Some(&k("v"))
        );
    }

    #[tokio::test]
    async fn test_key_type_and_remove_key() {
        let store = DataStore::new();
        store
            .lists
            .write()
            .await
            .insert(k("l"), vec![k("a")].into());
        store
            .expirations
            .write()
            .await
            .insert(k("l"), Instant::now() + Duration::from_secs(60));
        assert_eq!(store.key_type(b"l").await, Some(KeyType::List));
        assert_eq!(store.key_type(b"missing").await, None);
        assert!(store.remove_key(b"l").await);
        assert_eq!(store.key_type(b"l").await, None);
        assert!(store.expirations.read().await.is_empty());
        assert!(!store.remove_key(b"l").await);
    }

    #[tokio::test]
    async fn test_expire_if_needed() {
        let store = DataStore::new();
        store.strings.write().await.insert(k("a"), k("1"));
        store.strings.write().await.insert(k("b"), k("1"));
        store
            .expirations
            .write()
            .await
            .insert(k("a"), Instant::now() - Duration::from_millis(1));
        store
            .expirations
            .write()
            .await
            .insert(k("b"), Instant::now() + Duration::from_secs(60));
        assert!(store.expire_if_needed(b"a").await);
        assert!(!store.expire_if_needed(b"b").await);
        assert!(!store.strings.read().await.contains_key(b"a".as_slice()));
        assert!(store.strings.read().await.contains_key(b"b".as_slice()));
    }

    #[tokio::test]
    async fn test_collect_expired() {
        let store = DataStore::new();
        for i in 0..10 {
            let key = format!("k{}", i).into_bytes();
            store
                .sets
                .write()
                .await
                .insert(key.clone(), HashSet::from([k("m")]));
            let deadline = if i < 6 {
                Instant::now() - Duration::from_millis(1)
            } else {
                Instant::now() + Duration::from_secs(60)
            };
            store.expirations.write().await.insert(key, deadline);
        }
        assert_eq!(store.collect_expired(100).await.len(), 6);
        assert_eq!(store.collect_expired(4).await.len(), 4);
        for key in store.collect_expired(100).await {
            assert!(store.expire_if_needed(&key).await);
        }
        assert_eq!(store.sets.read().await.len(), 4);
        assert_eq!(store.expirations.read().await.len(), 4);
    }

    #[tokio::test]
    async fn test_remove_except() {
        let store = DataStore::new();
        store.strings.write().await.insert(k("x"), k("1"));
        store
            .sets
            .write()
            .await
            .insert(k("x"), HashSet::from([k("m")]));
        store.remove_except(b"x", KeyType::Set).await;
        assert!(store.strings.read().await.is_empty());
        assert_eq!(store.key_type(b"x").await, Some(KeyType::Set));
    }

    #[tokio::test]
    async fn test_flush() {
        let store = DataStore::new();
        store.strings.write().await.insert(k("a"), k("1"));
        store.hll.write().await.insert(k("h"), vec![0]);
        store
            .expirations
            .write()
            .await
            .insert(k("a"), Instant::now() + Duration::from_secs(60));
        store.flush().await;
        assert!(store.strings.read().await.is_empty());
        assert!(store.hll.read().await.is_empty());
        assert!(store.expirations.read().await.is_empty());
    }

    #[tokio::test]
    async fn test_expire_many_and_remove_except_many() {
        let store = DataStore::new();
        store.strings.write().await.insert(k("a"), k("1"));
        store.strings.write().await.insert(k("b"), k("2"));
        store
            .lists
            .write()
            .await
            .insert(k("c"), vec![k("x")].into());
        store
            .expirations
            .write()
            .await
            .insert(k("a"), Instant::now() - Duration::from_secs(1));
        store
            .expirations
            .write()
            .await
            .insert(k("b"), Instant::now() + Duration::from_secs(100));

        let expired = store.expire_many(&[k("a"), k("b"), k("c")]).await;
        assert_eq!(expired, vec![k("a")]);
        assert!(!store.strings.read().await.contains_key(b"a".as_slice()));
        assert!(store.strings.read().await.contains_key(b"b".as_slice()));

        store
            .remove_except_many(&[k("b"), k("c")], KeyType::String)
            .await;
        assert!(store.strings.read().await.contains_key(b"b".as_slice()));
        assert!(store.lists.read().await.is_empty());
    }
}
