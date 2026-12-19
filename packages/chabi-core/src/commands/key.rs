use crate::commands::sorted_set::SortedSet;
use crate::commands::{arg_bytes, arg_str, bulk, glob_match, CommandHandler};
use crate::resp::RespValue;
use crate::storage::DataStore;
use crate::Result;
use async_trait::async_trait;
use std::collections::{BTreeSet, HashMap, HashSet, VecDeque};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio::sync::{RwLockReadGuard, RwLockWriteGuard};

type Map<V> = HashMap<Vec<u8>, V>;

/// A value of any type, used to move or copy keys between names.
enum Value {
    String(Vec<u8>),
    List(VecDeque<Vec<u8>>),
    Set(HashSet<Vec<u8>>),
    Hash(HashMap<Vec<u8>, Vec<u8>>),
    ZSet(SortedSet),
    Hll(Vec<u8>),
}

/// Read access to every typed store.
struct KeyspaceRead<'a> {
    strings: RwLockReadGuard<'a, Map<Vec<u8>>>,
    lists: RwLockReadGuard<'a, Map<VecDeque<Vec<u8>>>>,
    sets: RwLockReadGuard<'a, Map<HashSet<Vec<u8>>>>,
    hashes: RwLockReadGuard<'a, Map<HashMap<Vec<u8>, Vec<u8>>>>,
    sorted_sets: RwLockReadGuard<'a, Map<SortedSet>>,
    hll: RwLockReadGuard<'a, Map<Vec<u8>>>,
}

impl<'a> KeyspaceRead<'a> {
    async fn lock(store: &'a DataStore) -> KeyspaceRead<'a> {
        KeyspaceRead {
            strings: store.strings.read().await,
            lists: store.lists.read().await,
            sets: store.sets.read().await,
            hashes: store.hashes.read().await,
            sorted_sets: store.sorted_sets.read().await,
            hll: store.hll.read().await,
        }
    }

    fn type_name(&self, key: &[u8]) -> &'static str {
        if self.strings.contains_key(key) || self.hll.contains_key(key) {
            "string"
        } else if self.lists.contains_key(key) {
            "list"
        } else if self.sets.contains_key(key) {
            "set"
        } else if self.hashes.contains_key(key) {
            "hash"
        } else if self.sorted_sets.contains_key(key) {
            "zset"
        } else {
            "none"
        }
    }

    fn contains(&self, key: &[u8]) -> bool {
        self.type_name(key) != "none"
    }

    /// All keys across every type, deduplicated and in byte order.
    fn all_keys(&self) -> BTreeSet<&Vec<u8>> {
        self.strings
            .keys()
            .chain(self.lists.keys())
            .chain(self.sets.keys())
            .chain(self.hashes.keys())
            .chain(self.sorted_sets.keys())
            .chain(self.hll.keys())
            .collect()
    }
}

/// Write access to every typed store plus the expiration table.
struct KeyspaceWrite<'a> {
    strings: RwLockWriteGuard<'a, Map<Vec<u8>>>,
    lists: RwLockWriteGuard<'a, Map<VecDeque<Vec<u8>>>>,
    sets: RwLockWriteGuard<'a, Map<HashSet<Vec<u8>>>>,
    hashes: RwLockWriteGuard<'a, Map<HashMap<Vec<u8>, Vec<u8>>>>,
    sorted_sets: RwLockWriteGuard<'a, Map<SortedSet>>,
    hll: RwLockWriteGuard<'a, Map<Vec<u8>>>,
    expirations: RwLockWriteGuard<'a, Map<Instant>>,
}

impl<'a> KeyspaceWrite<'a> {
    async fn lock(store: &'a DataStore) -> KeyspaceWrite<'a> {
        KeyspaceWrite {
            strings: store.strings.write().await,
            lists: store.lists.write().await,
            sets: store.sets.write().await,
            hashes: store.hashes.write().await,
            sorted_sets: store.sorted_sets.write().await,
            hll: store.hll.write().await,
            expirations: store.expirations.write().await,
        }
    }

    fn contains(&self, key: &[u8]) -> bool {
        self.strings.contains_key(key)
            || self.lists.contains_key(key)
            || self.sets.contains_key(key)
            || self.hashes.contains_key(key)
            || self.sorted_sets.contains_key(key)
            || self.hll.contains_key(key)
    }

    fn get_cloned(&self, key: &[u8]) -> Option<Value> {
        if let Some(v) = self.strings.get(key) {
            Some(Value::String(v.clone()))
        } else if let Some(v) = self.lists.get(key) {
            Some(Value::List(v.clone()))
        } else if let Some(v) = self.sets.get(key) {
            Some(Value::Set(v.clone()))
        } else if let Some(v) = self.hashes.get(key) {
            Some(Value::Hash(v.clone()))
        } else if let Some(v) = self.sorted_sets.get(key) {
            Some(Value::ZSet(v.clone()))
        } else {
            self.hll.get(key).map(|v| Value::Hll(v.clone()))
        }
    }

    /// Remove the value (of whatever type) without touching its TTL.
    fn take_value(&mut self, key: &[u8]) -> Option<Value> {
        let mut taken = None;
        if let Some(v) = self.strings.remove(key) {
            taken = Some(Value::String(v));
        }
        if let Some(v) = self.lists.remove(key) {
            taken = Some(Value::List(v));
        }
        if let Some(v) = self.sets.remove(key) {
            taken = Some(Value::Set(v));
        }
        if let Some(v) = self.hashes.remove(key) {
            taken = Some(Value::Hash(v));
        }
        if let Some(v) = self.sorted_sets.remove(key) {
            taken = Some(Value::ZSet(v));
        }
        if let Some(v) = self.hll.remove(key) {
            taken = Some(Value::Hll(v));
        }
        taken
    }

    fn put_value(&mut self, key: Vec<u8>, value: Value) {
        match value {
            Value::String(v) => {
                self.strings.insert(key, v);
            }
            Value::List(v) => {
                self.lists.insert(key, v);
            }
            Value::Set(v) => {
                self.sets.insert(key, v);
            }
            Value::Hash(v) => {
                self.hashes.insert(key, v);
            }
            Value::ZSet(v) => {
                self.sorted_sets.insert(key, v);
            }
            Value::Hll(v) => {
                self.hll.insert(key, v);
            }
        }
    }

    /// Delete the key and its TTL. Returns whether it existed.
    fn remove(&mut self, key: &[u8]) -> bool {
        self.expirations.remove(key);
        self.take_value(key).is_some()
    }

    /// Set `dest` to `value`, replacing any existing value and TTL with `ttl`.
    fn overwrite(&mut self, dest: Vec<u8>, value: Value, ttl: Option<Instant>) {
        self.remove(&dest);
        if let Some(deadline) = ttl {
            self.expirations.insert(dest.clone(), deadline);
        }
        self.put_value(dest, value);
    }
}

fn now_epoch_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64
}

/// Shared implementation of EXPIRE, PEXPIRE, EXPIREAT and PEXPIREAT.
/// `unit_ms` is 1000 for second-based commands and 1 for millisecond-based ones.
async fn expire_generic(
    store: &DataStore,
    args: &[RespValue],
    name: &str,
    unit_ms: i64,
    absolute: bool,
) -> RespValue {
    if args.len() != 2 {
        return RespValue::Error(format!(
            "ERR wrong number of arguments for '{}' command",
            name
        ));
    }
    let key = match arg_bytes(&args[0]) {
        Some(k) => k,
        None => return RespValue::Error("ERR invalid key".to_string()),
    };
    let value: i64 = match arg_str(&args[1]).and_then(|s| s.parse().ok()) {
        Some(v) if !absolute || v >= 0 => v,
        _ => return RespValue::Error("ERR value is not an integer or out of range".to_string()),
    };
    let invalid = || RespValue::Error(format!("ERR invalid expire time in '{}' command", name));

    let ms = match value.checked_mul(unit_ms) {
        Some(ms) => ms,
        None => return invalid(),
    };
    let now_ms = now_epoch_ms();
    let at_ms = if absolute {
        ms
    } else {
        match now_ms.checked_add(ms) {
            Some(at) => at,
            None => return invalid(),
        }
    };
    let deadline = if at_ms <= now_ms {
        None
    } else {
        match Instant::now().checked_add(Duration::from_millis((at_ms - now_ms) as u64)) {
            Some(d) => Some(d),
            None => return invalid(),
        }
    };

    let mut ks = KeyspaceWrite::lock(store).await;
    if !ks.contains(&key) {
        return RespValue::Integer(0);
    }
    match deadline {
        Some(d) => {
            ks.expirations.insert(key, d);
        }
        None => {
            ks.remove(&key);
        }
    }
    RespValue::Integer(1)
}

// --- KEYS (cross-type with glob support) ---

#[derive(Clone)]
pub struct KeysCommand {
    store: DataStore,
}

impl KeysCommand {
    pub fn new(store: DataStore) -> Self {
        KeysCommand { store }
    }
}

#[async_trait]
impl CommandHandler for KeysCommand {
    async fn execute(&self, args: Vec<RespValue>) -> Result<RespValue> {
        if args.len() != 1 {
            return Ok(RespValue::Error(
                "ERR wrong number of arguments for 'keys' command".to_string(),
            ));
        }
        let pattern = match arg_bytes(&args[0]) {
            Some(p) => p,
            None => return Ok(RespValue::Error("ERR invalid pattern".to_string())),
        };

        let ks = KeyspaceRead::lock(&self.store).await;
        let filtered: Vec<RespValue> = ks
            .all_keys()
            .into_iter()
            .filter(|k| glob_match(&pattern, k))
            .map(|k| bulk(k.clone()))
            .collect();

        Ok(RespValue::Array(Some(filtered)))
    }
}

// --- TTL (cross-type) ---

#[derive(Clone)]
pub struct TTLCommand {
    store: DataStore,
}

impl TTLCommand {
    pub fn new(store: DataStore) -> Self {
        TTLCommand { store }
    }
}

#[async_trait]
impl CommandHandler for TTLCommand {
    async fn execute(&self, args: Vec<RespValue>) -> Result<RespValue> {
        if args.len() != 1 {
            return Ok(RespValue::Error(
                "ERR wrong number of arguments for 'ttl' command".to_string(),
            ));
        }
        let key = match arg_bytes(&args[0]) {
            Some(k) => k,
            None => return Ok(RespValue::Error("ERR invalid key".to_string())),
        };

        let now = Instant::now();
        let deadline = self.store.expirations.read().await.get(&key).copied();
        if let Some(deadline) = deadline {
            if deadline <= now {
                let mut ks = KeyspaceWrite::lock(&self.store).await;
                if ks.expirations.get(&key).is_some_and(|d| *d <= now) {
                    ks.remove(&key);
                }
                return Ok(RespValue::Integer(-2));
            } else {
                let remaining = deadline.saturating_duration_since(now).as_secs() as i64;
                return Ok(RespValue::Integer(remaining.max(0)));
            }
        }

        if KeyspaceRead::lock(&self.store).await.contains(&key) {
            Ok(RespValue::Integer(-1))
        } else {
            Ok(RespValue::Integer(-2))
        }
    }
}

// --- PTTL ---

#[derive(Clone)]
pub struct PTTLCommand {
    store: DataStore,
}

impl PTTLCommand {
    pub fn new(store: DataStore) -> Self {
        PTTLCommand { store }
    }
}

#[async_trait]
impl CommandHandler for PTTLCommand {
    async fn execute(&self, args: Vec<RespValue>) -> Result<RespValue> {
        if args.len() != 1 {
            return Ok(RespValue::Error(
                "ERR wrong number of arguments for 'pttl' command".to_string(),
            ));
        }
        let key = match arg_bytes(&args[0]) {
            Some(k) => k,
            None => return Ok(RespValue::Error("ERR invalid key".to_string())),
        };
        let now = Instant::now();
        let deadline = self.store.expirations.read().await.get(&key).copied();
        if let Some(deadline) = deadline {
            if deadline <= now {
                return Ok(RespValue::Integer(-2));
            } else {
                let remaining = deadline.saturating_duration_since(now).as_millis() as i64;
                return Ok(RespValue::Integer(remaining.max(0)));
            }
        }
        if KeyspaceRead::lock(&self.store).await.contains(&key) {
            Ok(RespValue::Integer(-1))
        } else {
            Ok(RespValue::Integer(-2))
        }
    }
}

// --- EXPIRE (cross-type) ---

#[derive(Clone)]
pub struct ExpireCommand {
    store: DataStore,
}

impl ExpireCommand {
    pub fn new(store: DataStore) -> Self {
        ExpireCommand { store }
    }
}

#[async_trait]
impl CommandHandler for ExpireCommand {
    async fn execute(&self, args: Vec<RespValue>) -> Result<RespValue> {
        Ok(expire_generic(&self.store, &args, "expire", 1000, false).await)
    }
}

// --- PEXPIRE ---

#[derive(Clone)]
pub struct PExpireCommand {
    store: DataStore,
}

impl PExpireCommand {
    pub fn new(store: DataStore) -> Self {
        PExpireCommand { store }
    }
}

#[async_trait]
impl CommandHandler for PExpireCommand {
    async fn execute(&self, args: Vec<RespValue>) -> Result<RespValue> {
        Ok(expire_generic(&self.store, &args, "pexpire", 1, false).await)
    }
}

// --- EXPIREAT ---

#[derive(Clone)]
pub struct ExpireAtCommand {
    store: DataStore,
}

impl ExpireAtCommand {
    pub fn new(store: DataStore) -> Self {
        ExpireAtCommand { store }
    }
}

#[async_trait]
impl CommandHandler for ExpireAtCommand {
    async fn execute(&self, args: Vec<RespValue>) -> Result<RespValue> {
        Ok(expire_generic(&self.store, &args, "expireat", 1000, true).await)
    }
}

// --- PEXPIREAT ---

#[derive(Clone)]
pub struct PExpireAtCommand {
    store: DataStore,
}

impl PExpireAtCommand {
    pub fn new(store: DataStore) -> Self {
        PExpireAtCommand { store }
    }
}

#[async_trait]
impl CommandHandler for PExpireAtCommand {
    async fn execute(&self, args: Vec<RespValue>) -> Result<RespValue> {
        Ok(expire_generic(&self.store, &args, "pexpireat", 1, true).await)
    }
}

// --- RENAME ---

#[derive(Clone)]
pub struct RenameCommand {
    store: DataStore,
}

impl RenameCommand {
    pub fn new(store: DataStore) -> Self {
        RenameCommand { store }
    }
}

#[async_trait]
impl CommandHandler for RenameCommand {
    async fn execute(&self, args: Vec<RespValue>) -> Result<RespValue> {
        if args.len() != 2 {
            return Ok(RespValue::Error(
                "ERR wrong number of arguments for 'rename' command".to_string(),
            ));
        }
        let key = match arg_bytes(&args[0]) {
            Some(k) => k,
            None => return Ok(RespValue::Error("ERR invalid key".to_string())),
        };
        let newkey = match arg_bytes(&args[1]) {
            Some(k) => k,
            None => return Ok(RespValue::Error("ERR invalid newkey".to_string())),
        };
        let mut ks = KeyspaceWrite::lock(&self.store).await;
        if key == newkey {
            return if ks.contains(&key) {
                Ok(RespValue::SimpleString("OK".to_string()))
            } else {
                Ok(RespValue::Error("ERR no such key".to_string()))
            };
        }
        match ks.take_value(&key) {
            Some(value) => {
                let ttl = ks.expirations.remove(&key);
                ks.overwrite(newkey, value, ttl);
                Ok(RespValue::SimpleString("OK".to_string()))
            }
            None => Ok(RespValue::Error("ERR no such key".to_string())),
        }
    }
}

// --- RENAMENX ---

#[derive(Clone)]
pub struct RenameNxCommand {
    store: DataStore,
}

impl RenameNxCommand {
    pub fn new(store: DataStore) -> Self {
        RenameNxCommand { store }
    }
}

#[async_trait]
impl CommandHandler for RenameNxCommand {
    async fn execute(&self, args: Vec<RespValue>) -> Result<RespValue> {
        if args.len() != 2 {
            return Ok(RespValue::Error(
                "ERR wrong number of arguments for 'renamenx' command".to_string(),
            ));
        }
        let key = match arg_bytes(&args[0]) {
            Some(k) => k,
            None => return Ok(RespValue::Error("ERR invalid key".to_string())),
        };
        let newkey = match arg_bytes(&args[1]) {
            Some(k) => k,
            None => return Ok(RespValue::Error("ERR invalid newkey".to_string())),
        };
        let mut ks = KeyspaceWrite::lock(&self.store).await;
        if !ks.contains(&key) {
            return Ok(RespValue::Error("ERR no such key".to_string()));
        }
        if ks.contains(&newkey) {
            return Ok(RespValue::Integer(0));
        }
        if let Some(value) = ks.take_value(&key) {
            let ttl = ks.expirations.remove(&key);
            ks.overwrite(newkey, value, ttl);
        }
        Ok(RespValue::Integer(1))
    }
}

// --- TYPE (cross-type) ---

#[derive(Clone)]
pub struct TypeCommand {
    store: DataStore,
}

impl TypeCommand {
    pub fn new(store: DataStore) -> Self {
        TypeCommand { store }
    }
}

#[async_trait]
impl CommandHandler for TypeCommand {
    async fn execute(&self, args: Vec<RespValue>) -> Result<RespValue> {
        if args.len() != 1 {
            return Ok(RespValue::Error(
                "ERR wrong number of arguments for 'type' command".to_string(),
            ));
        }
        let key = match arg_bytes(&args[0]) {
            Some(k) => k,
            None => return Ok(RespValue::Error("ERR invalid key".to_string())),
        };
        let t = KeyspaceRead::lock(&self.store).await.type_name(&key);
        Ok(RespValue::SimpleString(t.to_string()))
    }
}

// --- PERSIST ---

#[derive(Clone)]
pub struct PersistCommand {
    store: DataStore,
}

impl PersistCommand {
    pub fn new(store: DataStore) -> Self {
        PersistCommand { store }
    }
}

#[async_trait]
impl CommandHandler for PersistCommand {
    async fn execute(&self, args: Vec<RespValue>) -> Result<RespValue> {
        if args.len() != 1 {
            return Ok(RespValue::Error(
                "ERR wrong number of arguments for 'persist' command".to_string(),
            ));
        }
        let key = match arg_bytes(&args[0]) {
            Some(k) => k,
            None => return Ok(RespValue::Error("ERR invalid key".to_string())),
        };
        let mut exps = self.store.expirations.write().await;
        if exps.remove(&key).is_some() {
            Ok(RespValue::Integer(1))
        } else {
            Ok(RespValue::Integer(0))
        }
    }
}

// --- UNLINK (alias for DEL) ---

#[derive(Clone)]
pub struct UnlinkCommand {
    store: DataStore,
}

impl UnlinkCommand {
    pub fn new(store: DataStore) -> Self {
        UnlinkCommand { store }
    }
}

#[async_trait]
impl CommandHandler for UnlinkCommand {
    async fn execute(&self, args: Vec<RespValue>) -> Result<RespValue> {
        if args.is_empty() {
            return Ok(RespValue::Error(
                "ERR wrong number of arguments for 'unlink' command".to_string(),
            ));
        }
        let mut deleted = 0i64;
        let mut ks = KeyspaceWrite::lock(&self.store).await;
        for arg in &args {
            let key = match arg_bytes(arg) {
                Some(k) => k,
                None => continue,
            };
            if ks.remove(&key) {
                deleted += 1;
            }
        }
        Ok(RespValue::Integer(deleted))
    }
}

// --- RANDOMKEY ---

#[derive(Clone)]
pub struct RandomKeyCommand {
    store: DataStore,
}

impl RandomKeyCommand {
    pub fn new(store: DataStore) -> Self {
        RandomKeyCommand { store }
    }
}

#[async_trait]
impl CommandHandler for RandomKeyCommand {
    async fn execute(&self, _args: Vec<RespValue>) -> Result<RespValue> {
        use rand::seq::IteratorRandom;
        let ks = KeyspaceRead::lock(&self.store).await;
        let mut rng = rand::thread_rng();
        match ks.all_keys().into_iter().choose(&mut rng) {
            Some(key) => Ok(bulk(key.clone())),
            None => Ok(RespValue::BulkString(None)),
        }
    }
}

// --- SCAN ---

#[derive(Clone)]
pub struct ScanCommand {
    store: DataStore,
}

impl ScanCommand {
    pub fn new(store: DataStore) -> Self {
        ScanCommand { store }
    }
}

#[async_trait]
impl CommandHandler for ScanCommand {
    async fn execute(&self, args: Vec<RespValue>) -> Result<RespValue> {
        if args.is_empty() {
            return Ok(RespValue::Error(
                "ERR wrong number of arguments for 'scan' command".to_string(),
            ));
        }
        let cursor: usize = match arg_str(&args[0]).and_then(|s| s.parse().ok()) {
            Some(v) => v,
            None => return Ok(RespValue::Error("ERR invalid cursor".to_string())),
        };
        let mut pattern: Option<Vec<u8>> = None;
        let mut count: usize = 10;
        let mut i = 1;
        while i < args.len() {
            let flag = match arg_str(&args[i]) {
                Some(f) => f.to_uppercase(),
                None => {
                    i += 1;
                    continue;
                }
            };
            match flag.as_str() {
                "MATCH" | "COUNT" if i + 1 >= args.len() => {
                    return Ok(RespValue::Error("ERR syntax error".to_string()));
                }
                "MATCH" => {
                    i += 1;
                    pattern = arg_bytes(&args[i]);
                }
                "COUNT" => {
                    i += 1;
                    count = arg_str(&args[i]).and_then(|s| s.parse().ok()).unwrap_or(10);
                }
                _ => {}
            }
            i += 1;
        }

        let ks = KeyspaceRead::lock(&self.store).await;
        let filtered: Vec<&Vec<u8>> = ks
            .all_keys()
            .into_iter()
            .filter(|k| pattern.as_deref().is_none_or(|pat| glob_match(pat, k)))
            .collect();

        let start = cursor;
        let end = start.saturating_add(count).min(filtered.len());
        let next_cursor = if end >= filtered.len() { 0 } else { end };

        let keys: Vec<RespValue> = if start < filtered.len() {
            filtered[start..end]
                .iter()
                .map(|k| bulk((*k).clone()))
                .collect()
        } else {
            vec![]
        };

        Ok(RespValue::Array(Some(vec![
            bulk(next_cursor.to_string().into_bytes()),
            RespValue::Array(Some(keys)),
        ])))
    }
}

// --- COPY ---

#[derive(Clone)]
pub struct CopyCommand {
    store: DataStore,
}

impl CopyCommand {
    pub fn new(store: DataStore) -> Self {
        CopyCommand { store }
    }
}

#[async_trait]
impl CommandHandler for CopyCommand {
    async fn execute(&self, args: Vec<RespValue>) -> Result<RespValue> {
        if args.len() < 2 {
            return Ok(RespValue::Error(
                "ERR wrong number of arguments for 'copy' command".to_string(),
            ));
        }
        let source = match arg_bytes(&args[0]) {
            Some(k) => k,
            None => return Ok(RespValue::Error("ERR invalid key".to_string())),
        };
        let dest = match arg_bytes(&args[1]) {
            Some(k) => k,
            None => return Ok(RespValue::Error("ERR invalid key".to_string())),
        };
        let replace = args[2..]
            .iter()
            .filter_map(arg_str)
            .any(|f| f.eq_ignore_ascii_case("REPLACE"));

        let mut ks = KeyspaceWrite::lock(&self.store).await;

        // Check dest exists
        if ks.contains(&dest) && !replace {
            return Ok(RespValue::Integer(0));
        }

        // Copy from source, along with its TTL
        match ks.get_cloned(&source) {
            Some(value) => {
                let ttl = ks.expirations.get(&source).copied();
                ks.overwrite(dest, value, ttl);
                Ok(RespValue::Integer(1))
            }
            None => Ok(RespValue::Integer(0)),
        }
    }
}

// --- TOUCH ---

#[derive(Clone)]
pub struct TouchCommand {
    store: DataStore,
}

impl TouchCommand {
    pub fn new(store: DataStore) -> Self {
        TouchCommand { store }
    }
}

#[async_trait]
impl CommandHandler for TouchCommand {
    async fn execute(&self, args: Vec<RespValue>) -> Result<RespValue> {
        if args.is_empty() {
            return Ok(RespValue::Error(
                "ERR wrong number of arguments for 'touch' command".to_string(),
            ));
        }
        let ks = KeyspaceRead::lock(&self.store).await;
        let count = args
            .iter()
            .filter_map(arg_bytes)
            .filter(|key| ks.contains(key))
            .count() as i64;
        Ok(RespValue::Integer(count))
    }
}

// --- OBJECT (stub) ---

#[derive(Clone)]
pub struct ObjectCommand;

impl ObjectCommand {
    pub fn new() -> Self {
        ObjectCommand
    }
}

impl Default for ObjectCommand {
    fn default() -> Self {
        Self::new()
    }
}

#[async_trait]
impl CommandHandler for ObjectCommand {
    async fn execute(&self, args: Vec<RespValue>) -> Result<RespValue> {
        if args.is_empty() {
            return Ok(RespValue::Error(
                "ERR wrong number of arguments for 'object' command".to_string(),
            ));
        }
        let subcmd = match arg_str(&args[0]) {
            Some(s) => s.to_uppercase(),
            None => return Ok(RespValue::Error("ERR invalid subcommand".to_string())),
        };
        match subcmd.as_str() {
            "ENCODING" => Ok(RespValue::BulkString(Some(b"raw".to_vec()))),
            "REFCOUNT" => Ok(RespValue::Integer(1)),
            "IDLETIME" => Ok(RespValue::Integer(0)),
            "HELP" => Ok(RespValue::Array(Some(vec![RespValue::BulkString(Some(
                b"OBJECT ENCODING|REFCOUNT|IDLETIME <key>".to_vec(),
            ))]))),
            _ => Ok(RespValue::Error(
                "ERR unknown OBJECT subcommand".to_string(),
            )),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::commands::CommandHandler;
    use crate::storage::DataStore;

    fn bulk(s: &str) -> RespValue {
        RespValue::BulkString(Some(s.as_bytes().to_vec()))
    }

    fn bulk_bytes(b: &[u8]) -> RespValue {
        RespValue::BulkString(Some(b.to_vec()))
    }

    fn k(s: &str) -> Vec<u8> {
        s.as_bytes().to_vec()
    }

    /// Extract the Vec<RespValue> from an Array response.
    fn unwrap_array(resp: RespValue) -> Vec<RespValue> {
        match resp {
            RespValue::Array(Some(v)) => v,
            other => panic!("expected Array, got {:?}", other),
        }
    }

    /// Extract an integer from a RespValue::Integer.
    fn unwrap_int(resp: RespValue) -> i64 {
        match resp {
            RespValue::Integer(i) => i,
            other => panic!("expected Integer, got {:?}", other),
        }
    }

    /// Extract the inner string from a BulkString.
    fn unwrap_bulk(resp: RespValue) -> String {
        match resp {
            RespValue::BulkString(Some(bytes)) => String::from_utf8(bytes).unwrap(),
            other => panic!("expected BulkString(Some), got {:?}", other),
        }
    }

    /// Extract the raw bytes from a BulkString.
    fn unwrap_bulk_bytes(resp: RespValue) -> Vec<u8> {
        match resp {
            RespValue::BulkString(Some(bytes)) => bytes,
            other => panic!("expected BulkString(Some), got {:?}", other),
        }
    }

    /// Extract SimpleString value.
    fn unwrap_simple(resp: RespValue) -> String {
        match resp {
            RespValue::SimpleString(s) => s,
            other => panic!("expected SimpleString, got {:?}", other),
        }
    }

    /// Check if resp is an Error variant containing a substring.
    fn is_error_containing(resp: &RespValue, substr: &str) -> bool {
        match resp {
            RespValue::Error(msg) => msg.contains(substr),
            _ => false,
        }
    }

    // ---------------------------------------------------------------
    // 1. KEYS * returns all keys across stores
    // ---------------------------------------------------------------
    #[tokio::test]
    async fn test_keys_pattern() {
        let store = DataStore::new();
        store.strings.write().await.insert(k("foo"), k("v1"));
        store
            .lists
            .write()
            .await
            .insert(k("bar"), vec![k("a")].into());
        store
            .sets
            .write()
            .await
            .insert(k("baz"), HashSet::from([k("x")]));
        store
            .sorted_sets
            .write()
            .await
            .insert(k("zs"), SortedSet::default());
        store.hll.write().await.insert(k("hl"), vec![0u8; 4]);

        let cmd = KeysCommand::new(store);
        let resp = cmd.execute(vec![bulk("*")]).await.unwrap();
        let arr = unwrap_array(resp);
        let mut keys: Vec<String> = arr.into_iter().map(unwrap_bulk).collect();
        keys.sort();
        assert_eq!(keys, vec!["bar", "baz", "foo", "hl", "zs"]);
    }

    // ---------------------------------------------------------------
    // 2. KEYS with h?llo glob pattern
    // ---------------------------------------------------------------
    #[tokio::test]
    async fn test_keys_glob() {
        let store = DataStore::new();
        {
            let mut s = store.strings.write().await;
            s.insert(k("hello"), k("v"));
            s.insert(k("hallo"), k("v"));
            s.insert(k("hxllo"), k("v"));
            s.insert(k("world"), k("v"));
        }

        let cmd = KeysCommand::new(store);
        let resp = cmd.execute(vec![bulk("h?llo")]).await.unwrap();
        let arr = unwrap_array(resp);
        let mut keys: Vec<String> = arr.into_iter().map(unwrap_bulk).collect();
        keys.sort();
        assert_eq!(keys, vec!["hallo", "hello", "hxllo"]);
    }

    #[tokio::test]
    async fn test_keys_binary() {
        let store = DataStore::new();
        {
            let mut s = store.strings.write().await;
            s.insert(b"a\xff\xfe".to_vec(), k("v"));
            s.insert(b"b\xff".to_vec(), k("v"));
        }
        let cmd = KeysCommand::new(store);
        let arr = unwrap_array(cmd.execute(vec![bulk_bytes(b"a*")]).await.unwrap());
        assert_eq!(arr.len(), 1);
        assert_eq!(unwrap_bulk_bytes(arr[0].clone()), b"a\xff\xfe".to_vec());

        let arr = unwrap_array(cmd.execute(vec![bulk_bytes(b"?\xff")]).await.unwrap());
        assert_eq!(arr.len(), 1);
        assert_eq!(unwrap_bulk_bytes(arr[0].clone()), b"b\xff".to_vec());
    }

    // ---------------------------------------------------------------
    // 3. TTL returns -1 for key without expiry
    // ---------------------------------------------------------------
    #[tokio::test]
    async fn test_ttl_no_expiry() {
        let store = DataStore::new();
        store.strings.write().await.insert(k("mykey"), k("val"));

        let cmd = TTLCommand::new(store);
        let resp = cmd.execute(vec![bulk("mykey")]).await.unwrap();
        assert_eq!(unwrap_int(resp), -1);
    }

    // ---------------------------------------------------------------
    // 4. TTL returns -2 for non-existent key
    // ---------------------------------------------------------------
    #[tokio::test]
    async fn test_ttl_no_key() {
        let store = DataStore::new();
        let cmd = TTLCommand::new(store);
        let resp = cmd.execute(vec![bulk("nokey")]).await.unwrap();
        assert_eq!(unwrap_int(resp), -2);
    }

    #[tokio::test]
    async fn test_ttl_expired_removes_any_type() {
        let store = DataStore::new();
        store
            .sorted_sets
            .write()
            .await
            .insert(k("z"), SortedSet::default());
        store.hll.write().await.insert(k("h"), vec![1]);
        {
            let mut exps = store.expirations.write().await;
            exps.insert(k("z"), Instant::now());
            exps.insert(k("h"), Instant::now());
        }
        let cmd = TTLCommand::new(store.clone());
        assert_eq!(unwrap_int(cmd.execute(vec![bulk("z")]).await.unwrap()), -2);
        assert_eq!(unwrap_int(cmd.execute(vec![bulk("h")]).await.unwrap()), -2);
        assert!(store.sorted_sets.read().await.is_empty());
        assert!(store.hll.read().await.is_empty());
        assert!(store.expirations.read().await.is_empty());
    }

    // ---------------------------------------------------------------
    // 5. EXPIRE sets TTL, TTL returns positive value
    // ---------------------------------------------------------------
    #[tokio::test]
    async fn test_expire() {
        let store = DataStore::new();
        store.strings.write().await.insert(k("mykey"), k("val"));

        let expire_cmd = ExpireCommand::new(store.clone());
        let resp = expire_cmd
            .execute(vec![bulk("mykey"), bulk("100")])
            .await
            .unwrap();
        assert_eq!(unwrap_int(resp), 1);

        let ttl_cmd = TTLCommand::new(store);
        let resp = ttl_cmd.execute(vec![bulk("mykey")]).await.unwrap();
        let ttl = unwrap_int(resp);
        // Should be roughly 100 seconds (allowing some tolerance)
        assert!(ttl > 0 && ttl <= 100, "TTL was {}", ttl);
    }

    #[tokio::test]
    async fn test_expire_overflow_is_error() {
        let store = DataStore::new();
        store.strings.write().await.insert(k("mykey"), k("val"));
        let max = i64::MAX.to_string();
        let min = i64::MIN.to_string();

        let cases: Vec<(Box<dyn CommandHandler>, &str, &str)> = vec![
            (Box::new(ExpireCommand::new(store.clone())), "expire", &max),
            (Box::new(ExpireCommand::new(store.clone())), "expire", &min),
            (
                Box::new(PExpireCommand::new(store.clone())),
                "pexpire",
                &max,
            ),
            (
                Box::new(ExpireAtCommand::new(store.clone())),
                "expireat",
                &max,
            ),
        ];
        for (cmd, name, arg) in cases {
            let resp = cmd.execute(vec![bulk("mykey"), bulk(arg)]).await.unwrap();
            let expected = format!("ERR invalid expire time in '{}' command", name);
            assert!(is_error_containing(&resp, &expected), "{:?}", resp);
        }
        assert!(store.strings.read().await.contains_key(b"mykey".as_slice()));
        assert!(store.expirations.read().await.is_empty());
    }

    #[tokio::test]
    async fn test_expire_non_positive_deletes_any_type() {
        let store = DataStore::new();
        store.hll.write().await.insert(k("h"), vec![1]);
        store
            .sorted_sets
            .write()
            .await
            .insert(k("z"), SortedSet::default());
        let cmd = ExpireCommand::new(store.clone());
        assert_eq!(
            unwrap_int(cmd.execute(vec![bulk("h"), bulk("0")]).await.unwrap()),
            1
        );
        let cmd = PExpireAtCommand::new(store.clone());
        assert_eq!(
            unwrap_int(cmd.execute(vec![bulk("z"), bulk("1")]).await.unwrap()),
            1
        );
        assert!(store.hll.read().await.is_empty());
        assert!(store.sorted_sets.read().await.is_empty());
    }

    // ---------------------------------------------------------------
    // 6. PEXPIRE sets TTL in ms, PTTL returns positive value
    // ---------------------------------------------------------------
    #[tokio::test]
    async fn test_pexpire() {
        let store = DataStore::new();
        store.strings.write().await.insert(k("mykey"), k("val"));

        let pexpire_cmd = PExpireCommand::new(store.clone());
        let resp = pexpire_cmd
            .execute(vec![bulk("mykey"), bulk("50000")])
            .await
            .unwrap();
        assert_eq!(unwrap_int(resp), 1);

        let pttl_cmd = PTTLCommand::new(store);
        let resp = pttl_cmd.execute(vec![bulk("mykey")]).await.unwrap();
        let pttl = unwrap_int(resp);
        // Should be roughly 50000 ms (allowing some tolerance)
        assert!(pttl > 0 && pttl <= 50000, "PTTL was {}", pttl);
    }

    #[tokio::test]
    async fn test_expireat_future() {
        let store = DataStore::new();
        store.strings.write().await.insert(k("mykey"), k("val"));
        let at = now_epoch_ms() / 1000 + 100;
        let cmd = ExpireAtCommand::new(store.clone());
        let resp = cmd
            .execute(vec![bulk("mykey"), bulk(&at.to_string())])
            .await
            .unwrap();
        assert_eq!(unwrap_int(resp), 1);
        let ttl = unwrap_int(
            TTLCommand::new(store)
                .execute(vec![bulk("mykey")])
                .await
                .unwrap(),
        );
        assert!(ttl > 90 && ttl <= 100, "TTL was {}", ttl);
    }

    // ---------------------------------------------------------------
    // 7. RENAME existing key
    // ---------------------------------------------------------------
    #[tokio::test]
    async fn test_rename() {
        let store = DataStore::new();
        store.strings.write().await.insert(k("oldkey"), k("val"));

        let cmd = RenameCommand::new(store.clone());
        let resp = cmd
            .execute(vec![bulk("oldkey"), bulk("newkey")])
            .await
            .unwrap();
        assert_eq!(unwrap_simple(resp), "OK");

        let strings = store.strings.read().await;
        assert!(!strings.contains_key(b"oldkey".as_slice()));
        assert_eq!(strings.get(b"newkey".as_slice()).unwrap(), b"val");
    }

    #[tokio::test]
    async fn test_rename_moves_ttl_and_any_type() {
        let store = DataStore::new();
        store
            .lists
            .write()
            .await
            .insert(k("src"), vec![k("a")].into());
        store.strings.write().await.insert(k("dst"), k("old"));
        let deadline = Instant::now() + Duration::from_secs(100);
        let dst_deadline = Instant::now() + Duration::from_secs(5);
        {
            let mut exps = store.expirations.write().await;
            exps.insert(k("src"), deadline);
            exps.insert(k("dst"), dst_deadline);
        }

        let cmd = RenameCommand::new(store.clone());
        let resp = cmd.execute(vec![bulk("src"), bulk("dst")]).await.unwrap();
        assert_eq!(unwrap_simple(resp), "OK");
        assert!(store.strings.read().await.is_empty());
        assert_eq!(
            store.lists.read().await.get(b"dst".as_slice()),
            Some(&VecDeque::from(vec![k("a")]))
        );
        {
            let exps = store.expirations.read().await;
            assert_eq!(exps.get(b"dst".as_slice()), Some(&deadline));
            assert!(!exps.contains_key(b"src".as_slice()));
        }

        // Renaming a key without TTL clears the destination's TTL
        store.hll.write().await.insert(k("h"), vec![1]);
        cmd.execute(vec![bulk("h"), bulk("dst")]).await.unwrap();
        assert!(store.expirations.read().await.is_empty());
        assert!(store.lists.read().await.is_empty());
        assert_eq!(
            store.hll.read().await.get(b"dst".as_slice()),
            Some(&vec![1])
        );

        // Renaming a key onto itself keeps it
        let resp = cmd.execute(vec![bulk("dst"), bulk("dst")]).await.unwrap();
        assert_eq!(unwrap_simple(resp), "OK");
        assert!(store.hll.read().await.contains_key(b"dst".as_slice()));
    }

    #[tokio::test]
    async fn test_rename_binary() {
        let store = DataStore::new();
        store
            .strings
            .write()
            .await
            .insert(b"\xff\xfe".to_vec(), b"\x00\x01".to_vec());
        let cmd = RenameCommand::new(store.clone());
        cmd.execute(vec![bulk_bytes(b"\xff\xfe"), bulk_bytes(b"\xfe\xff")])
            .await
            .unwrap();
        let strings = store.strings.read().await;
        assert_eq!(strings.len(), 1);
        assert_eq!(
            strings.get(b"\xfe\xff".as_slice()).unwrap(),
            &b"\x00\x01".to_vec()
        );
    }

    // ---------------------------------------------------------------
    // 8. RENAME non-existent key returns error
    // ---------------------------------------------------------------
    #[tokio::test]
    async fn test_rename_no_key() {
        let store = DataStore::new();
        let cmd = RenameCommand::new(store);
        let resp = cmd
            .execute(vec![bulk("nokey"), bulk("newkey")])
            .await
            .unwrap();
        assert!(is_error_containing(&resp, "no such key"));
    }

    // ---------------------------------------------------------------
    // 9. RENAMENX: succeeds if dest doesn't exist, fails if it does
    // ---------------------------------------------------------------
    #[tokio::test]
    async fn test_renamenx() {
        let store = DataStore::new();
        {
            let mut s = store.strings.write().await;
            s.insert(k("src"), k("val"));
            s.insert(k("existing"), k("other"));
        }

        // Rename to a key that doesn't exist => 1
        let cmd = RenameNxCommand::new(store.clone());
        let resp = cmd.execute(vec![bulk("src"), bulk("dest")]).await.unwrap();
        assert_eq!(unwrap_int(resp), 1);

        // Now "dest" exists; try renaming "existing" to "dest" => 0
        let resp = cmd
            .execute(vec![bulk("existing"), bulk("dest")])
            .await
            .unwrap();
        assert_eq!(unwrap_int(resp), 0);

        // A destination of another type also blocks the rename
        store
            .sets
            .write()
            .await
            .insert(k("s"), HashSet::from([k("x")]));
        let resp = cmd
            .execute(vec![bulk("existing"), bulk("s")])
            .await
            .unwrap();
        assert_eq!(unwrap_int(resp), 0);
    }

    // ---------------------------------------------------------------
    // 10. TYPE command for each type
    // ---------------------------------------------------------------
    #[tokio::test]
    async fn test_type_command() {
        let store = DataStore::new();
        store.strings.write().await.insert(k("skey"), k("v"));
        store
            .lists
            .write()
            .await
            .insert(k("lkey"), vec![k("a")].into());
        store
            .sets
            .write()
            .await
            .insert(k("setkey"), HashSet::from([k("x")]));
        store
            .hashes
            .write()
            .await
            .insert(k("hkey"), HashMap::from([(k("f"), k("v"))]));
        store
            .sorted_sets
            .write()
            .await
            .insert(k("zkey"), SortedSet::default());
        store.hll.write().await.insert(k("hllkey"), vec![0u8; 4]);

        let cmd = TypeCommand::new(store);
        assert_eq!(
            unwrap_simple(cmd.execute(vec![bulk("skey")]).await.unwrap()),
            "string"
        );
        assert_eq!(
            unwrap_simple(cmd.execute(vec![bulk("lkey")]).await.unwrap()),
            "list"
        );
        assert_eq!(
            unwrap_simple(cmd.execute(vec![bulk("setkey")]).await.unwrap()),
            "set"
        );
        assert_eq!(
            unwrap_simple(cmd.execute(vec![bulk("hkey")]).await.unwrap()),
            "hash"
        );
        assert_eq!(
            unwrap_simple(cmd.execute(vec![bulk("zkey")]).await.unwrap()),
            "zset"
        );
        assert_eq!(
            unwrap_simple(cmd.execute(vec![bulk("hllkey")]).await.unwrap()),
            "string"
        );
        assert_eq!(
            unwrap_simple(cmd.execute(vec![bulk("nokey")]).await.unwrap()),
            "none"
        );
    }

    // ---------------------------------------------------------------
    // 11. PERSIST removes TTL
    // ---------------------------------------------------------------
    #[tokio::test]
    async fn test_persist() {
        let store = DataStore::new();
        store.strings.write().await.insert(k("mykey"), k("val"));

        // Set an expiration first
        let expire_cmd = ExpireCommand::new(store.clone());
        expire_cmd
            .execute(vec![bulk("mykey"), bulk("100")])
            .await
            .unwrap();

        // Verify TTL is set
        let ttl_cmd = TTLCommand::new(store.clone());
        let ttl = unwrap_int(ttl_cmd.execute(vec![bulk("mykey")]).await.unwrap());
        assert!(ttl > 0);

        // PERSIST removes the TTL
        let persist_cmd = PersistCommand::new(store.clone());
        let resp = persist_cmd.execute(vec![bulk("mykey")]).await.unwrap();
        assert_eq!(unwrap_int(resp), 1);

        // Now TTL should be -1 (no expiry)
        let ttl = unwrap_int(ttl_cmd.execute(vec![bulk("mykey")]).await.unwrap());
        assert_eq!(ttl, -1);
    }

    // ---------------------------------------------------------------
    // 12. UNLINK deletes keys across types
    // ---------------------------------------------------------------
    #[tokio::test]
    async fn test_unlink() {
        let store = DataStore::new();
        store.strings.write().await.insert(k("s1"), k("v"));
        store
            .lists
            .write()
            .await
            .insert(k("l1"), vec![k("a")].into());
        store
            .sets
            .write()
            .await
            .insert(k("set1"), HashSet::from([k("x")]));
        store
            .sorted_sets
            .write()
            .await
            .insert(k("z1"), SortedSet::default());
        store.hll.write().await.insert(k("h1"), vec![1]);
        store
            .expirations
            .write()
            .await
            .insert(k("h1"), Instant::now() + Duration::from_secs(100));

        let cmd = UnlinkCommand::new(store.clone());
        let resp = cmd
            .execute(vec![
                bulk("s1"),
                bulk("l1"),
                bulk("set1"),
                bulk("z1"),
                bulk("h1"),
                bulk("nokey"),
            ])
            .await
            .unwrap();
        // 5 keys deleted (nokey doesn't exist so not counted)
        assert_eq!(unwrap_int(resp), 5);

        assert!(store.strings.read().await.is_empty());
        assert!(store.lists.read().await.is_empty());
        assert!(store.sets.read().await.is_empty());
        assert!(store.sorted_sets.read().await.is_empty());
        assert!(store.hll.read().await.is_empty());
        assert!(store.expirations.read().await.is_empty());
    }

    // ---------------------------------------------------------------
    // 13. RANDOMKEY returns a key or nil
    // ---------------------------------------------------------------
    #[tokio::test]
    async fn test_randomkey() {
        let store = DataStore::new();

        // Empty store => nil
        let cmd = RandomKeyCommand::new(store.clone());
        let resp = cmd.execute(vec![]).await.unwrap();
        assert!(matches!(resp, RespValue::BulkString(None)));

        // Insert a key, should return something
        store.strings.write().await.insert(k("onlykey"), k("v"));
        let resp = cmd.execute(vec![]).await.unwrap();
        assert_eq!(unwrap_bulk(resp), "onlykey");

        // Keys of other types are candidates too
        store.strings.write().await.clear();
        store.hll.write().await.insert(b"\xffh".to_vec(), vec![1]);
        let resp = cmd.execute(vec![]).await.unwrap();
        assert_eq!(unwrap_bulk_bytes(resp), b"\xffh".to_vec());
    }

    // ---------------------------------------------------------------
    // 14. SCAN with cursor 0
    // ---------------------------------------------------------------
    #[tokio::test]
    async fn test_scan_basic() {
        let store = DataStore::new();
        {
            let mut s = store.strings.write().await;
            s.insert(k("a"), k("1"));
            s.insert(k("b"), k("2"));
            s.insert(k("c"), k("3"));
        }

        let cmd = ScanCommand::new(store);
        let resp = cmd.execute(vec![bulk("0")]).await.unwrap();
        let outer = unwrap_array(resp);
        assert_eq!(outer.len(), 2);

        // Next cursor
        let next_cursor = unwrap_bulk(outer[0].clone());
        // With default count=10 and only 3 keys, cursor should be "0" (complete)
        assert_eq!(next_cursor, "0");

        // Keys returned
        let keys_arr = unwrap_array(outer[1].clone());
        let mut keys: Vec<String> = keys_arr.into_iter().map(unwrap_bulk).collect();
        keys.sort();
        assert_eq!(keys, vec!["a", "b", "c"]);
    }

    #[tokio::test]
    async fn test_scan_match_binary_all_types() {
        let store = DataStore::new();
        store
            .strings
            .write()
            .await
            .insert(b"k\xff1".to_vec(), k("v"));
        store
            .sorted_sets
            .write()
            .await
            .insert(b"k\xff2".to_vec(), SortedSet::default());
        store.hll.write().await.insert(b"k\xff3".to_vec(), vec![1]);
        store
            .lists
            .write()
            .await
            .insert(k("other"), vec![k("a")].into());

        let cmd = ScanCommand::new(store);
        let resp = cmd
            .execute(vec![bulk("0"), bulk("MATCH"), bulk_bytes(b"k\xff*")])
            .await
            .unwrap();
        let outer = unwrap_array(resp);
        let keys: Vec<Vec<u8>> = unwrap_array(outer[1].clone())
            .into_iter()
            .map(unwrap_bulk_bytes)
            .collect();
        assert_eq!(
            keys,
            vec![b"k\xff1".to_vec(), b"k\xff2".to_vec(), b"k\xff3".to_vec()]
        );

        let resp = cmd.execute(vec![bulk("0"), bulk("MATCH")]).await.unwrap();
        assert!(is_error_containing(&resp, "syntax error"));
    }

    // ---------------------------------------------------------------
    // 15. COPY source to dest (basic)
    // ---------------------------------------------------------------
    #[tokio::test]
    async fn test_copy_basic() {
        let store = DataStore::new();
        store.strings.write().await.insert(k("src"), k("hello"));

        let cmd = CopyCommand::new(store.clone());
        let resp = cmd.execute(vec![bulk("src"), bulk("dst")]).await.unwrap();
        assert_eq!(unwrap_int(resp), 1);

        let strings = store.strings.read().await;
        assert_eq!(strings.get(b"src".as_slice()).unwrap(), b"hello");
        assert_eq!(strings.get(b"dst".as_slice()).unwrap(), b"hello");
    }

    // ---------------------------------------------------------------
    // 16. COPY with REPLACE flag
    // ---------------------------------------------------------------
    #[tokio::test]
    async fn test_copy_replace() {
        let store = DataStore::new();
        {
            let mut s = store.strings.write().await;
            s.insert(k("src"), k("new_val"));
            s.insert(k("dst"), k("old_val"));
        }

        // Without REPLACE => 0 (dest exists)
        let cmd = CopyCommand::new(store.clone());
        let resp = cmd.execute(vec![bulk("src"), bulk("dst")]).await.unwrap();
        assert_eq!(unwrap_int(resp), 0);

        // With REPLACE => 1
        let resp = cmd
            .execute(vec![bulk("src"), bulk("dst"), bulk("REPLACE")])
            .await
            .unwrap();
        assert_eq!(unwrap_int(resp), 1);

        let strings = store.strings.read().await;
        assert_eq!(strings.get(b"dst".as_slice()).unwrap(), b"new_val");
    }

    #[tokio::test]
    async fn test_copy_ttl_and_types() {
        let store = DataStore::new();
        store.hll.write().await.insert(k("h"), b"\xff\x00".to_vec());
        store
            .sorted_sets
            .write()
            .await
            .insert(k("z"), SortedSet::default());
        store.strings.write().await.insert(k("dst"), k("old"));
        let deadline = Instant::now() + Duration::from_secs(100);
        {
            let mut exps = store.expirations.write().await;
            exps.insert(k("h"), deadline);
            exps.insert(k("dst"), Instant::now() + Duration::from_secs(5));
        }

        let cmd = CopyCommand::new(store.clone());
        let resp = cmd
            .execute(vec![bulk("h"), bulk("dst"), bulk("replace")])
            .await
            .unwrap();
        assert_eq!(unwrap_int(resp), 1);
        assert!(store.strings.read().await.is_empty());
        assert_eq!(
            store.hll.read().await.get(b"dst".as_slice()),
            Some(&b"\xff\x00".to_vec())
        );
        {
            let exps = store.expirations.read().await;
            assert_eq!(exps.get(b"dst".as_slice()), Some(&deadline));
            assert_eq!(exps.get(b"h".as_slice()), Some(&deadline));
        }

        // Source without TTL: destination ends up without TTL
        let resp = cmd
            .execute(vec![bulk("z"), bulk("dst"), bulk("REPLACE")])
            .await
            .unwrap();
        assert_eq!(unwrap_int(resp), 1);
        assert!(!store.hll.read().await.contains_key(b"dst".as_slice()));
        assert!(store
            .sorted_sets
            .read()
            .await
            .contains_key(b"dst".as_slice()));
        assert!(!store
            .expirations
            .read()
            .await
            .contains_key(b"dst".as_slice()));

        // Missing source leaves destination alone
        let resp = cmd
            .execute(vec![bulk("missing"), bulk("dst"), bulk("REPLACE")])
            .await
            .unwrap();
        assert_eq!(unwrap_int(resp), 0);
        assert!(store
            .sorted_sets
            .read()
            .await
            .contains_key(b"dst".as_slice()));
    }

    // ---------------------------------------------------------------
    // 17. TOUCH returns count of existing keys
    // ---------------------------------------------------------------
    #[tokio::test]
    async fn test_touch() {
        let store = DataStore::new();
        store.strings.write().await.insert(k("a"), k("v"));
        store
            .lists
            .write()
            .await
            .insert(k("b"), vec![k("x")].into());
        store.hll.write().await.insert(k("c"), vec![1]);

        let cmd = TouchCommand::new(store);
        let resp = cmd
            .execute(vec![bulk("a"), bulk("b"), bulk("c"), bulk("missing")])
            .await
            .unwrap();
        assert_eq!(unwrap_int(resp), 3);
    }

    // ---------------------------------------------------------------
    // 18. OBJECT ENCODING returns "raw"
    // ---------------------------------------------------------------
    #[tokio::test]
    async fn test_object_encoding() {
        let cmd = ObjectCommand::new();
        let resp = cmd
            .execute(vec![bulk("ENCODING"), bulk("somekey")])
            .await
            .unwrap();
        assert_eq!(unwrap_bulk(resp), "raw");
    }

    // ---------------------------------------------------------------
    // 19. glob_match helper function
    // ---------------------------------------------------------------
    #[test]
    fn test_glob_match_fn() {
        // Star matches everything
        assert!(glob_match(b"*", b"anything"));
        assert!(glob_match(b"*", b""));

        // Question mark matches single char
        assert!(glob_match(b"h?llo", b"hello"));
        assert!(glob_match(b"h?llo", b"hallo"));
        assert!(!glob_match(b"h?llo", b"hllo")); // ? requires exactly 1 char

        // Character class
        assert!(glob_match(b"h[ae]llo", b"hello"));
        assert!(glob_match(b"h[ae]llo", b"hallo"));
        assert!(!glob_match(b"h[ae]llo", b"hillo"));

        // Negated character class
        assert!(!glob_match(b"h[^ae]llo", b"hello"));
        assert!(glob_match(b"h[^ae]llo", b"hillo"));

        // Exact match
        assert!(glob_match(b"hello", b"hello"));
        assert!(!glob_match(b"hello", b"world"));

        // Star in the middle
        assert!(glob_match(b"he*lo", b"hello"));
        assert!(glob_match(b"he*lo", b"helo"));
        assert!(glob_match(b"he*lo", b"he123lo"));

        // Backslash escape
        assert!(glob_match(b"h\\*llo", b"h*llo"));
        assert!(!glob_match(b"h\\*llo", b"hello"));
    }
}
