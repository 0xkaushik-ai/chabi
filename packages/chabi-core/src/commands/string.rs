use crate::commands::{arg_bytes, arg_str, bulk, parse_f64, parse_i64, CommandHandler, WRONGTYPE};
use crate::resp::RespValue;
use crate::storage::{DataStore, KeyType};
use crate::Result;
use async_trait::async_trait;
use std::time::{Duration, Instant};

const MAX_STRING_LEN: u64 = 512 * 1024 * 1024;

fn deadline_after(duration: Duration) -> Option<Instant> {
    Instant::now().checked_add(duration)
}

fn invalid_expire(cmd: &str) -> RespValue {
    RespValue::Error(format!("ERR invalid expire time in '{}' command", cmd))
}

fn string_too_long() -> RespValue {
    RespValue::Error("ERR string exceeds maximum allowed size (proto-max-bulk-len)".to_string())
}

fn not_integer() -> RespValue {
    RespValue::Error("ERR value is not an integer or out of range".to_string())
}

async fn incr_by(store: &DataStore, key: Vec<u8>, delta: i64) -> RespValue {
    let mut strings = store.strings.write().await;
    let current = match strings.get(&key) {
        Some(v) => match parse_i64(v) {
            Some(n) => n,
            None => return not_integer(),
        },
        None => 0,
    };
    match current.checked_add(delta) {
        Some(n) => {
            strings.insert(key, n.to_string().into_bytes());
            RespValue::Integer(n)
        }
        None => RespValue::Error("ERR increment or decrement would overflow".to_string()),
    }
}

// --- SET with EX/PX/NX/XX/GET/KEEPTTL ---

#[derive(Clone)]
pub struct SetCommand {
    store: DataStore,
}

impl SetCommand {
    pub fn new(store: DataStore) -> Self {
        SetCommand { store }
    }
}

#[async_trait]
impl CommandHandler for SetCommand {
    async fn execute(&self, args: Vec<RespValue>) -> Result<RespValue> {
        if args.len() < 2 {
            return Ok(RespValue::Error(
                "ERR wrong number of arguments for 'set' command".to_string(),
            ));
        }

        let key = match arg_bytes(&args[0]) {
            Some(k) => k,
            None => return Ok(RespValue::Error("ERR invalid key".to_string())),
        };
        let value = match arg_bytes(&args[1]) {
            Some(v) => v,
            None => return Ok(RespValue::Error("ERR invalid value".to_string())),
        };

        let mut expire_at: Option<Instant> = None;
        let mut nx = false;
        let mut xx = false;
        let mut get = false;
        let mut keepttl = false;

        let mut i = 2;
        while i < args.len() {
            let flag = match arg_str(&args[i]) {
                Some(f) => f.to_uppercase(),
                None => return Ok(RespValue::Error("ERR syntax error".to_string())),
            };
            match flag.as_str() {
                "EX" => {
                    i += 1;
                    if i >= args.len() {
                        return Ok(RespValue::Error("ERR syntax error".to_string()));
                    }
                    match arg_str(&args[i])
                        .and_then(|s| s.parse::<u64>().ok())
                        .filter(|&v| v > 0)
                        .and_then(|v| deadline_after(Duration::from_secs(v)))
                    {
                        Some(at) => expire_at = Some(at),
                        None => return Ok(invalid_expire("set")),
                    }
                }
                "PX" => {
                    i += 1;
                    if i >= args.len() {
                        return Ok(RespValue::Error("ERR syntax error".to_string()));
                    }
                    match arg_str(&args[i])
                        .and_then(|s| s.parse::<u64>().ok())
                        .filter(|&v| v > 0)
                        .and_then(|v| deadline_after(Duration::from_millis(v)))
                    {
                        Some(at) => expire_at = Some(at),
                        None => return Ok(invalid_expire("set")),
                    }
                }
                "NX" => nx = true,
                "XX" => xx = true,
                "GET" => get = true,
                "KEEPTTL" => keepttl = true,
                _ => return Ok(RespValue::Error("ERR syntax error".to_string())),
            }
            i += 1;
        }

        if nx && xx {
            return Ok(RespValue::Error(
                "ERR XX and NX options at the same time are not compatible".to_string(),
            ));
        }

        let other_type = self
            .store
            .key_type(&key)
            .await
            .filter(|t| *t != KeyType::String);
        if other_type.is_some() {
            if get {
                return Ok(RespValue::Error(WRONGTYPE.to_string()));
            }
            if nx {
                return Ok(RespValue::BulkString(None));
            }
            self.store.remove_except(&key, KeyType::String).await;
        }

        let mut store = self.store.strings.write().await;
        let old_value = store.get(&key).cloned();

        if nx && old_value.is_some() {
            return Ok(if get {
                match old_value {
                    Some(v) => bulk(v),
                    None => RespValue::BulkString(None),
                }
            } else {
                RespValue::BulkString(None)
            });
        }
        if xx && old_value.is_none() && other_type.is_none() {
            return Ok(RespValue::BulkString(None));
        }

        store.insert(key.clone(), value);
        drop(store);

        let mut expirations = self.store.expirations.write().await;
        if let Some(at) = expire_at {
            expirations.insert(key, at);
        } else if !keepttl {
            expirations.remove(&key);
        }

        if get {
            Ok(match old_value {
                Some(v) => bulk(v),
                None => RespValue::BulkString(None),
            })
        } else {
            Ok(RespValue::SimpleString("OK".to_string()))
        }
    }
}

// --- GET ---

#[derive(Clone)]
pub struct GetCommand {
    store: DataStore,
}

impl GetCommand {
    pub fn new(store: DataStore) -> Self {
        GetCommand { store }
    }
}

#[async_trait]
impl CommandHandler for GetCommand {
    async fn execute(&self, args: Vec<RespValue>) -> Result<RespValue> {
        if args.len() != 1 {
            return Ok(RespValue::Error(
                "ERR wrong number of arguments for 'get' command".to_string(),
            ));
        }
        let key = match arg_bytes(&args[0]) {
            Some(k) => k,
            None => return Ok(RespValue::Error("ERR invalid key".to_string())),
        };
        let store = self.store.strings.read().await;
        match store.get(&key) {
            Some(value) => Ok(bulk(value.clone())),
            None => Ok(RespValue::BulkString(None)),
        }
    }
}

// --- DEL (cross-type) ---

#[derive(Clone)]
pub struct DelCommand {
    store: DataStore,
}

impl DelCommand {
    pub fn new(store: DataStore) -> Self {
        DelCommand { store }
    }
}

#[async_trait]
impl CommandHandler for DelCommand {
    async fn execute(&self, args: Vec<RespValue>) -> Result<RespValue> {
        if args.is_empty() {
            return Ok(RespValue::Error(
                "ERR wrong number of arguments for 'del' command".to_string(),
            ));
        }
        let mut deleted = 0i64;
        let mut strings = self.store.strings.write().await;
        let mut lists = self.store.lists.write().await;
        let mut sets = self.store.sets.write().await;
        let mut hashes = self.store.hashes.write().await;
        let mut sorted_sets = self.store.sorted_sets.write().await;
        let mut hll = self.store.hll.write().await;
        let mut exps = self.store.expirations.write().await;

        for arg in &args {
            let key = match arg_bytes(arg) {
                Some(k) => k,
                None => continue,
            };
            let mut found = false;
            if strings.remove(&key).is_some() {
                found = true;
            }
            if lists.remove(&key).is_some() {
                found = true;
            }
            if sets.remove(&key).is_some() {
                found = true;
            }
            if hashes.remove(&key).is_some() {
                found = true;
            }
            if sorted_sets.remove(&key).is_some() {
                found = true;
            }
            if hll.remove(&key).is_some() {
                found = true;
            }
            if found {
                exps.remove(&key);
                deleted += 1;
            }
        }
        Ok(RespValue::Integer(deleted))
    }
}

// --- EXISTS (cross-type) ---

#[derive(Clone)]
pub struct ExistsCommand {
    store: DataStore,
}

impl ExistsCommand {
    pub fn new(store: DataStore) -> Self {
        ExistsCommand { store }
    }
}

#[async_trait]
impl CommandHandler for ExistsCommand {
    async fn execute(&self, args: Vec<RespValue>) -> Result<RespValue> {
        if args.is_empty() {
            return Ok(RespValue::Error(
                "ERR wrong number of arguments for 'exists' command".to_string(),
            ));
        }
        let strings = self.store.strings.read().await;
        let lists = self.store.lists.read().await;
        let sets = self.store.sets.read().await;
        let hashes = self.store.hashes.read().await;
        let sorted_sets = self.store.sorted_sets.read().await;
        let hll = self.store.hll.read().await;
        let mut count = 0i64;

        for arg in &args {
            let key = match arg_bytes(arg) {
                Some(k) => k,
                None => continue,
            };
            if strings.contains_key(&key)
                || lists.contains_key(&key)
                || sets.contains_key(&key)
                || hashes.contains_key(&key)
                || sorted_sets.contains_key(&key)
                || hll.contains_key(&key)
            {
                count += 1;
            }
        }
        Ok(RespValue::Integer(count))
    }
}

// --- APPEND ---

#[derive(Clone)]
pub struct AppendCommand {
    store: DataStore,
}

impl AppendCommand {
    pub fn new(store: DataStore) -> Self {
        AppendCommand { store }
    }
}

#[async_trait]
impl CommandHandler for AppendCommand {
    async fn execute(&self, args: Vec<RespValue>) -> Result<RespValue> {
        if args.len() != 2 {
            return Ok(RespValue::Error(
                "ERR wrong number of arguments for 'append' command".to_string(),
            ));
        }
        let key = match arg_bytes(&args[0]) {
            Some(k) => k,
            None => return Ok(RespValue::Error("ERR invalid key".to_string())),
        };
        let value = match arg_bytes(&args[1]) {
            Some(v) => v,
            None => return Ok(RespValue::Error("ERR invalid value".to_string())),
        };
        let mut store = self.store.strings.write().await;
        let new_len = match store.get_mut(&key) {
            Some(existing) => {
                if (existing.len() + value.len()) as u64 > MAX_STRING_LEN {
                    return Ok(string_too_long());
                }
                existing.extend_from_slice(&value);
                existing.len()
            }
            None => {
                let len = value.len();
                store.insert(key, value);
                len
            }
        };
        Ok(RespValue::Integer(new_len as i64))
    }
}

// --- STRLEN ---

#[derive(Clone)]
pub struct StrlenCommand {
    store: DataStore,
}

impl StrlenCommand {
    pub fn new(store: DataStore) -> Self {
        StrlenCommand { store }
    }
}

#[async_trait]
impl CommandHandler for StrlenCommand {
    async fn execute(&self, args: Vec<RespValue>) -> Result<RespValue> {
        if args.len() != 1 {
            return Ok(RespValue::Error(
                "ERR wrong number of arguments for 'strlen' command".to_string(),
            ));
        }
        let key = match arg_bytes(&args[0]) {
            Some(k) => k,
            None => return Ok(RespValue::Error("ERR invalid key".to_string())),
        };
        let store = self.store.strings.read().await;
        match store.get(&key) {
            Some(value) => Ok(RespValue::Integer(value.len() as i64)),
            None => Ok(RespValue::Integer(0)),
        }
    }
}

// --- INCR ---

#[derive(Clone)]
pub struct IncrCommand {
    store: DataStore,
}

impl IncrCommand {
    pub fn new(store: DataStore) -> Self {
        IncrCommand { store }
    }
}

#[async_trait]
impl CommandHandler for IncrCommand {
    async fn execute(&self, args: Vec<RespValue>) -> Result<RespValue> {
        if args.len() != 1 {
            return Ok(RespValue::Error(
                "ERR wrong number of arguments for 'incr' command".to_string(),
            ));
        }
        let key = match arg_bytes(&args[0]) {
            Some(k) => k,
            None => return Ok(RespValue::Error("ERR invalid key".to_string())),
        };
        Ok(incr_by(&self.store, key, 1).await)
    }
}

// --- DECR ---

#[derive(Clone)]
pub struct DecrCommand {
    store: DataStore,
}

impl DecrCommand {
    pub fn new(store: DataStore) -> Self {
        DecrCommand { store }
    }
}

#[async_trait]
impl CommandHandler for DecrCommand {
    async fn execute(&self, args: Vec<RespValue>) -> Result<RespValue> {
        if args.len() != 1 {
            return Ok(RespValue::Error(
                "ERR wrong number of arguments for 'decr' command".to_string(),
            ));
        }
        let key = match arg_bytes(&args[0]) {
            Some(k) => k,
            None => return Ok(RespValue::Error("ERR invalid key".to_string())),
        };
        Ok(incr_by(&self.store, key, -1).await)
    }
}

// --- INCRBY ---

#[derive(Clone)]
pub struct IncrByCommand {
    store: DataStore,
}

impl IncrByCommand {
    pub fn new(store: DataStore) -> Self {
        IncrByCommand { store }
    }
}

#[async_trait]
impl CommandHandler for IncrByCommand {
    async fn execute(&self, args: Vec<RespValue>) -> Result<RespValue> {
        if args.len() != 2 {
            return Ok(RespValue::Error(
                "ERR wrong number of arguments for 'incrby' command".to_string(),
            ));
        }
        let key = match arg_bytes(&args[0]) {
            Some(k) => k,
            None => return Ok(RespValue::Error("ERR invalid key".to_string())),
        };
        let increment = match arg_bytes(&args[1]).and_then(|b| parse_i64(&b)) {
            Some(v) => v,
            None => return Ok(not_integer()),
        };
        Ok(incr_by(&self.store, key, increment).await)
    }
}

// --- DECRBY ---

#[derive(Clone)]
pub struct DecrByCommand {
    store: DataStore,
}

impl DecrByCommand {
    pub fn new(store: DataStore) -> Self {
        DecrByCommand { store }
    }
}

#[async_trait]
impl CommandHandler for DecrByCommand {
    async fn execute(&self, args: Vec<RespValue>) -> Result<RespValue> {
        if args.len() != 2 {
            return Ok(RespValue::Error(
                "ERR wrong number of arguments for 'decrby' command".to_string(),
            ));
        }
        let key = match arg_bytes(&args[0]) {
            Some(k) => k,
            None => return Ok(RespValue::Error("ERR invalid key".to_string())),
        };
        let decrement = match arg_bytes(&args[1]).and_then(|b| parse_i64(&b)) {
            Some(v) => v,
            None => return Ok(not_integer()),
        };
        match decrement.checked_neg() {
            Some(delta) => Ok(incr_by(&self.store, key, delta).await),
            None => Ok(RespValue::Error("ERR decrement would overflow".to_string())),
        }
    }
}

// --- INCRBYFLOAT ---

#[derive(Clone)]
pub struct IncrByFloatCommand {
    store: DataStore,
}

impl IncrByFloatCommand {
    pub fn new(store: DataStore) -> Self {
        IncrByFloatCommand { store }
    }
}

#[async_trait]
impl CommandHandler for IncrByFloatCommand {
    async fn execute(&self, args: Vec<RespValue>) -> Result<RespValue> {
        if args.len() != 2 {
            return Ok(RespValue::Error(
                "ERR wrong number of arguments for 'incrbyfloat' command".to_string(),
            ));
        }
        let key = match arg_bytes(&args[0]) {
            Some(k) => k,
            None => return Ok(RespValue::Error("ERR invalid key".to_string())),
        };
        let increment = match arg_bytes(&args[1]).and_then(|b| parse_f64(&b)) {
            Some(v) => v,
            None => {
                return Ok(RespValue::Error(
                    "ERR value is not a valid float".to_string(),
                ))
            }
        };
        let mut store = self.store.strings.write().await;
        let current = match store.get(&key) {
            Some(v) => match parse_f64(v) {
                Some(n) => n,
                None => {
                    return Ok(RespValue::Error(
                        "ERR value is not a valid float".to_string(),
                    ))
                }
            },
            None => 0.0,
        };
        let new_val = current + increment;
        if !new_val.is_finite() {
            return Ok(RespValue::Error(
                "ERR increment would produce NaN or Infinity".to_string(),
            ));
        }
        let s = format_float(new_val).into_bytes();
        store.insert(key, s.clone());
        Ok(bulk(s))
    }
}

fn format_float(v: f64) -> String {
    if v.fract() == 0.0 && v.abs() < 1e17 {
        format!("{:.0}", v)
    } else {
        format!("{}", v)
    }
}

// --- MGET ---

#[derive(Clone)]
pub struct MGetCommand {
    store: DataStore,
}

impl MGetCommand {
    pub fn new(store: DataStore) -> Self {
        MGetCommand { store }
    }
}

#[async_trait]
impl CommandHandler for MGetCommand {
    async fn execute(&self, args: Vec<RespValue>) -> Result<RespValue> {
        if args.is_empty() {
            return Ok(RespValue::Error(
                "ERR wrong number of arguments for 'mget' command".to_string(),
            ));
        }
        let store = self.store.strings.read().await;
        let results: Vec<RespValue> = args
            .iter()
            .map(|arg| {
                let key = match arg_bytes(arg) {
                    Some(k) => k,
                    None => return RespValue::BulkString(None),
                };
                match store.get(&key) {
                    Some(v) => bulk(v.clone()),
                    None => RespValue::BulkString(None),
                }
            })
            .collect();
        Ok(RespValue::Array(Some(results)))
    }
}

// --- MSET ---

#[derive(Clone)]
pub struct MSetCommand {
    store: DataStore,
}

impl MSetCommand {
    pub fn new(store: DataStore) -> Self {
        MSetCommand { store }
    }
}

#[async_trait]
impl CommandHandler for MSetCommand {
    async fn execute(&self, args: Vec<RespValue>) -> Result<RespValue> {
        if args.is_empty() || !args.len().is_multiple_of(2) {
            return Ok(RespValue::Error(
                "ERR wrong number of arguments for 'mset' command".to_string(),
            ));
        }
        let mut pairs = Vec::with_capacity(args.len() / 2);
        for chunk in args.chunks(2) {
            let key = match arg_bytes(&chunk[0]) {
                Some(k) => k,
                None => return Ok(RespValue::Error("ERR invalid key".to_string())),
            };
            let value = match arg_bytes(&chunk[1]) {
                Some(v) => v,
                None => return Ok(RespValue::Error("ERR invalid value".to_string())),
            };
            pairs.push((key, value));
        }
        let keys: Vec<&[u8]> = pairs.iter().map(|(k, _)| k.as_slice()).collect();
        self.store.remove_except_many(&keys, KeyType::String).await;
        {
            let mut exps = self.store.expirations.write().await;
            if !exps.is_empty() {
                for key in &keys {
                    exps.remove(*key);
                }
            }
        }
        let mut store = self.store.strings.write().await;
        for (key, value) in pairs {
            store.insert(key, value);
        }
        Ok(RespValue::SimpleString("OK".to_string()))
    }
}

// --- MSETNX ---

#[derive(Clone)]
pub struct MSetNxCommand {
    store: DataStore,
}

impl MSetNxCommand {
    pub fn new(store: DataStore) -> Self {
        MSetNxCommand { store }
    }
}

#[async_trait]
impl CommandHandler for MSetNxCommand {
    async fn execute(&self, args: Vec<RespValue>) -> Result<RespValue> {
        if args.is_empty() || !args.len().is_multiple_of(2) {
            return Ok(RespValue::Error(
                "ERR wrong number of arguments for 'msetnx' command".to_string(),
            ));
        }
        let mut pairs = Vec::with_capacity(args.len() / 2);
        for chunk in args.chunks(2) {
            let (Some(key), Some(value)) = (arg_bytes(&chunk[0]), arg_bytes(&chunk[1])) else {
                return Ok(RespValue::Error("ERR invalid key or value".to_string()));
            };
            pairs.push((key, value));
        }
        for (key, _) in &pairs {
            if self.store.key_type(key).await.is_some() {
                return Ok(RespValue::Integer(0));
            }
        }
        let mut store = self.store.strings.write().await;
        for (key, value) in pairs {
            store.insert(key, value);
        }
        Ok(RespValue::Integer(1))
    }
}

// --- SETNX ---

#[derive(Clone)]
pub struct SetNxCommand {
    store: DataStore,
}

impl SetNxCommand {
    pub fn new(store: DataStore) -> Self {
        SetNxCommand { store }
    }
}

#[async_trait]
impl CommandHandler for SetNxCommand {
    async fn execute(&self, args: Vec<RespValue>) -> Result<RespValue> {
        if args.len() != 2 {
            return Ok(RespValue::Error(
                "ERR wrong number of arguments for 'setnx' command".to_string(),
            ));
        }
        let key = match arg_bytes(&args[0]) {
            Some(k) => k,
            None => return Ok(RespValue::Error("ERR invalid key".to_string())),
        };
        let value = match arg_bytes(&args[1]) {
            Some(v) => v,
            None => return Ok(RespValue::Error("ERR invalid value".to_string())),
        };
        if self.store.key_type(&key).await.is_some() {
            return Ok(RespValue::Integer(0));
        }
        self.store.strings.write().await.insert(key, value);
        Ok(RespValue::Integer(1))
    }
}

// --- SETEX ---

#[derive(Clone)]
pub struct SetExCommand {
    store: DataStore,
}

impl SetExCommand {
    pub fn new(store: DataStore) -> Self {
        SetExCommand { store }
    }
}

#[async_trait]
impl CommandHandler for SetExCommand {
    async fn execute(&self, args: Vec<RespValue>) -> Result<RespValue> {
        if args.len() != 3 {
            return Ok(RespValue::Error(
                "ERR wrong number of arguments for 'setex' command".to_string(),
            ));
        }
        let key = match arg_bytes(&args[0]) {
            Some(k) => k,
            None => return Ok(RespValue::Error("ERR invalid key".to_string())),
        };
        let expire_at = match arg_str(&args[1])
            .and_then(|s| s.parse::<u64>().ok())
            .filter(|&v| v > 0)
            .and_then(|v| deadline_after(Duration::from_secs(v)))
        {
            Some(at) => at,
            None => return Ok(invalid_expire("setex")),
        };
        let value = match arg_bytes(&args[2]) {
            Some(v) => v,
            None => return Ok(RespValue::Error("ERR invalid value".to_string())),
        };
        self.store.remove_except(&key, KeyType::String).await;
        self.store.strings.write().await.insert(key.clone(), value);
        self.store.expirations.write().await.insert(key, expire_at);
        Ok(RespValue::SimpleString("OK".to_string()))
    }
}

// --- PSETEX ---

#[derive(Clone)]
pub struct PSetExCommand {
    store: DataStore,
}

impl PSetExCommand {
    pub fn new(store: DataStore) -> Self {
        PSetExCommand { store }
    }
}

#[async_trait]
impl CommandHandler for PSetExCommand {
    async fn execute(&self, args: Vec<RespValue>) -> Result<RespValue> {
        if args.len() != 3 {
            return Ok(RespValue::Error(
                "ERR wrong number of arguments for 'psetex' command".to_string(),
            ));
        }
        let key = match arg_bytes(&args[0]) {
            Some(k) => k,
            None => return Ok(RespValue::Error("ERR invalid key".to_string())),
        };
        let expire_at = match arg_str(&args[1])
            .and_then(|s| s.parse::<u64>().ok())
            .filter(|&v| v > 0)
            .and_then(|v| deadline_after(Duration::from_millis(v)))
        {
            Some(at) => at,
            None => return Ok(invalid_expire("psetex")),
        };
        let value = match arg_bytes(&args[2]) {
            Some(v) => v,
            None => return Ok(RespValue::Error("ERR invalid value".to_string())),
        };
        self.store.remove_except(&key, KeyType::String).await;
        self.store.strings.write().await.insert(key.clone(), value);
        self.store.expirations.write().await.insert(key, expire_at);
        Ok(RespValue::SimpleString("OK".to_string()))
    }
}

// --- GETRANGE ---

#[derive(Clone)]
pub struct GetRangeCommand {
    store: DataStore,
}

impl GetRangeCommand {
    pub fn new(store: DataStore) -> Self {
        GetRangeCommand { store }
    }
}

#[async_trait]
impl CommandHandler for GetRangeCommand {
    async fn execute(&self, args: Vec<RespValue>) -> Result<RespValue> {
        if args.len() != 3 {
            return Ok(RespValue::Error(
                "ERR wrong number of arguments for 'getrange' command".to_string(),
            ));
        }
        let key = match arg_bytes(&args[0]) {
            Some(k) => k,
            None => return Ok(RespValue::Error("ERR invalid key".to_string())),
        };
        let start = match arg_bytes(&args[1]).and_then(|b| parse_i64(&b)) {
            Some(v) => v,
            None => return Ok(not_integer()),
        };
        let end = match arg_bytes(&args[2]).and_then(|b| parse_i64(&b)) {
            Some(v) => v,
            None => return Ok(not_integer()),
        };
        let store = self.store.strings.read().await;
        let value = store.get(&key).map(Vec::as_slice).unwrap_or_default();
        let len = value.len() as i64;
        if len == 0 {
            return Ok(RespValue::BulkString(Some(vec![])));
        }
        let s = if start < 0 {
            (len + start).max(0)
        } else {
            start
        };
        let e = if end < 0 {
            (len + end).max(0)
        } else {
            end.min(len - 1)
        };
        if s > e || s >= len {
            return Ok(RespValue::BulkString(Some(vec![])));
        }
        Ok(RespValue::BulkString(Some(
            value[s as usize..=e as usize].to_vec(),
        )))
    }
}

// --- SETRANGE ---

#[derive(Clone)]
pub struct SetRangeCommand {
    store: DataStore,
}

impl SetRangeCommand {
    pub fn new(store: DataStore) -> Self {
        SetRangeCommand { store }
    }
}

#[async_trait]
impl CommandHandler for SetRangeCommand {
    async fn execute(&self, args: Vec<RespValue>) -> Result<RespValue> {
        if args.len() != 3 {
            return Ok(RespValue::Error(
                "ERR wrong number of arguments for 'setrange' command".to_string(),
            ));
        }
        let key = match arg_bytes(&args[0]) {
            Some(k) => k,
            None => return Ok(RespValue::Error("ERR invalid key".to_string())),
        };
        let offset = match arg_bytes(&args[1]).and_then(|b| parse_i64(&b)) {
            Some(v) if v < 0 => {
                return Ok(RespValue::Error("ERR offset is out of range".to_string()))
            }
            Some(v) => v as u64,
            None => return Ok(not_integer()),
        };
        let value = match arg_bytes(&args[2]) {
            Some(v) => v,
            None => return Ok(RespValue::Error("ERR invalid value".to_string())),
        };
        let mut store = self.store.strings.write().await;
        if value.is_empty() {
            let len = store.get(&key).map_or(0, Vec::len);
            return Ok(RespValue::Integer(len as i64));
        }
        if offset + value.len() as u64 > MAX_STRING_LEN {
            return Ok(string_too_long());
        }
        let offset = offset as usize;
        let bytes = store.entry(key).or_default();
        let needed = offset + value.len();
        if bytes.len() < needed {
            bytes.resize(needed, 0);
        }
        bytes[offset..needed].copy_from_slice(&value);
        Ok(RespValue::Integer(bytes.len() as i64))
    }
}

// --- GETDEL ---

#[derive(Clone)]
pub struct GetDelCommand {
    store: DataStore,
}

impl GetDelCommand {
    pub fn new(store: DataStore) -> Self {
        GetDelCommand { store }
    }
}

#[async_trait]
impl CommandHandler for GetDelCommand {
    async fn execute(&self, args: Vec<RespValue>) -> Result<RespValue> {
        if args.len() != 1 {
            return Ok(RespValue::Error(
                "ERR wrong number of arguments for 'getdel' command".to_string(),
            ));
        }
        let key = match arg_bytes(&args[0]) {
            Some(k) => k,
            None => return Ok(RespValue::Error("ERR invalid key".to_string())),
        };
        let mut store = self.store.strings.write().await;
        match store.remove(&key) {
            Some(v) => Ok(bulk(v)),
            None => Ok(RespValue::BulkString(None)),
        }
    }
}

// --- GETEX ---

#[derive(Clone)]
pub struct GetExCommand {
    store: DataStore,
}

impl GetExCommand {
    pub fn new(store: DataStore) -> Self {
        GetExCommand { store }
    }
}

#[async_trait]
impl CommandHandler for GetExCommand {
    async fn execute(&self, args: Vec<RespValue>) -> Result<RespValue> {
        if args.is_empty() {
            return Ok(RespValue::Error(
                "ERR wrong number of arguments for 'getex' command".to_string(),
            ));
        }
        let key = match arg_bytes(&args[0]) {
            Some(k) => k,
            None => return Ok(RespValue::Error("ERR invalid key".to_string())),
        };
        let store = self.store.strings.read().await;
        let value = match store.get(&key) {
            Some(v) => v.clone(),
            None => return Ok(RespValue::BulkString(None)),
        };
        drop(store);

        // Parse optional expiry flags
        if args.len() > 1 {
            let flag = match arg_str(&args[1]) {
                Some(f) => f.to_uppercase(),
                None => return Ok(RespValue::Error("ERR syntax error".to_string())),
            };
            let mut exps = self.store.expirations.write().await;
            match flag.as_str() {
                "EX" => {
                    if args.len() != 3 {
                        return Ok(RespValue::Error("ERR syntax error".to_string()));
                    }
                    match arg_str(&args[2])
                        .and_then(|s| s.parse::<u64>().ok())
                        .filter(|&v| v > 0)
                        .and_then(|v| deadline_after(Duration::from_secs(v)))
                    {
                        Some(at) => exps.insert(key, at),
                        None => return Ok(invalid_expire("getex")),
                    };
                }
                "PX" => {
                    if args.len() != 3 {
                        return Ok(RespValue::Error("ERR syntax error".to_string()));
                    }
                    match arg_str(&args[2])
                        .and_then(|s| s.parse::<u64>().ok())
                        .filter(|&v| v > 0)
                        .and_then(|v| deadline_after(Duration::from_millis(v)))
                    {
                        Some(at) => exps.insert(key, at),
                        None => return Ok(invalid_expire("getex")),
                    };
                }
                "EXAT" => {
                    if args.len() != 3 {
                        return Ok(RespValue::Error("ERR syntax error".to_string()));
                    }
                    let ts: u64 = match arg_str(&args[2]).and_then(|s| s.parse().ok()) {
                        Some(v) => v,
                        None => {
                            return Ok(RespValue::Error(
                                "ERR value is not an integer or out of range".to_string(),
                            ))
                        }
                    };
                    let now_sys = std::time::SystemTime::now();
                    let now_epoch = now_sys
                        .duration_since(std::time::UNIX_EPOCH)
                        .unwrap_or_default()
                        .as_secs();
                    let at = if ts > now_epoch {
                        match deadline_after(Duration::from_secs(ts - now_epoch)) {
                            Some(at) => at,
                            None => return Ok(invalid_expire("getex")),
                        }
                    } else {
                        Instant::now()
                    };
                    exps.insert(key, at);
                }
                "PXAT" => {
                    if args.len() != 3 {
                        return Ok(RespValue::Error("ERR syntax error".to_string()));
                    }
                    let ts_ms: u64 = match arg_str(&args[2]).and_then(|s| s.parse().ok()) {
                        Some(v) => v,
                        None => {
                            return Ok(RespValue::Error(
                                "ERR value is not an integer or out of range".to_string(),
                            ))
                        }
                    };
                    let now_sys = std::time::SystemTime::now();
                    let now_ms = now_sys
                        .duration_since(std::time::UNIX_EPOCH)
                        .unwrap_or_default()
                        .as_millis() as u64;
                    let at = if ts_ms > now_ms {
                        match deadline_after(Duration::from_millis(ts_ms - now_ms)) {
                            Some(at) => at,
                            None => return Ok(invalid_expire("getex")),
                        }
                    } else {
                        Instant::now()
                    };
                    exps.insert(key, at);
                }
                "PERSIST" => {
                    exps.remove(&key);
                }
                _ => return Ok(RespValue::Error("ERR syntax error".to_string())),
            }
        }

        Ok(bulk(value))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::commands::CommandHandler;

    fn bulk(s: &str) -> RespValue {
        RespValue::BulkString(Some(s.as_bytes().to_vec()))
    }

    // 1. test_set_get - basic SET then GET
    #[tokio::test]
    async fn test_set_get() {
        let store = DataStore::new();
        let set_cmd = SetCommand::new(store.clone());
        let get_cmd = GetCommand::new(store.clone());

        // SET mykey myvalue
        let res = set_cmd
            .execute(vec![bulk("mykey"), bulk("myvalue")])
            .await
            .unwrap();
        assert_eq!(res, RespValue::SimpleString("OK".to_string()));

        // GET mykey
        let res = get_cmd.execute(vec![bulk("mykey")]).await.unwrap();
        assert_eq!(res, RespValue::BulkString(Some(b"myvalue".to_vec())));

        // GET nonexistent
        let res = get_cmd.execute(vec![bulk("nokey")]).await.unwrap();
        assert_eq!(res, RespValue::BulkString(None));
    }

    // 2. test_set_nx_xx - NX and XX flags
    #[tokio::test]
    async fn test_set_nx_xx() {
        let store = DataStore::new();
        let set_cmd = SetCommand::new(store.clone());
        let get_cmd = GetCommand::new(store.clone());

        // SET key val NX on nonexistent key -> should succeed
        let res = set_cmd
            .execute(vec![bulk("k"), bulk("v1"), bulk("NX")])
            .await
            .unwrap();
        assert_eq!(res, RespValue::SimpleString("OK".to_string()));

        // SET key val NX on existing key -> should return nil
        let res = set_cmd
            .execute(vec![bulk("k"), bulk("v2"), bulk("NX")])
            .await
            .unwrap();
        assert_eq!(res, RespValue::BulkString(None));

        // Value should still be v1
        let res = get_cmd.execute(vec![bulk("k")]).await.unwrap();
        assert_eq!(res, RespValue::BulkString(Some(b"v1".to_vec())));

        // SET key val XX on existing key -> should succeed
        let res = set_cmd
            .execute(vec![bulk("k"), bulk("v3"), bulk("XX")])
            .await
            .unwrap();
        assert_eq!(res, RespValue::SimpleString("OK".to_string()));

        let res = get_cmd.execute(vec![bulk("k")]).await.unwrap();
        assert_eq!(res, RespValue::BulkString(Some(b"v3".to_vec())));

        // SET key val XX on nonexistent key -> should return nil
        let res = set_cmd
            .execute(vec![bulk("new"), bulk("v"), bulk("XX")])
            .await
            .unwrap();
        assert_eq!(res, RespValue::BulkString(None));
    }

    // 3. test_set_ex - SET with EX expiration
    #[tokio::test]
    async fn test_set_ex() {
        let store = DataStore::new();
        let set_cmd = SetCommand::new(store.clone());

        // SET key val EX 100
        let res = set_cmd
            .execute(vec![bulk("k"), bulk("v"), bulk("EX"), bulk("100")])
            .await
            .unwrap();
        assert_eq!(res, RespValue::SimpleString("OK".to_string()));

        // Verify expiration was set
        let exps = store.expirations.read().await;
        assert!(exps.contains_key(b"k".as_slice()));
    }

    // 4. test_set_get_flag - SET with GET flag
    #[tokio::test]
    async fn test_set_get_flag() {
        let store = DataStore::new();
        let set_cmd = SetCommand::new(store.clone());

        // SET key val GET on nonexistent key -> returns nil
        let res = set_cmd
            .execute(vec![bulk("k"), bulk("v1"), bulk("GET")])
            .await
            .unwrap();
        assert_eq!(res, RespValue::BulkString(None));

        // SET key val GET on existing key -> returns old value
        let res = set_cmd
            .execute(vec![bulk("k"), bulk("v2"), bulk("GET")])
            .await
            .unwrap();
        assert_eq!(res, RespValue::BulkString(Some(b"v1".to_vec())));
    }

    // 5. test_del_single_multi - DEL one key and multiple keys
    #[tokio::test]
    async fn test_del_single_multi() {
        let store = DataStore::new();
        let set_cmd = SetCommand::new(store.clone());
        let del_cmd = DelCommand::new(store.clone());

        set_cmd.execute(vec![bulk("a"), bulk("1")]).await.unwrap();
        set_cmd.execute(vec![bulk("b"), bulk("2")]).await.unwrap();
        set_cmd.execute(vec![bulk("c"), bulk("3")]).await.unwrap();

        // DEL single key
        let res = del_cmd.execute(vec![bulk("a")]).await.unwrap();
        assert_eq!(res, RespValue::Integer(1));

        // DEL multiple keys (b exists, d does not)
        let res = del_cmd
            .execute(vec![bulk("b"), bulk("c"), bulk("d")])
            .await
            .unwrap();
        assert_eq!(res, RespValue::Integer(2));

        // DEL nonexistent key
        let res = del_cmd.execute(vec![bulk("a")]).await.unwrap();
        assert_eq!(res, RespValue::Integer(0));
    }

    // 6. test_exists - EXISTS single and multi-key
    #[tokio::test]
    async fn test_exists() {
        let store = DataStore::new();
        let set_cmd = SetCommand::new(store.clone());
        let exists_cmd = ExistsCommand::new(store.clone());

        set_cmd.execute(vec![bulk("a"), bulk("1")]).await.unwrap();
        set_cmd.execute(vec![bulk("b"), bulk("2")]).await.unwrap();

        let res = exists_cmd.execute(vec![bulk("a")]).await.unwrap();
        assert_eq!(res, RespValue::Integer(1));

        let res = exists_cmd.execute(vec![bulk("nonexistent")]).await.unwrap();
        assert_eq!(res, RespValue::Integer(0));

        // Multiple keys, a and b exist, c does not
        let res = exists_cmd
            .execute(vec![bulk("a"), bulk("b"), bulk("c")])
            .await
            .unwrap();
        assert_eq!(res, RespValue::Integer(2));
    }

    // 7. test_append - APPEND to existing and new key
    #[tokio::test]
    async fn test_append() {
        let store = DataStore::new();
        let append_cmd = AppendCommand::new(store.clone());
        let get_cmd = GetCommand::new(store.clone());

        // APPEND to nonexistent key creates it
        let res = append_cmd
            .execute(vec![bulk("k"), bulk("hello")])
            .await
            .unwrap();
        assert_eq!(res, RespValue::Integer(5));

        // APPEND to existing key
        let res = append_cmd
            .execute(vec![bulk("k"), bulk(" world")])
            .await
            .unwrap();
        assert_eq!(res, RespValue::Integer(11));

        let res = get_cmd.execute(vec![bulk("k")]).await.unwrap();
        assert_eq!(res, RespValue::BulkString(Some(b"hello world".to_vec())));
    }

    // 8. test_strlen - STRLEN for existing and missing keys
    #[tokio::test]
    async fn test_strlen() {
        let store = DataStore::new();
        let set_cmd = SetCommand::new(store.clone());
        let strlen_cmd = StrlenCommand::new(store.clone());

        // STRLEN of nonexistent key -> 0
        let res = strlen_cmd.execute(vec![bulk("k")]).await.unwrap();
        assert_eq!(res, RespValue::Integer(0));

        set_cmd
            .execute(vec![bulk("k"), bulk("hello")])
            .await
            .unwrap();

        let res = strlen_cmd.execute(vec![bulk("k")]).await.unwrap();
        assert_eq!(res, RespValue::Integer(5));
    }

    // 9. test_incr_decr - INCR and DECR
    #[tokio::test]
    async fn test_incr_decr() {
        let store = DataStore::new();
        let set_cmd = SetCommand::new(store.clone());
        let incr_cmd = IncrCommand::new(store.clone());
        let decr_cmd = DecrCommand::new(store.clone());

        // INCR nonexistent key starts from 0
        let res = incr_cmd.execute(vec![bulk("counter")]).await.unwrap();
        assert_eq!(res, RespValue::Integer(1));

        let res = incr_cmd.execute(vec![bulk("counter")]).await.unwrap();
        assert_eq!(res, RespValue::Integer(2));

        let res = decr_cmd.execute(vec![bulk("counter")]).await.unwrap();
        assert_eq!(res, RespValue::Integer(1));

        // INCR on non-integer value
        set_cmd
            .execute(vec![bulk("str"), bulk("abc")])
            .await
            .unwrap();
        let res = incr_cmd.execute(vec![bulk("str")]).await.unwrap();
        assert!(matches!(res, RespValue::Error(_)));
    }

    // 10. test_incrby_decrby - INCRBY and DECRBY
    #[tokio::test]
    async fn test_incrby_decrby() {
        let store = DataStore::new();
        let set_cmd = SetCommand::new(store.clone());
        let incrby_cmd = IncrByCommand::new(store.clone());
        let decrby_cmd = DecrByCommand::new(store.clone());

        set_cmd.execute(vec![bulk("k"), bulk("10")]).await.unwrap();

        let res = incrby_cmd
            .execute(vec![bulk("k"), bulk("5")])
            .await
            .unwrap();
        assert_eq!(res, RespValue::Integer(15));

        let res = decrby_cmd
            .execute(vec![bulk("k"), bulk("3")])
            .await
            .unwrap();
        assert_eq!(res, RespValue::Integer(12));

        // INCRBY on nonexistent key
        let res = incrby_cmd
            .execute(vec![bulk("new"), bulk("7")])
            .await
            .unwrap();
        assert_eq!(res, RespValue::Integer(7));
    }

    // 11. test_incrbyfloat - INCRBYFLOAT
    #[tokio::test]
    async fn test_incrbyfloat() {
        let store = DataStore::new();
        let set_cmd = SetCommand::new(store.clone());
        let incrbyfloat_cmd = IncrByFloatCommand::new(store.clone());

        set_cmd.execute(vec![bulk("k"), bulk("10")]).await.unwrap();

        let res = incrbyfloat_cmd
            .execute(vec![bulk("k"), bulk("1.5")])
            .await
            .unwrap();
        assert_eq!(res, RespValue::BulkString(Some(b"11.5".to_vec())));

        // Float increment on nonexistent key (starts at 0)
        let res = incrbyfloat_cmd
            .execute(vec![bulk("new"), bulk("3.14")])
            .await
            .unwrap();
        assert_eq!(res, RespValue::BulkString(Some(b"3.14".to_vec())));

        // Negative increment
        let res = incrbyfloat_cmd
            .execute(vec![bulk("new"), bulk("-1.14")])
            .await
            .unwrap();
        assert_eq!(res, RespValue::BulkString(Some(b"2".to_vec())));
    }

    // 12. test_mget_mset - MGET and MSET
    #[tokio::test]
    async fn test_mget_mset() {
        let store = DataStore::new();
        let mset_cmd = MSetCommand::new(store.clone());
        let mget_cmd = MGetCommand::new(store.clone());

        // MSET k1 v1 k2 v2
        let res = mset_cmd
            .execute(vec![bulk("k1"), bulk("v1"), bulk("k2"), bulk("v2")])
            .await
            .unwrap();
        assert_eq!(res, RespValue::SimpleString("OK".to_string()));

        // MGET k1 k2 k3(missing)
        let res = mget_cmd
            .execute(vec![bulk("k1"), bulk("k2"), bulk("k3")])
            .await
            .unwrap();
        assert_eq!(
            res,
            RespValue::Array(Some(vec![
                RespValue::BulkString(Some(b"v1".to_vec())),
                RespValue::BulkString(Some(b"v2".to_vec())),
                RespValue::BulkString(None),
            ]))
        );
    }

    // 13. test_msetnx - MSETNX all-or-nothing semantics
    #[tokio::test]
    async fn test_msetnx() {
        let store = DataStore::new();
        let msetnx_cmd = MSetNxCommand::new(store.clone());
        let get_cmd = GetCommand::new(store.clone());

        // MSETNX when none exist -> 1
        let res = msetnx_cmd
            .execute(vec![bulk("a"), bulk("1"), bulk("b"), bulk("2")])
            .await
            .unwrap();
        assert_eq!(res, RespValue::Integer(1));

        // MSETNX when one key already exists -> 0, none should be set
        let res = msetnx_cmd
            .execute(vec![bulk("b"), bulk("new"), bulk("c"), bulk("3")])
            .await
            .unwrap();
        assert_eq!(res, RespValue::Integer(0));

        // c should not exist since msetnx was atomic
        let res = get_cmd.execute(vec![bulk("c")]).await.unwrap();
        assert_eq!(res, RespValue::BulkString(None));

        // b should still have old value
        let res = get_cmd.execute(vec![bulk("b")]).await.unwrap();
        assert_eq!(res, RespValue::BulkString(Some(b"2".to_vec())));
    }

    // 14. test_setnx - SETNX
    #[tokio::test]
    async fn test_setnx() {
        let store = DataStore::new();
        let setnx_cmd = SetNxCommand::new(store.clone());
        let get_cmd = GetCommand::new(store.clone());

        // SETNX on nonexistent key -> 1
        let res = setnx_cmd
            .execute(vec![bulk("k"), bulk("v1")])
            .await
            .unwrap();
        assert_eq!(res, RespValue::Integer(1));

        // SETNX on existing key -> 0
        let res = setnx_cmd
            .execute(vec![bulk("k"), bulk("v2")])
            .await
            .unwrap();
        assert_eq!(res, RespValue::Integer(0));

        // Value unchanged
        let res = get_cmd.execute(vec![bulk("k")]).await.unwrap();
        assert_eq!(res, RespValue::BulkString(Some(b"v1".to_vec())));
    }

    // 15. test_setex - SETEX
    #[tokio::test]
    async fn test_setex() {
        let store = DataStore::new();
        let setex_cmd = SetExCommand::new(store.clone());
        let get_cmd = GetCommand::new(store.clone());

        // SETEX key 60 value
        let res = setex_cmd
            .execute(vec![bulk("k"), bulk("60"), bulk("val")])
            .await
            .unwrap();
        assert_eq!(res, RespValue::SimpleString("OK".to_string()));

        let res = get_cmd.execute(vec![bulk("k")]).await.unwrap();
        assert_eq!(res, RespValue::BulkString(Some(b"val".to_vec())));

        // Expiration should be set
        let exps = store.expirations.read().await;
        assert!(exps.contains_key(b"k".as_slice()));
    }

    // 16. test_psetex - PSETEX
    #[tokio::test]
    async fn test_psetex() {
        let store = DataStore::new();
        let psetex_cmd = PSetExCommand::new(store.clone());
        let get_cmd = GetCommand::new(store.clone());

        // PSETEX key 60000 value
        let res = psetex_cmd
            .execute(vec![bulk("k"), bulk("60000"), bulk("val")])
            .await
            .unwrap();
        assert_eq!(res, RespValue::SimpleString("OK".to_string()));

        let res = get_cmd.execute(vec![bulk("k")]).await.unwrap();
        assert_eq!(res, RespValue::BulkString(Some(b"val".to_vec())));

        let exps = store.expirations.read().await;
        assert!(exps.contains_key(b"k".as_slice()));
    }

    // 17. test_getrange - GETRANGE
    #[tokio::test]
    async fn test_getrange() {
        let store = DataStore::new();
        let set_cmd = SetCommand::new(store.clone());
        let getrange_cmd = GetRangeCommand::new(store.clone());

        set_cmd
            .execute(vec![bulk("k"), bulk("Hello, World!")])
            .await
            .unwrap();

        // GETRANGE k 0 4 -> "Hello"
        let res = getrange_cmd
            .execute(vec![bulk("k"), bulk("0"), bulk("4")])
            .await
            .unwrap();
        assert_eq!(res, RespValue::BulkString(Some(b"Hello".to_vec())));

        // Negative indices: GETRANGE k -6 -1 -> "World!"
        let res = getrange_cmd
            .execute(vec![bulk("k"), bulk("-6"), bulk("-1")])
            .await
            .unwrap();
        assert_eq!(res, RespValue::BulkString(Some(b"World!".to_vec())));

        // Out of range -> empty
        let res = getrange_cmd
            .execute(vec![bulk("k"), bulk("50"), bulk("100")])
            .await
            .unwrap();
        assert_eq!(res, RespValue::BulkString(Some(vec![])));

        // GETRANGE on nonexistent key -> empty
        let res = getrange_cmd
            .execute(vec![bulk("nokey"), bulk("0"), bulk("5")])
            .await
            .unwrap();
        assert_eq!(res, RespValue::BulkString(Some(vec![])));
    }

    // 18. test_setrange - SETRANGE
    #[tokio::test]
    async fn test_setrange() {
        let store = DataStore::new();
        let set_cmd = SetCommand::new(store.clone());
        let get_cmd = GetCommand::new(store.clone());
        let setrange_cmd = SetRangeCommand::new(store.clone());

        set_cmd
            .execute(vec![bulk("k"), bulk("Hello World")])
            .await
            .unwrap();

        // SETRANGE k 6 Redis -> "Hello Redis"
        let res = setrange_cmd
            .execute(vec![bulk("k"), bulk("6"), bulk("Redis")])
            .await
            .unwrap();
        assert_eq!(res, RespValue::Integer(11));

        let res = get_cmd.execute(vec![bulk("k")]).await.unwrap();
        assert_eq!(res, RespValue::BulkString(Some(b"Hello Redis".to_vec())));

        // SETRANGE on nonexistent key with offset -> zero-padded
        let res = setrange_cmd
            .execute(vec![bulk("new"), bulk("5"), bulk("abc")])
            .await
            .unwrap();
        assert_eq!(res, RespValue::Integer(8));
    }

    // 19. test_getdel - GETDEL
    #[tokio::test]
    async fn test_getdel() {
        let store = DataStore::new();
        let set_cmd = SetCommand::new(store.clone());
        let get_cmd = GetCommand::new(store.clone());
        let getdel_cmd = GetDelCommand::new(store.clone());

        set_cmd.execute(vec![bulk("k"), bulk("val")]).await.unwrap();

        // GETDEL returns value and deletes it
        let res = getdel_cmd.execute(vec![bulk("k")]).await.unwrap();
        assert_eq!(res, RespValue::BulkString(Some(b"val".to_vec())));

        // Key should be gone
        let res = get_cmd.execute(vec![bulk("k")]).await.unwrap();
        assert_eq!(res, RespValue::BulkString(None));

        // GETDEL on nonexistent key -> nil
        let res = getdel_cmd.execute(vec![bulk("nokey")]).await.unwrap();
        assert_eq!(res, RespValue::BulkString(None));
    }

    // 20. test_getex_persist - GETEX with PERSIST
    #[tokio::test]
    async fn test_getex_persist() {
        let store = DataStore::new();
        let setex_cmd = SetExCommand::new(store.clone());
        let getex_cmd = GetExCommand::new(store.clone());

        // Set key with expiration
        setex_cmd
            .execute(vec![bulk("k"), bulk("100"), bulk("val")])
            .await
            .unwrap();

        // Verify expiration exists
        {
            let exps = store.expirations.read().await;
            assert!(exps.contains_key(b"k".as_slice()));
        }

        // GETEX k PERSIST -> returns value and removes expiration
        let res = getex_cmd
            .execute(vec![bulk("k"), bulk("PERSIST")])
            .await
            .unwrap();
        assert_eq!(res, RespValue::BulkString(Some(b"val".to_vec())));

        // Expiration should be removed
        let exps = store.expirations.read().await;
        assert!(!exps.contains_key(b"k".as_slice()));
    }

    // 21. test_wrong_args - error handling for wrong argument counts
    #[tokio::test]
    async fn test_wrong_args() {
        let store = DataStore::new();

        // SET with too few args
        let res = SetCommand::new(store.clone())
            .execute(vec![])
            .await
            .unwrap();
        assert!(matches!(res, RespValue::Error(_)));

        let res = SetCommand::new(store.clone())
            .execute(vec![bulk("k")])
            .await
            .unwrap();
        assert!(matches!(res, RespValue::Error(_)));

        // GET with wrong arg count
        let res = GetCommand::new(store.clone())
            .execute(vec![])
            .await
            .unwrap();
        assert!(matches!(res, RespValue::Error(_)));

        let res = GetCommand::new(store.clone())
            .execute(vec![bulk("a"), bulk("b")])
            .await
            .unwrap();
        assert!(matches!(res, RespValue::Error(_)));

        // DEL with no args
        let res = DelCommand::new(store.clone())
            .execute(vec![])
            .await
            .unwrap();
        assert!(matches!(res, RespValue::Error(_)));

        // EXISTS with no args
        let res = ExistsCommand::new(store.clone())
            .execute(vec![])
            .await
            .unwrap();
        assert!(matches!(res, RespValue::Error(_)));

        // APPEND with wrong args
        let res = AppendCommand::new(store.clone())
            .execute(vec![bulk("k")])
            .await
            .unwrap();
        assert!(matches!(res, RespValue::Error(_)));

        // STRLEN with wrong args
        let res = StrlenCommand::new(store.clone())
            .execute(vec![])
            .await
            .unwrap();
        assert!(matches!(res, RespValue::Error(_)));

        // INCR with wrong args
        let res = IncrCommand::new(store.clone())
            .execute(vec![])
            .await
            .unwrap();
        assert!(matches!(res, RespValue::Error(_)));

        // DECR with wrong args
        let res = DecrCommand::new(store.clone())
            .execute(vec![])
            .await
            .unwrap();
        assert!(matches!(res, RespValue::Error(_)));

        // INCRBY with wrong args
        let res = IncrByCommand::new(store.clone())
            .execute(vec![bulk("k")])
            .await
            .unwrap();
        assert!(matches!(res, RespValue::Error(_)));

        // DECRBY with wrong args
        let res = DecrByCommand::new(store.clone())
            .execute(vec![bulk("k")])
            .await
            .unwrap();
        assert!(matches!(res, RespValue::Error(_)));

        // INCRBYFLOAT with wrong args
        let res = IncrByFloatCommand::new(store.clone())
            .execute(vec![])
            .await
            .unwrap();
        assert!(matches!(res, RespValue::Error(_)));

        // MGET with no args
        let res = MGetCommand::new(store.clone())
            .execute(vec![])
            .await
            .unwrap();
        assert!(matches!(res, RespValue::Error(_)));

        // MSET with odd args
        let res = MSetCommand::new(store.clone())
            .execute(vec![bulk("k")])
            .await
            .unwrap();
        assert!(matches!(res, RespValue::Error(_)));

        // MSETNX with odd args
        let res = MSetNxCommand::new(store.clone())
            .execute(vec![bulk("k")])
            .await
            .unwrap();
        assert!(matches!(res, RespValue::Error(_)));

        // SETNX with wrong args
        let res = SetNxCommand::new(store.clone())
            .execute(vec![bulk("k")])
            .await
            .unwrap();
        assert!(matches!(res, RespValue::Error(_)));

        // SETEX with wrong args
        let res = SetExCommand::new(store.clone())
            .execute(vec![bulk("k")])
            .await
            .unwrap();
        assert!(matches!(res, RespValue::Error(_)));

        // PSETEX with wrong args
        let res = PSetExCommand::new(store.clone())
            .execute(vec![bulk("k")])
            .await
            .unwrap();
        assert!(matches!(res, RespValue::Error(_)));

        // GETRANGE with wrong args
        let res = GetRangeCommand::new(store.clone())
            .execute(vec![bulk("k")])
            .await
            .unwrap();
        assert!(matches!(res, RespValue::Error(_)));

        // SETRANGE with wrong args
        let res = SetRangeCommand::new(store.clone())
            .execute(vec![bulk("k")])
            .await
            .unwrap();
        assert!(matches!(res, RespValue::Error(_)));

        // GETDEL with wrong args
        let res = GetDelCommand::new(store.clone())
            .execute(vec![])
            .await
            .unwrap();
        assert!(matches!(res, RespValue::Error(_)));

        // GETEX with no args
        let res = GetExCommand::new(store.clone())
            .execute(vec![])
            .await
            .unwrap();
        assert!(matches!(res, RespValue::Error(_)));
    }

    fn raw(b: &[u8]) -> RespValue {
        RespValue::BulkString(Some(b.to_vec()))
    }

    fn err(msg: &str) -> RespValue {
        RespValue::Error(msg.to_string())
    }

    #[tokio::test]
    async fn test_binary_safe_set_get() {
        let store = DataStore::new();
        let set_cmd = SetCommand::new(store.clone());
        let get_cmd = GetCommand::new(store.clone());
        let mget_cmd = MGetCommand::new(store.clone());
        let strlen_cmd = StrlenCommand::new(store.clone());

        set_cmd
            .execute(vec![raw(b"\xff\x00key"), raw(b"\xff\xfe")])
            .await
            .unwrap();
        let res = get_cmd.execute(vec![raw(b"\xff\x00key")]).await.unwrap();
        assert_eq!(res, raw(b"\xff\xfe"));
        let res = strlen_cmd.execute(vec![raw(b"\xff\x00key")]).await.unwrap();
        assert_eq!(res, RespValue::Integer(2));
        let res = mget_cmd
            .execute(vec![raw(b"\xff\x00key"), raw(b"\xfe\x00key")])
            .await
            .unwrap();
        assert_eq!(
            res,
            RespValue::Array(Some(vec![raw(b"\xff\xfe"), RespValue::BulkString(None)]))
        );
    }

    #[tokio::test]
    async fn test_binary_append_getrange_setrange() {
        let store = DataStore::new();
        let append_cmd = AppendCommand::new(store.clone());
        let getrange_cmd = GetRangeCommand::new(store.clone());
        let setrange_cmd = SetRangeCommand::new(store.clone());
        let get_cmd = GetCommand::new(store.clone());

        append_cmd
            .execute(vec![bulk("k"), raw(b"\xe4\xbd\xa0")])
            .await
            .unwrap();
        let res = append_cmd
            .execute(vec![bulk("k"), raw(b"\xff")])
            .await
            .unwrap();
        assert_eq!(res, RespValue::Integer(4));

        // Byte offsets, even in the middle of a multi-byte sequence
        let res = getrange_cmd
            .execute(vec![bulk("k"), bulk("1"), bulk("-1")])
            .await
            .unwrap();
        assert_eq!(res, raw(b"\xbd\xa0\xff"));

        let res = setrange_cmd
            .execute(vec![bulk("k"), bulk("1"), raw(b"\x00\xfe")])
            .await
            .unwrap();
        assert_eq!(res, RespValue::Integer(4));
        let res = get_cmd.execute(vec![bulk("k")]).await.unwrap();
        assert_eq!(res, raw(b"\xe4\x00\xfe\xff"));
    }

    #[tokio::test]
    async fn test_setrange_limits() {
        let store = DataStore::new();
        let setrange_cmd = SetRangeCommand::new(store.clone());

        let res = setrange_cmd
            .execute(vec![bulk("k"), bulk("-1"), bulk("x")])
            .await
            .unwrap();
        assert_eq!(res, err("ERR offset is out of range"));

        let res = setrange_cmd
            .execute(vec![bulk("k"), bulk("536870912"), bulk("x")])
            .await
            .unwrap();
        assert_eq!(
            res,
            err("ERR string exceeds maximum allowed size (proto-max-bulk-len)")
        );

        let res = setrange_cmd
            .execute(vec![bulk("k"), bulk("abc"), bulk("x")])
            .await
            .unwrap();
        assert_eq!(res, err("ERR value is not an integer or out of range"));

        // Empty value does not create the key
        let res = setrange_cmd
            .execute(vec![bulk("k"), bulk("100"), bulk("")])
            .await
            .unwrap();
        assert_eq!(res, RespValue::Integer(0));
        assert!(store.strings.read().await.is_empty());
    }

    #[tokio::test]
    async fn test_incr_decr_overflow() {
        let store = DataStore::new();
        let set_cmd = SetCommand::new(store.clone());
        let get_cmd = GetCommand::new(store.clone());
        let overflow = err("ERR increment or decrement would overflow");

        set_cmd
            .execute(vec![bulk("max"), bulk(&i64::MAX.to_string())])
            .await
            .unwrap();
        let res = IncrCommand::new(store.clone())
            .execute(vec![bulk("max")])
            .await
            .unwrap();
        assert_eq!(res, overflow);
        let res = IncrByCommand::new(store.clone())
            .execute(vec![bulk("max"), bulk("1")])
            .await
            .unwrap();
        assert_eq!(res, overflow);
        let res = get_cmd.execute(vec![bulk("max")]).await.unwrap();
        assert_eq!(res, bulk(&i64::MAX.to_string()));

        set_cmd
            .execute(vec![bulk("min"), bulk(&i64::MIN.to_string())])
            .await
            .unwrap();
        let res = DecrCommand::new(store.clone())
            .execute(vec![bulk("min")])
            .await
            .unwrap();
        assert_eq!(res, overflow);
        let res = DecrByCommand::new(store.clone())
            .execute(vec![bulk("min"), bulk("1")])
            .await
            .unwrap();
        assert_eq!(res, overflow);

        let res = DecrByCommand::new(store.clone())
            .execute(vec![bulk("zero"), bulk(&i64::MIN.to_string())])
            .await
            .unwrap();
        assert_eq!(res, err("ERR decrement would overflow"));

        set_cmd
            .execute(vec![bulk("bin"), raw(b"1\xff")])
            .await
            .unwrap();
        let res = IncrCommand::new(store.clone())
            .execute(vec![bulk("bin")])
            .await
            .unwrap();
        assert_eq!(res, err("ERR value is not an integer or out of range"));
    }

    #[tokio::test]
    async fn test_incrbyfloat_not_finite() {
        let store = DataStore::new();
        let set_cmd = SetCommand::new(store.clone());
        let incrbyfloat_cmd = IncrByFloatCommand::new(store.clone());
        let not_finite = err("ERR increment would produce NaN or Infinity");

        let res = incrbyfloat_cmd
            .execute(vec![bulk("k"), bulk("inf")])
            .await
            .unwrap();
        assert_eq!(res, not_finite);
        assert!(store.strings.read().await.is_empty());

        set_cmd
            .execute(vec![bulk("k"), bulk("1.7e308")])
            .await
            .unwrap();
        let res = incrbyfloat_cmd
            .execute(vec![bulk("k"), bulk("1.7e308")])
            .await
            .unwrap();
        assert_eq!(res, not_finite);

        let res = incrbyfloat_cmd
            .execute(vec![bulk("k"), bulk("nan")])
            .await
            .unwrap();
        assert_eq!(res, err("ERR value is not a valid float"));
    }

    #[tokio::test]
    async fn test_expire_overflow() {
        let store = DataStore::new();
        let huge = u64::MAX.to_string();

        let res = SetCommand::new(store.clone())
            .execute(vec![bulk("k"), bulk("v"), bulk("EX"), bulk(&huge)])
            .await
            .unwrap();
        assert_eq!(res, err("ERR invalid expire time in 'set' command"));
        assert!(store.strings.read().await.is_empty());

        let res = SetExCommand::new(store.clone())
            .execute(vec![bulk("k"), bulk(&huge), bulk("v")])
            .await
            .unwrap();
        assert_eq!(res, err("ERR invalid expire time in 'setex' command"));
        assert!(store.strings.read().await.is_empty());

        SetCommand::new(store.clone())
            .execute(vec![bulk("k"), bulk("v")])
            .await
            .unwrap();
        let getex_cmd = GetExCommand::new(store.clone());
        for flag in ["EX", "EXAT"] {
            let res = getex_cmd
                .execute(vec![bulk("k"), bulk(flag), bulk(&huge)])
                .await
                .unwrap();
            assert_eq!(res, err("ERR invalid expire time in 'getex' command"));
        }
        assert!(store.expirations.read().await.is_empty());
    }

    #[tokio::test]
    async fn test_set_family_replaces_other_types() {
        use std::collections::HashSet;
        let store = DataStore::new();
        let set_member = || HashSet::from([b"m".to_vec()]);
        store.sets.write().await.insert(b"k".to_vec(), set_member());

        let set = SetCommand::new(store.clone());
        assert_eq!(
            set.execute(vec![bulk("k"), bulk("v"), bulk("NX")])
                .await
                .unwrap(),
            RespValue::BulkString(None)
        );
        assert_eq!(
            set.execute(vec![bulk("k"), bulk("v"), bulk("GET")])
                .await
                .unwrap(),
            err(WRONGTYPE)
        );
        assert!(store.sets.read().await.contains_key(b"k".as_slice()));

        assert_eq!(
            set.execute(vec![bulk("k"), bulk("v"), bulk("XX")])
                .await
                .unwrap(),
            RespValue::SimpleString("OK".to_string())
        );
        assert!(store.sets.read().await.is_empty());
        assert_eq!(store.key_type(b"k").await, Some(KeyType::String));

        store
            .lists
            .write()
            .await
            .insert(b"l".to_vec(), vec![b"a".to_vec()].into());
        let setnx = SetNxCommand::new(store.clone());
        assert_eq!(
            setnx.execute(vec![bulk("l"), bulk("v")]).await.unwrap(),
            RespValue::Integer(0)
        );
        let msetnx = MSetNxCommand::new(store.clone());
        assert_eq!(
            msetnx
                .execute(vec![bulk("new"), bulk("1"), bulk("l"), bulk("2")])
                .await
                .unwrap(),
            RespValue::Integer(0)
        );
        assert!(!store.strings.read().await.contains_key(b"new".as_slice()));

        let setex = SetExCommand::new(store.clone());
        setex
            .execute(vec![bulk("l"), bulk("100"), bulk("v")])
            .await
            .unwrap();
        assert_eq!(store.key_type(b"l").await, Some(KeyType::String));
        assert!(store.lists.read().await.is_empty());
    }

    #[tokio::test]
    async fn test_mset_replaces_types_and_clears_ttl() {
        let store = DataStore::new();
        store
            .lists
            .write()
            .await
            .insert(b"a".to_vec(), vec![b"x".to_vec()].into());
        store
            .strings
            .write()
            .await
            .insert(b"b".to_vec(), b"old".to_vec());
        store
            .expirations
            .write()
            .await
            .insert(b"b".to_vec(), Instant::now() + Duration::from_secs(60));

        let mset = MSetCommand::new(store.clone());
        mset.execute(vec![bulk("a"), bulk("1"), bulk("b"), bulk("2")])
            .await
            .unwrap();
        assert!(store.lists.read().await.is_empty());
        assert!(store.expirations.read().await.is_empty());
        assert_eq!(
            store.strings.read().await.get(b"a".as_slice()),
            Some(&b"1".to_vec())
        );

        let res = mset
            .execute(vec![bulk("c"), bulk("1"), bulk("d"), RespValue::Integer(1)])
            .await
            .unwrap();
        assert!(matches!(res, RespValue::Error(_)));
        assert!(!store.strings.read().await.contains_key(b"c".as_slice()));
    }
}
