use crate::commands::{arg_bytes, arg_str, bulk, glob_match, parse_i64, CommandHandler};
use crate::resp::RespValue;
use crate::storage::DataStore;
use crate::Result;
use async_trait::async_trait;
use std::collections::{HashMap, HashSet};

fn count_to_usize(n: u64) -> usize {
    usize::try_from(n).unwrap_or(usize::MAX)
}

fn bulk_members<I: IntoIterator<Item = Vec<u8>>>(members: I) -> RespValue {
    RespValue::Array(Some(members.into_iter().map(bulk).collect()))
}

// ─── SADD ───────────────────────────────────────────────────────────────────

#[derive(Clone)]
pub struct SAddCommand {
    store: DataStore,
}

impl SAddCommand {
    pub fn new(store: DataStore) -> Self {
        SAddCommand { store }
    }
}

#[async_trait]
impl CommandHandler for SAddCommand {
    async fn execute(&self, args: Vec<RespValue>) -> Result<RespValue> {
        if args.len() < 2 {
            return Ok(RespValue::Error(
                "ERR wrong number of arguments for 'sadd' command".to_string(),
            ));
        }

        let key = match arg_bytes(&args[0]) {
            Some(k) => k,
            None => return Ok(RespValue::Error("ERR invalid key".to_string())),
        };

        let mut members = Vec::with_capacity(args.len() - 1);
        for arg in args.iter().skip(1) {
            match arg_bytes(arg) {
                Some(m) => members.push(m),
                None => return Ok(RespValue::Error("ERR invalid member".to_string())),
            }
        }

        let mut store = self.store.sets.write().await;
        let set = store.entry(key).or_default();
        let mut added = 0;
        for member in members {
            if set.insert(member) {
                added += 1;
            }
        }

        Ok(RespValue::Integer(added))
    }
}

// ─── SMEMBERS ───────────────────────────────────────────────────────────────

#[derive(Clone)]
pub struct SMembersCommand {
    store: DataStore,
}

impl SMembersCommand {
    pub fn new(store: DataStore) -> Self {
        SMembersCommand { store }
    }
}

#[async_trait]
impl CommandHandler for SMembersCommand {
    async fn execute(&self, args: Vec<RespValue>) -> Result<RespValue> {
        if args.len() != 1 {
            return Ok(RespValue::Error(
                "ERR wrong number of arguments for 'smembers' command".to_string(),
            ));
        }

        let key = match arg_bytes(&args[0]) {
            Some(k) => k,
            None => return Ok(RespValue::Error("ERR invalid key".to_string())),
        };

        let store = self.store.sets.read().await;

        match store.get(&key) {
            Some(set) => Ok(bulk_members(set.iter().cloned())),
            None => Ok(RespValue::Array(Some(vec![]))),
        }
    }
}

// ─── SISMEMBER ──────────────────────────────────────────────────────────────

#[derive(Clone)]
pub struct SIsMemberCommand {
    store: DataStore,
}

impl SIsMemberCommand {
    pub fn new(store: DataStore) -> Self {
        SIsMemberCommand { store }
    }
}

#[async_trait]
impl CommandHandler for SIsMemberCommand {
    async fn execute(&self, args: Vec<RespValue>) -> Result<RespValue> {
        if args.len() != 2 {
            return Ok(RespValue::Error(
                "ERR wrong number of arguments for 'sismember' command".to_string(),
            ));
        }

        let key = match arg_bytes(&args[0]) {
            Some(k) => k,
            None => return Ok(RespValue::Error("ERR invalid key".to_string())),
        };

        let member = match arg_bytes(&args[1]) {
            Some(m) => m,
            None => return Ok(RespValue::Error("ERR invalid member".to_string())),
        };

        let store = self.store.sets.read().await;

        match store.get(&key) {
            Some(set) => Ok(RespValue::Integer(if set.contains(&member) {
                1
            } else {
                0
            })),
            None => Ok(RespValue::Integer(0)),
        }
    }
}

// ─── SCARD ──────────────────────────────────────────────────────────────────

#[derive(Clone)]
pub struct SCardCommand {
    store: DataStore,
}

impl SCardCommand {
    pub fn new(store: DataStore) -> Self {
        SCardCommand { store }
    }
}

#[async_trait]
impl CommandHandler for SCardCommand {
    async fn execute(&self, args: Vec<RespValue>) -> Result<RespValue> {
        if args.len() != 1 {
            return Ok(RespValue::Error(
                "ERR wrong number of arguments for 'scard' command".to_string(),
            ));
        }

        let key = match arg_bytes(&args[0]) {
            Some(k) => k,
            None => return Ok(RespValue::Error("ERR invalid key".to_string())),
        };

        let store = self.store.sets.read().await;

        match store.get(&key) {
            Some(set) => Ok(RespValue::Integer(set.len() as i64)),
            None => Ok(RespValue::Integer(0)),
        }
    }
}

// ─── SREM ───────────────────────────────────────────────────────────────────

#[derive(Clone)]
pub struct SRemCommand {
    store: DataStore,
}

impl SRemCommand {
    pub fn new(store: DataStore) -> Self {
        SRemCommand { store }
    }
}

#[async_trait]
impl CommandHandler for SRemCommand {
    async fn execute(&self, args: Vec<RespValue>) -> Result<RespValue> {
        if args.len() < 2 {
            return Ok(RespValue::Error(
                "ERR wrong number of arguments for 'srem' command".to_string(),
            ));
        }

        let key = match arg_bytes(&args[0]) {
            Some(k) => k,
            None => return Ok(RespValue::Error("ERR invalid key".to_string())),
        };

        let mut members = Vec::with_capacity(args.len() - 1);
        for arg in args.iter().skip(1) {
            match arg_bytes(arg) {
                Some(m) => members.push(m),
                None => return Ok(RespValue::Error("ERR invalid member".to_string())),
            }
        }

        let mut store = self.store.sets.write().await;

        match store.get_mut(&key) {
            Some(set) => {
                let mut removed = 0;
                for member in &members {
                    if set.remove(member) {
                        removed += 1;
                    }
                }
                if set.is_empty() {
                    store.remove(&key);
                }
                Ok(RespValue::Integer(removed))
            }
            None => Ok(RespValue::Integer(0)),
        }
    }
}

// ─── SPOP ───────────────────────────────────────────────────────────────────

#[derive(Clone)]
pub struct SPopCommand {
    store: DataStore,
}

impl SPopCommand {
    pub fn new(store: DataStore) -> Self {
        SPopCommand { store }
    }
}

#[async_trait]
impl CommandHandler for SPopCommand {
    async fn execute(&self, args: Vec<RespValue>) -> Result<RespValue> {
        if args.is_empty() || args.len() > 2 {
            return Ok(RespValue::Error(
                "ERR wrong number of arguments for 'spop' command".to_string(),
            ));
        }

        let key = match arg_bytes(&args[0]) {
            Some(k) => k,
            None => return Ok(RespValue::Error("ERR invalid key".to_string())),
        };

        let count = if args.len() == 2 {
            match &args[1] {
                RespValue::BulkString(Some(bytes)) => match parse_i64(bytes) {
                    Some(n) if n >= 0 => Some(count_to_usize(n.unsigned_abs())),
                    _ => {
                        return Ok(RespValue::Error(
                            "ERR value is not an integer or out of range".to_string(),
                        ))
                    }
                },
                _ => return Ok(RespValue::Error("ERR invalid count".to_string())),
            }
        } else {
            None
        };

        let mut store = self.store.sets.write().await;

        let set = match store.get_mut(&key) {
            Some(s) if !s.is_empty() => s,
            _ => {
                return if count.is_some() {
                    Ok(RespValue::Array(Some(vec![])))
                } else {
                    Ok(RespValue::BulkString(None))
                };
            }
        };

        use rand::seq::SliceRandom;
        let mut rng = rand::thread_rng();

        let popped: Vec<Vec<u8>> = match count {
            Some(n) => {
                let mut members: Vec<Vec<u8>> = set.iter().cloned().collect();
                members.shuffle(&mut rng);
                members.truncate(n);
                members
            }
            None => {
                let members: Vec<&Vec<u8>> = set.iter().collect();
                let chosen = (*members.choose(&mut rng).unwrap()).clone();
                vec![chosen]
            }
        };
        for m in &popped {
            set.remove(m);
        }
        if set.is_empty() {
            store.remove(&key);
        }

        match count {
            Some(_) => Ok(bulk_members(popped)),
            None => Ok(popped
                .into_iter()
                .next()
                .map_or(RespValue::BulkString(None), bulk)),
        }
    }
}

// ─── SRANDMEMBER ────────────────────────────────────────────────────────────

#[derive(Clone)]
pub struct SRandMemberCommand {
    store: DataStore,
}

impl SRandMemberCommand {
    pub fn new(store: DataStore) -> Self {
        SRandMemberCommand { store }
    }
}

#[async_trait]
impl CommandHandler for SRandMemberCommand {
    async fn execute(&self, args: Vec<RespValue>) -> Result<RespValue> {
        if args.is_empty() || args.len() > 2 {
            return Ok(RespValue::Error(
                "ERR wrong number of arguments for 'srandmember' command".to_string(),
            ));
        }

        let key = match arg_bytes(&args[0]) {
            Some(k) => k,
            None => return Ok(RespValue::Error("ERR invalid key".to_string())),
        };

        let count = if args.len() == 2 {
            match &args[1] {
                RespValue::BulkString(Some(bytes)) => match parse_i64(bytes) {
                    Some(i64::MIN) => {
                        return Ok(RespValue::Error("ERR value is out of range".to_string()))
                    }
                    Some(n) => Some(n),
                    None => {
                        return Ok(RespValue::Error(
                            "ERR value is not an integer or out of range".to_string(),
                        ))
                    }
                },
                _ => return Ok(RespValue::Error("ERR invalid count".to_string())),
            }
        } else {
            None
        };

        let store = self.store.sets.read().await;

        let set = match store.get(&key) {
            Some(s) if !s.is_empty() => s,
            _ => {
                return if count.is_some() {
                    Ok(RespValue::Array(Some(vec![])))
                } else {
                    Ok(RespValue::BulkString(None))
                };
            }
        };

        use rand::seq::SliceRandom;
        let mut rng = rand::thread_rng();
        let mut members: Vec<&Vec<u8>> = set.iter().collect();

        match count {
            Some(n) if n < 0 => {
                // Negative count: allow duplicates, return abs(n) elements
                let abs_n = count_to_usize(n.unsigned_abs());
                let mut result = Vec::new();
                for _ in 0..abs_n {
                    let chosen = *members.choose(&mut rng).unwrap();
                    result.push(bulk(chosen.clone()));
                }
                Ok(RespValue::Array(Some(result)))
            }
            Some(n) => {
                // Positive count: unique elements, up to set size
                let take = count_to_usize(n.unsigned_abs()).min(members.len());
                members.shuffle(&mut rng);
                Ok(bulk_members(members[..take].iter().map(|m| (*m).clone())))
            }
            None => {
                let chosen = *members.choose(&mut rng).unwrap();
                Ok(bulk(chosen.clone()))
            }
        }
    }
}

// ─── SMOVE ──────────────────────────────────────────────────────────────────

#[derive(Clone)]
pub struct SMoveCommand {
    store: DataStore,
}

impl SMoveCommand {
    pub fn new(store: DataStore) -> Self {
        SMoveCommand { store }
    }
}

#[async_trait]
impl CommandHandler for SMoveCommand {
    async fn execute(&self, args: Vec<RespValue>) -> Result<RespValue> {
        if args.len() != 3 {
            return Ok(RespValue::Error(
                "ERR wrong number of arguments for 'smove' command".to_string(),
            ));
        }

        let source = match arg_bytes(&args[0]) {
            Some(k) => k,
            None => return Ok(RespValue::Error("ERR invalid source key".to_string())),
        };

        let dest = match arg_bytes(&args[1]) {
            Some(k) => k,
            None => return Ok(RespValue::Error("ERR invalid destination key".to_string())),
        };

        let member = match arg_bytes(&args[2]) {
            Some(m) => m,
            None => return Ok(RespValue::Error("ERR invalid member".to_string())),
        };

        let mut store = self.store.sets.write().await;

        // Check if source set exists and contains the member
        let removed = match store.get_mut(&source) {
            Some(src_set) => {
                if src_set.remove(&member) {
                    if src_set.is_empty() {
                        store.remove(&source);
                    }
                    true
                } else {
                    false
                }
            }
            None => false,
        };

        if removed {
            store.entry(dest).or_default().insert(member);
            Ok(RespValue::Integer(1))
        } else {
            Ok(RespValue::Integer(0))
        }
    }
}

fn collect_keys(args: &[RespValue]) -> Option<Vec<Vec<u8>>> {
    args.iter().map(arg_bytes).collect()
}

fn intersect(sets: &HashMap<Vec<u8>, HashSet<Vec<u8>>>, keys: &[Vec<u8>]) -> HashSet<Vec<u8>> {
    let empty_set = HashSet::new();
    let mut result: Option<HashSet<Vec<u8>>> = None;
    for key in keys {
        let set = sets.get(key).unwrap_or(&empty_set);
        result = Some(match result {
            Some(acc) => acc.intersection(set).cloned().collect(),
            None => set.clone(),
        });
        if result.as_ref().is_some_and(|r| r.is_empty()) {
            break;
        }
    }
    result.unwrap_or_default()
}

fn union(sets: &HashMap<Vec<u8>, HashSet<Vec<u8>>>, keys: &[Vec<u8>]) -> HashSet<Vec<u8>> {
    let mut result = HashSet::new();
    for set in keys.iter().filter_map(|k| sets.get(k)) {
        result.extend(set.iter().cloned());
    }
    result
}

fn difference(sets: &HashMap<Vec<u8>, HashSet<Vec<u8>>>, keys: &[Vec<u8>]) -> HashSet<Vec<u8>> {
    let mut result = sets.get(&keys[0]).cloned().unwrap_or_default();
    for set in keys.iter().skip(1).filter_map(|k| sets.get(k)) {
        if result.is_empty() {
            break;
        }
        result.retain(|m| !set.contains(m));
    }
    result
}

// ─── SINTER ─────────────────────────────────────────────────────────────────

#[derive(Clone)]
pub struct SInterCommand {
    store: DataStore,
}

impl SInterCommand {
    pub fn new(store: DataStore) -> Self {
        SInterCommand { store }
    }
}

#[async_trait]
impl CommandHandler for SInterCommand {
    async fn execute(&self, args: Vec<RespValue>) -> Result<RespValue> {
        if args.is_empty() {
            return Ok(RespValue::Error(
                "ERR wrong number of arguments for 'sinter' command".to_string(),
            ));
        }

        let keys = match collect_keys(&args) {
            Some(k) => k,
            None => return Ok(RespValue::Error("ERR invalid key".to_string())),
        };

        let store = self.store.sets.read().await;
        Ok(bulk_members(intersect(&store, &keys)))
    }
}

// ─── SUNION ─────────────────────────────────────────────────────────────────

#[derive(Clone)]
pub struct SUnionCommand {
    store: DataStore,
}

impl SUnionCommand {
    pub fn new(store: DataStore) -> Self {
        SUnionCommand { store }
    }
}

#[async_trait]
impl CommandHandler for SUnionCommand {
    async fn execute(&self, args: Vec<RespValue>) -> Result<RespValue> {
        if args.is_empty() {
            return Ok(RespValue::Error(
                "ERR wrong number of arguments for 'sunion' command".to_string(),
            ));
        }

        let keys = match collect_keys(&args) {
            Some(k) => k,
            None => return Ok(RespValue::Error("ERR invalid key".to_string())),
        };

        let store = self.store.sets.read().await;
        Ok(bulk_members(union(&store, &keys)))
    }
}

// ─── SDIFF ──────────────────────────────────────────────────────────────────

#[derive(Clone)]
pub struct SDiffCommand {
    store: DataStore,
}

impl SDiffCommand {
    pub fn new(store: DataStore) -> Self {
        SDiffCommand { store }
    }
}

#[async_trait]
impl CommandHandler for SDiffCommand {
    async fn execute(&self, args: Vec<RespValue>) -> Result<RespValue> {
        if args.is_empty() {
            return Ok(RespValue::Error(
                "ERR wrong number of arguments for 'sdiff' command".to_string(),
            ));
        }

        let keys = match collect_keys(&args) {
            Some(k) => k,
            None => return Ok(RespValue::Error("ERR invalid key".to_string())),
        };

        let store = self.store.sets.read().await;
        Ok(bulk_members(difference(&store, &keys)))
    }
}

type SetOp = fn(&HashMap<Vec<u8>, HashSet<Vec<u8>>>, &[Vec<u8>]) -> HashSet<Vec<u8>>;

async fn store_set_op(store: &DataStore, args: &[RespValue], op: SetOp) -> RespValue {
    let dest = match arg_bytes(&args[0]) {
        Some(k) => k,
        None => return RespValue::Error("ERR invalid destination key".to_string()),
    };

    let keys = match collect_keys(&args[1..]) {
        Some(k) => k,
        None => return RespValue::Error("ERR invalid key".to_string()),
    };

    let mut sets = store.sets.write().await;
    let result = op(&sets, &keys);
    let count = result.len() as i64;

    if result.is_empty() {
        sets.remove(&dest);
    } else {
        sets.insert(dest, result);
    }

    RespValue::Integer(count)
}

// ─── SINTERSTORE ────────────────────────────────────────────────────────────

#[derive(Clone)]
pub struct SInterStoreCommand {
    store: DataStore,
}

impl SInterStoreCommand {
    pub fn new(store: DataStore) -> Self {
        SInterStoreCommand { store }
    }
}

#[async_trait]
impl CommandHandler for SInterStoreCommand {
    async fn execute(&self, args: Vec<RespValue>) -> Result<RespValue> {
        if args.len() < 2 {
            return Ok(RespValue::Error(
                "ERR wrong number of arguments for 'sinterstore' command".to_string(),
            ));
        }

        Ok(store_set_op(&self.store, &args, intersect).await)
    }
}

// ─── SUNIONSTORE ────────────────────────────────────────────────────────────

#[derive(Clone)]
pub struct SUnionStoreCommand {
    store: DataStore,
}

impl SUnionStoreCommand {
    pub fn new(store: DataStore) -> Self {
        SUnionStoreCommand { store }
    }
}

#[async_trait]
impl CommandHandler for SUnionStoreCommand {
    async fn execute(&self, args: Vec<RespValue>) -> Result<RespValue> {
        if args.len() < 2 {
            return Ok(RespValue::Error(
                "ERR wrong number of arguments for 'sunionstore' command".to_string(),
            ));
        }

        Ok(store_set_op(&self.store, &args, union).await)
    }
}

// ─── SDIFFSTORE ─────────────────────────────────────────────────────────────

#[derive(Clone)]
pub struct SDiffStoreCommand {
    store: DataStore,
}

impl SDiffStoreCommand {
    pub fn new(store: DataStore) -> Self {
        SDiffStoreCommand { store }
    }
}

#[async_trait]
impl CommandHandler for SDiffStoreCommand {
    async fn execute(&self, args: Vec<RespValue>) -> Result<RespValue> {
        if args.len() < 2 {
            return Ok(RespValue::Error(
                "ERR wrong number of arguments for 'sdiffstore' command".to_string(),
            ));
        }

        Ok(store_set_op(&self.store, &args, difference).await)
    }
}

// ─── SSCAN ──────────────────────────────────────────────────────────────────

#[derive(Clone)]
pub struct SScanCommand {
    store: DataStore,
}

impl SScanCommand {
    pub fn new(store: DataStore) -> Self {
        SScanCommand { store }
    }
}

#[async_trait]
impl CommandHandler for SScanCommand {
    async fn execute(&self, args: Vec<RespValue>) -> Result<RespValue> {
        // SSCAN key cursor [MATCH pattern] [COUNT count]
        if args.len() < 2 {
            return Ok(RespValue::Error(
                "ERR wrong number of arguments for 'sscan' command".to_string(),
            ));
        }

        let key = match arg_bytes(&args[0]) {
            Some(k) => k,
            None => return Ok(RespValue::Error("ERR invalid key".to_string())),
        };

        let cursor = match arg_str(&args[1]) {
            Some(s) => match s.parse::<usize>() {
                Ok(c) => c,
                Err(_) => return Ok(RespValue::Error("ERR invalid cursor".to_string())),
            },
            None => return Ok(RespValue::Error("ERR invalid cursor".to_string())),
        };

        let mut pattern: Option<Vec<u8>> = None;
        let mut count: usize = 10;

        let mut i = 2;
        while i < args.len() {
            let opt = match arg_str(&args[i]) {
                Some(s) => s.to_uppercase(),
                None => return Ok(RespValue::Error("ERR syntax error".to_string())),
            };

            match opt.as_str() {
                "MATCH" => {
                    i += 1;
                    if i >= args.len() {
                        return Ok(RespValue::Error("ERR syntax error".to_string()));
                    }
                    pattern = arg_bytes(&args[i]);
                    if pattern.is_none() {
                        return Ok(RespValue::Error("ERR syntax error".to_string()));
                    }
                }
                "COUNT" => {
                    i += 1;
                    if i >= args.len() {
                        return Ok(RespValue::Error("ERR syntax error".to_string()));
                    }
                    match arg_str(&args[i]) {
                        Some(s) => match s.parse::<usize>() {
                            Ok(c) if c > 0 => count = c,
                            _ => {
                                return Ok(RespValue::Error(
                                    "ERR value is not an integer or out of range".to_string(),
                                ))
                            }
                        },
                        None => {
                            return Ok(RespValue::Error(
                                "ERR value is not an integer or out of range".to_string(),
                            ))
                        }
                    }
                }
                _ => return Ok(RespValue::Error("ERR syntax error".to_string())),
            }
            i += 1;
        }

        let store = self.store.sets.read().await;

        let set = match store.get(&key) {
            Some(s) => s,
            None => {
                // Empty set: return cursor 0 and empty array
                let cursor_val = bulk(b"0".to_vec());
                let members = RespValue::Array(Some(vec![]));
                return Ok(RespValue::Array(Some(vec![cursor_val, members])));
            }
        };

        // Collect all members into a sorted vec for deterministic iteration,
        // filtered by pattern if provided
        let mut filtered: Vec<&Vec<u8>> = set
            .iter()
            .filter(|m| pattern.as_ref().is_none_or(|p| glob_match(p, m)))
            .collect();
        filtered.sort();

        let total = filtered.len();

        if total == 0 || cursor >= total {
            let cursor_val = bulk(b"0".to_vec());
            let members = RespValue::Array(Some(vec![]));
            return Ok(RespValue::Array(Some(vec![cursor_val, members])));
        }

        let end = cursor.saturating_add(count).min(total);
        let batch = bulk_members(filtered[cursor..end].iter().map(|m| (*m).clone()));

        let next_cursor = if end >= total { 0 } else { end };
        let cursor_val = bulk(next_cursor.to_string().into_bytes());

        Ok(RespValue::Array(Some(vec![cursor_val, batch])))
    }
}

// ─── SMISMEMBER ─────────────────────────────────────────────────────────────

#[derive(Clone)]
pub struct SMisMemberCommand {
    store: DataStore,
}

impl SMisMemberCommand {
    pub fn new(store: DataStore) -> Self {
        SMisMemberCommand { store }
    }
}

#[async_trait]
impl CommandHandler for SMisMemberCommand {
    async fn execute(&self, args: Vec<RespValue>) -> Result<RespValue> {
        if args.len() < 2 {
            return Ok(RespValue::Error(
                "ERR wrong number of arguments for 'smismember' command".to_string(),
            ));
        }

        let key = match arg_bytes(&args[0]) {
            Some(k) => k,
            None => return Ok(RespValue::Error("ERR invalid key".to_string())),
        };

        let store = self.store.sets.read().await;
        let empty_set = HashSet::new();
        let set = store.get(&key).unwrap_or(&empty_set);

        let mut results = Vec::with_capacity(args.len() - 1);
        for arg in args.iter().skip(1) {
            match arg {
                RespValue::BulkString(Some(member)) => {
                    results.push(RespValue::Integer(if set.contains(member) { 1 } else { 0 }));
                }
                _ => return Ok(RespValue::Error("ERR invalid member".to_string())),
            }
        }

        Ok(RespValue::Array(Some(results)))
    }
}

// ─── SINTERCARD ─────────────────────────────────────────────────────────────

#[derive(Clone)]
pub struct SInterCardCommand {
    store: DataStore,
}

impl SInterCardCommand {
    pub fn new(store: DataStore) -> Self {
        SInterCardCommand { store }
    }
}

#[async_trait]
impl CommandHandler for SInterCardCommand {
    async fn execute(&self, args: Vec<RespValue>) -> Result<RespValue> {
        // SINTERCARD numkeys key [key ...] [LIMIT limit]
        if args.is_empty() {
            return Ok(RespValue::Error(
                "ERR wrong number of arguments for 'sintercard' command".to_string(),
            ));
        }

        let numkeys = match arg_str(&args[0]) {
            Some(s) => match s.parse::<usize>() {
                Ok(n) if n > 0 => n,
                _ => {
                    return Ok(RespValue::Error(
                        "ERR numkeys can't be non-positive value".to_string(),
                    ))
                }
            },
            None => {
                return Ok(RespValue::Error(
                    "ERR value is not an integer or out of range".to_string(),
                ))
            }
        };

        if numkeys > args.len() - 1 {
            return Ok(RespValue::Error(
                "ERR Number of keys can't be greater than number of args".to_string(),
            ));
        }

        let keys = match collect_keys(&args[1..1 + numkeys]) {
            Some(k) => k,
            None => return Ok(RespValue::Error("ERR invalid key".to_string())),
        };

        let mut limit: usize = 0; // 0 means no limit

        let mut i = 1 + numkeys;
        while i < args.len() {
            let opt = match arg_str(&args[i]) {
                Some(s) => s.to_uppercase(),
                None => return Ok(RespValue::Error("ERR syntax error".to_string())),
            };

            if opt == "LIMIT" {
                i += 1;
                if i >= args.len() {
                    return Ok(RespValue::Error("ERR syntax error".to_string()));
                }
                match arg_str(&args[i]) {
                    Some(s) => match s.parse::<usize>() {
                        Ok(l) => limit = l,
                        Err(_) => {
                            return Ok(RespValue::Error(
                                "ERR value is not an integer or out of range".to_string(),
                            ))
                        }
                    },
                    None => {
                        return Ok(RespValue::Error(
                            "ERR value is not an integer or out of range".to_string(),
                        ))
                    }
                }
            } else {
                return Ok(RespValue::Error("ERR syntax error".to_string()));
            }
            i += 1;
        }

        let store = self.store.sets.read().await;
        let count = intersect(&store, &keys).len();

        if limit > 0 && count > limit {
            Ok(RespValue::Integer(limit as i64))
        } else {
            Ok(RespValue::Integer(count as i64))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::commands::CommandHandler;

    fn bulk(s: &str) -> RespValue {
        RespValue::BulkString(Some(s.as_bytes().to_vec()))
    }

    /// Helper: extract strings from a RespValue::Array result and return them as a sorted Vec.
    fn extract_members(resp: &RespValue) -> Vec<String> {
        match resp {
            RespValue::Array(Some(arr)) => {
                let mut v: Vec<String> = arr
                    .iter()
                    .filter_map(|r| match r {
                        RespValue::BulkString(Some(bytes)) => {
                            Some(String::from_utf8_lossy(bytes).to_string())
                        }
                        _ => None,
                    })
                    .collect();
                v.sort();
                v
            }
            _ => panic!("expected Array, got {:?}", resp),
        }
    }

    // 1. SADD adds members, SMEMBERS returns them
    #[tokio::test]
    async fn test_sadd_smembers() {
        let store = DataStore::new();
        let sadd = SAddCommand::new(store.clone());
        let smembers = SMembersCommand::new(store.clone());

        // SADD myset a b c
        let result = sadd
            .execute(vec![bulk("myset"), bulk("a"), bulk("b"), bulk("c")])
            .await
            .unwrap();
        assert_eq!(result, RespValue::Integer(3));

        // SMEMBERS myset
        let result = smembers.execute(vec![bulk("myset")]).await.unwrap();
        let members = extract_members(&result);
        assert_eq!(members, vec!["a", "b", "c"]);
    }

    // 2. SADD returns count of newly added only (duplicates ignored)
    #[tokio::test]
    async fn test_sadd_duplicates() {
        let store = DataStore::new();
        let sadd = SAddCommand::new(store.clone());

        // Add a, b
        let result = sadd
            .execute(vec![bulk("myset"), bulk("a"), bulk("b")])
            .await
            .unwrap();
        assert_eq!(result, RespValue::Integer(2));

        // Add b, c -- b is duplicate
        let result = sadd
            .execute(vec![bulk("myset"), bulk("b"), bulk("c")])
            .await
            .unwrap();
        assert_eq!(result, RespValue::Integer(1));
    }

    // 3. SISMEMBER returns 1 for existing member, 0 for non-existing
    #[tokio::test]
    async fn test_sismember() {
        let store = DataStore::new();
        let sadd = SAddCommand::new(store.clone());
        let sismember = SIsMemberCommand::new(store.clone());

        sadd.execute(vec![bulk("myset"), bulk("a"), bulk("b")])
            .await
            .unwrap();

        let result = sismember
            .execute(vec![bulk("myset"), bulk("a")])
            .await
            .unwrap();
        assert_eq!(result, RespValue::Integer(1));

        let result = sismember
            .execute(vec![bulk("myset"), bulk("z")])
            .await
            .unwrap();
        assert_eq!(result, RespValue::Integer(0));

        // Non-existing key
        let result = sismember
            .execute(vec![bulk("nokey"), bulk("a")])
            .await
            .unwrap();
        assert_eq!(result, RespValue::Integer(0));
    }

    // 4. SMISMEMBER returns array of 1/0 for each member
    #[tokio::test]
    async fn test_smismember() {
        let store = DataStore::new();
        let sadd = SAddCommand::new(store.clone());
        let smismember = SMisMemberCommand::new(store.clone());

        sadd.execute(vec![bulk("myset"), bulk("a"), bulk("b"), bulk("c")])
            .await
            .unwrap();

        let result = smismember
            .execute(vec![bulk("myset"), bulk("a"), bulk("z"), bulk("b")])
            .await
            .unwrap();
        assert_eq!(
            result,
            RespValue::Array(Some(vec![
                RespValue::Integer(1),
                RespValue::Integer(0),
                RespValue::Integer(1),
            ]))
        );
    }

    // 5. SCARD returns set size
    #[tokio::test]
    async fn test_scard() {
        let store = DataStore::new();
        let sadd = SAddCommand::new(store.clone());
        let scard = SCardCommand::new(store.clone());

        // Empty / non-existing key
        let result = scard.execute(vec![bulk("myset")]).await.unwrap();
        assert_eq!(result, RespValue::Integer(0));

        sadd.execute(vec![bulk("myset"), bulk("a"), bulk("b"), bulk("c")])
            .await
            .unwrap();

        let result = scard.execute(vec![bulk("myset")]).await.unwrap();
        assert_eq!(result, RespValue::Integer(3));
    }

    // 6. SREM removes members
    #[tokio::test]
    async fn test_srem() {
        let store = DataStore::new();
        let sadd = SAddCommand::new(store.clone());
        let srem = SRemCommand::new(store.clone());
        let scard = SCardCommand::new(store.clone());

        sadd.execute(vec![bulk("myset"), bulk("a"), bulk("b"), bulk("c")])
            .await
            .unwrap();

        // Remove a and a non-existing member
        let result = srem
            .execute(vec![bulk("myset"), bulk("a"), bulk("z")])
            .await
            .unwrap();
        assert_eq!(result, RespValue::Integer(1));

        let result = scard.execute(vec![bulk("myset")]).await.unwrap();
        assert_eq!(result, RespValue::Integer(2));

        // Remove from non-existing key
        let result = srem.execute(vec![bulk("nokey"), bulk("x")]).await.unwrap();
        assert_eq!(result, RespValue::Integer(0));
    }

    // 7. SPOP removes and returns member(s)
    #[tokio::test]
    async fn test_spop() {
        let store = DataStore::new();
        let sadd = SAddCommand::new(store.clone());
        let spop = SPopCommand::new(store.clone());
        let scard = SCardCommand::new(store.clone());

        sadd.execute(vec![bulk("myset"), bulk("a"), bulk("b"), bulk("c")])
            .await
            .unwrap();

        // SPOP without count -- returns a single BulkString
        let result = spop.execute(vec![bulk("myset")]).await.unwrap();
        match &result {
            RespValue::BulkString(Some(_)) => {} // OK, random element
            other => panic!("expected BulkString, got {:?}", other),
        }

        let result = scard.execute(vec![bulk("myset")]).await.unwrap();
        assert_eq!(result, RespValue::Integer(2));

        // SPOP with count
        let result = spop.execute(vec![bulk("myset"), bulk("2")]).await.unwrap();
        match &result {
            RespValue::Array(Some(arr)) => assert_eq!(arr.len(), 2),
            other => panic!("expected Array, got {:?}", other),
        }

        let result = scard.execute(vec![bulk("myset")]).await.unwrap();
        assert_eq!(result, RespValue::Integer(0));

        // SPOP on non-existing key (no count) returns nil bulk string
        let result = spop.execute(vec![bulk("nokey")]).await.unwrap();
        assert_eq!(result, RespValue::BulkString(None));
    }

    // 8. SRANDMEMBER with positive count returns unique elements
    #[tokio::test]
    async fn test_srandmember_positive() {
        let store = DataStore::new();
        let sadd = SAddCommand::new(store.clone());
        let srandmember = SRandMemberCommand::new(store.clone());

        sadd.execute(vec![
            bulk("myset"),
            bulk("a"),
            bulk("b"),
            bulk("c"),
            bulk("d"),
            bulk("e"),
        ])
        .await
        .unwrap();

        // Positive count less than set size -- returns that many unique elements
        let result = srandmember
            .execute(vec![bulk("myset"), bulk("3")])
            .await
            .unwrap();
        match &result {
            RespValue::Array(Some(arr)) => {
                assert_eq!(arr.len(), 3);
                // All should be unique
                let members = extract_members(&result);
                let unique: HashSet<String> = members.into_iter().collect();
                assert_eq!(unique.len(), 3);
            }
            other => panic!("expected Array, got {:?}", other),
        }

        // Positive count greater than set size -- returns all elements
        let result = srandmember
            .execute(vec![bulk("myset"), bulk("100")])
            .await
            .unwrap();
        match &result {
            RespValue::Array(Some(arr)) => assert_eq!(arr.len(), 5),
            other => panic!("expected Array, got {:?}", other),
        }

        // Without count -- returns a single BulkString
        let result = srandmember.execute(vec![bulk("myset")]).await.unwrap();
        match &result {
            RespValue::BulkString(Some(_)) => {}
            other => panic!("expected BulkString, got {:?}", other),
        }
    }

    // 9. SMOVE between sets
    #[tokio::test]
    async fn test_smove() {
        let store = DataStore::new();
        let sadd = SAddCommand::new(store.clone());
        let smove = SMoveCommand::new(store.clone());
        let smembers = SMembersCommand::new(store.clone());

        sadd.execute(vec![bulk("src"), bulk("a"), bulk("b"), bulk("c")])
            .await
            .unwrap();
        sadd.execute(vec![bulk("dst"), bulk("x")]).await.unwrap();

        // Move "b" from src to dst
        let result = smove
            .execute(vec![bulk("src"), bulk("dst"), bulk("b")])
            .await
            .unwrap();
        assert_eq!(result, RespValue::Integer(1));

        let src_members = extract_members(&smembers.execute(vec![bulk("src")]).await.unwrap());
        assert_eq!(src_members, vec!["a", "c"]);

        let dst_members = extract_members(&smembers.execute(vec![bulk("dst")]).await.unwrap());
        assert_eq!(dst_members, vec!["b", "x"]);

        // Move non-existing member
        let result = smove
            .execute(vec![bulk("src"), bulk("dst"), bulk("z")])
            .await
            .unwrap();
        assert_eq!(result, RespValue::Integer(0));
    }

    // 10. SINTER of two sets
    #[tokio::test]
    async fn test_sinter() {
        let store = DataStore::new();
        let sadd = SAddCommand::new(store.clone());
        let sinter = SInterCommand::new(store.clone());

        sadd.execute(vec![bulk("s1"), bulk("a"), bulk("b"), bulk("c")])
            .await
            .unwrap();
        sadd.execute(vec![bulk("s2"), bulk("b"), bulk("c"), bulk("d")])
            .await
            .unwrap();

        let result = sinter.execute(vec![bulk("s1"), bulk("s2")]).await.unwrap();
        let members = extract_members(&result);
        assert_eq!(members, vec!["b", "c"]);

        // Intersection with non-existing key yields empty
        let result = sinter
            .execute(vec![bulk("s1"), bulk("nokey")])
            .await
            .unwrap();
        let members = extract_members(&result);
        assert!(members.is_empty());
    }

    // 11. SUNION of two sets
    #[tokio::test]
    async fn test_sunion() {
        let store = DataStore::new();
        let sadd = SAddCommand::new(store.clone());
        let sunion = SUnionCommand::new(store.clone());

        sadd.execute(vec![bulk("s1"), bulk("a"), bulk("b")])
            .await
            .unwrap();
        sadd.execute(vec![bulk("s2"), bulk("b"), bulk("c")])
            .await
            .unwrap();

        let result = sunion.execute(vec![bulk("s1"), bulk("s2")]).await.unwrap();
        let members = extract_members(&result);
        assert_eq!(members, vec!["a", "b", "c"]);
    }

    // 12. SDIFF of two sets
    #[tokio::test]
    async fn test_sdiff() {
        let store = DataStore::new();
        let sadd = SAddCommand::new(store.clone());
        let sdiff = SDiffCommand::new(store.clone());

        sadd.execute(vec![bulk("s1"), bulk("a"), bulk("b"), bulk("c")])
            .await
            .unwrap();
        sadd.execute(vec![bulk("s2"), bulk("b"), bulk("c"), bulk("d")])
            .await
            .unwrap();

        let result = sdiff.execute(vec![bulk("s1"), bulk("s2")]).await.unwrap();
        let members = extract_members(&result);
        assert_eq!(members, vec!["a"]);
    }

    // 13. SINTERSTORE stores result
    #[tokio::test]
    async fn test_sinterstore() {
        let store = DataStore::new();
        let sadd = SAddCommand::new(store.clone());
        let sinterstore = SInterStoreCommand::new(store.clone());
        let smembers = SMembersCommand::new(store.clone());

        sadd.execute(vec![bulk("s1"), bulk("a"), bulk("b"), bulk("c")])
            .await
            .unwrap();
        sadd.execute(vec![bulk("s2"), bulk("b"), bulk("c"), bulk("d")])
            .await
            .unwrap();

        let result = sinterstore
            .execute(vec![bulk("dest"), bulk("s1"), bulk("s2")])
            .await
            .unwrap();
        assert_eq!(result, RespValue::Integer(2));

        let members = extract_members(&smembers.execute(vec![bulk("dest")]).await.unwrap());
        assert_eq!(members, vec!["b", "c"]);
    }

    // 14. SUNIONSTORE stores result
    #[tokio::test]
    async fn test_sunionstore() {
        let store = DataStore::new();
        let sadd = SAddCommand::new(store.clone());
        let sunionstore = SUnionStoreCommand::new(store.clone());
        let smembers = SMembersCommand::new(store.clone());

        sadd.execute(vec![bulk("s1"), bulk("a"), bulk("b")])
            .await
            .unwrap();
        sadd.execute(vec![bulk("s2"), bulk("b"), bulk("c")])
            .await
            .unwrap();

        let result = sunionstore
            .execute(vec![bulk("dest"), bulk("s1"), bulk("s2")])
            .await
            .unwrap();
        assert_eq!(result, RespValue::Integer(3));

        let members = extract_members(&smembers.execute(vec![bulk("dest")]).await.unwrap());
        assert_eq!(members, vec!["a", "b", "c"]);
    }

    // 15. SDIFFSTORE stores result
    #[tokio::test]
    async fn test_sdiffstore() {
        let store = DataStore::new();
        let sadd = SAddCommand::new(store.clone());
        let sdiffstore = SDiffStoreCommand::new(store.clone());
        let smembers = SMembersCommand::new(store.clone());

        sadd.execute(vec![bulk("s1"), bulk("a"), bulk("b"), bulk("c")])
            .await
            .unwrap();
        sadd.execute(vec![bulk("s2"), bulk("b"), bulk("c"), bulk("d")])
            .await
            .unwrap();

        let result = sdiffstore
            .execute(vec![bulk("dest"), bulk("s1"), bulk("s2")])
            .await
            .unwrap();
        assert_eq!(result, RespValue::Integer(1));

        let members = extract_members(&smembers.execute(vec![bulk("dest")]).await.unwrap());
        assert_eq!(members, vec!["a"]);
    }

    // 16. SSCAN basic iteration
    #[tokio::test]
    async fn test_sscan() {
        let store = DataStore::new();
        let sadd = SAddCommand::new(store.clone());
        let sscan = SScanCommand::new(store.clone());

        sadd.execute(vec![
            bulk("myset"),
            bulk("apple"),
            bulk("banana"),
            bulk("cherry"),
        ])
        .await
        .unwrap();

        // SSCAN myset 0 -- should return cursor and members
        let result = sscan.execute(vec![bulk("myset"), bulk("0")]).await.unwrap();

        match &result {
            RespValue::Array(Some(arr)) => {
                assert_eq!(arr.len(), 2);
                // First element is cursor (BulkString)
                match &arr[0] {
                    RespValue::BulkString(Some(_)) => {}
                    other => panic!("expected BulkString cursor, got {:?}", other),
                }
                // Second element is array of members
                match &arr[1] {
                    RespValue::Array(Some(members)) => {
                        assert_eq!(members.len(), 3);
                    }
                    other => panic!("expected Array of members, got {:?}", other),
                }
            }
            other => panic!("expected Array, got {:?}", other),
        }

        // SSCAN on non-existing key returns cursor 0 and empty array
        let result = sscan.execute(vec![bulk("nokey"), bulk("0")]).await.unwrap();
        assert_eq!(
            result,
            RespValue::Array(Some(vec![
                RespValue::BulkString(Some(b"0".to_vec())),
                RespValue::Array(Some(vec![])),
            ]))
        );
    }

    // 17. SINTERCARD with LIMIT
    #[tokio::test]
    async fn test_sintercard() {
        let store = DataStore::new();
        let sadd = SAddCommand::new(store.clone());
        let sintercard = SInterCardCommand::new(store.clone());

        sadd.execute(vec![bulk("s1"), bulk("a"), bulk("b"), bulk("c")])
            .await
            .unwrap();
        sadd.execute(vec![bulk("s2"), bulk("b"), bulk("c"), bulk("d")])
            .await
            .unwrap();

        // SINTERCARD 2 s1 s2 -- intersection is {b, c}, cardinality = 2
        let result = sintercard
            .execute(vec![bulk("2"), bulk("s1"), bulk("s2")])
            .await
            .unwrap();
        assert_eq!(result, RespValue::Integer(2));

        // SINTERCARD 2 s1 s2 LIMIT 1 -- limited to 1
        let result = sintercard
            .execute(vec![
                bulk("2"),
                bulk("s1"),
                bulk("s2"),
                bulk("LIMIT"),
                bulk("1"),
            ])
            .await
            .unwrap();
        assert_eq!(result, RespValue::Integer(1));

        // SINTERCARD with disjoint sets
        sadd.execute(vec![bulk("s3"), bulk("x"), bulk("y")])
            .await
            .unwrap();
        let result = sintercard
            .execute(vec![bulk("2"), bulk("s1"), bulk("s3")])
            .await
            .unwrap();
        assert_eq!(result, RespValue::Integer(0));
    }

    // 18. SRANDMEMBER with negative count allows duplicates
    #[tokio::test]
    async fn test_srandmember_negative_count() {
        let store = DataStore::new();
        let sadd = SAddCommand::new(store.clone());
        let srandmember = SRandMemberCommand::new(store.clone());

        sadd.execute(vec![bulk("myset"), bulk("a"), bulk("b")])
            .await
            .unwrap();

        let result = srandmember
            .execute(vec![bulk("myset"), bulk("-5")])
            .await
            .unwrap();
        match &result {
            RespValue::Array(Some(arr)) => {
                assert_eq!(arr.len(), 5); // 5 elements, may have duplicates
            }
            other => panic!("expected Array, got {:?}", other),
        }
    }

    // 19. SRANDMEMBER on missing key
    #[tokio::test]
    async fn test_srandmember_missing_key() {
        let store = DataStore::new();
        let srandmember = SRandMemberCommand::new(store.clone());

        // Without count
        let result = srandmember.execute(vec![bulk("nokey")]).await.unwrap();
        assert_eq!(result, RespValue::BulkString(None));

        // With count
        let result = srandmember
            .execute(vec![bulk("nokey"), bulk("3")])
            .await
            .unwrap();
        assert_eq!(result, RespValue::Array(Some(vec![])));
    }

    // 20. SSCAN with MATCH pattern
    #[tokio::test]
    async fn test_sscan_with_match() {
        let store = DataStore::new();
        let sadd = SAddCommand::new(store.clone());
        let sscan = SScanCommand::new(store.clone());

        sadd.execute(vec![
            bulk("myset"),
            bulk("apple"),
            bulk("banana"),
            bulk("avocado"),
        ])
        .await
        .unwrap();

        let result = sscan
            .execute(vec![bulk("myset"), bulk("0"), bulk("MATCH"), bulk("a*")])
            .await
            .unwrap();
        match &result {
            RespValue::Array(Some(arr)) => {
                assert_eq!(arr.len(), 2);
                match &arr[1] {
                    RespValue::Array(Some(members)) => {
                        // Only apple and avocado match "a*"
                        assert_eq!(members.len(), 2);
                    }
                    other => panic!("expected Array, got {:?}", other),
                }
            }
            other => panic!("expected Array, got {:?}", other),
        }
    }

    // 21. SSCAN with COUNT
    #[tokio::test]
    async fn test_sscan_with_count() {
        let store = DataStore::new();
        let sadd = SAddCommand::new(store.clone());
        let sscan = SScanCommand::new(store.clone());

        sadd.execute(vec![
            bulk("myset"),
            bulk("a"),
            bulk("b"),
            bulk("c"),
            bulk("d"),
            bulk("e"),
        ])
        .await
        .unwrap();

        // COUNT 2 — should return 2 items and a non-zero cursor
        let result = sscan
            .execute(vec![bulk("myset"), bulk("0"), bulk("COUNT"), bulk("2")])
            .await
            .unwrap();
        match &result {
            RespValue::Array(Some(arr)) => {
                assert_eq!(arr.len(), 2);
                match &arr[1] {
                    RespValue::Array(Some(members)) => {
                        assert_eq!(members.len(), 2);
                    }
                    other => panic!("expected Array, got {:?}", other),
                }
                // Cursor should be "2"
                assert_eq!(arr[0], RespValue::BulkString(Some(b"2".to_vec())));
            }
            other => panic!("expected Array, got {:?}", other),
        }
    }

    // 22. SINTERCARD wrong args
    #[tokio::test]
    async fn test_sintercard_wrong_args() {
        let store = DataStore::new();
        let sintercard = SInterCardCommand::new(store.clone());

        // No args
        let r = sintercard.execute(vec![]).await.unwrap();
        assert!(matches!(r, RespValue::Error(_)));

        // Non-positive numkeys
        let r = sintercard.execute(vec![bulk("0")]).await.unwrap();
        assert!(matches!(r, RespValue::Error(_)));

        // numkeys > available keys
        let r = sintercard
            .execute(vec![bulk("3"), bulk("s1")])
            .await
            .unwrap();
        assert!(matches!(r, RespValue::Error(_)));

        // Non-integer numkeys
        let r = sintercard
            .execute(vec![RespValue::Integer(1)])
            .await
            .unwrap();
        assert!(matches!(r, RespValue::Error(_)));
    }

    // 23. SRANDMEMBER wrong args
    #[tokio::test]
    async fn test_srandmember_wrong_args() {
        let store = DataStore::new();
        let srandmember = SRandMemberCommand::new(store.clone());

        let r = srandmember.execute(vec![]).await.unwrap();
        assert!(matches!(r, RespValue::Error(_)));

        let r = srandmember
            .execute(vec![bulk("k"), bulk("1"), bulk("extra")])
            .await
            .unwrap();
        assert!(matches!(r, RespValue::Error(_)));
    }

    // 24. SRANDMEMBER non-integer count
    #[tokio::test]
    async fn test_srandmember_non_integer_count() {
        let store = DataStore::new();
        let srandmember = SRandMemberCommand::new(store.clone());
        let sadd = SAddCommand::new(store.clone());

        sadd.execute(vec![bulk("myset"), bulk("a")]).await.unwrap();

        let r = srandmember
            .execute(vec![bulk("myset"), bulk("abc")])
            .await
            .unwrap();
        assert!(matches!(r, RespValue::Error(_)));
    }

    // 25. SPOP wrong args
    #[tokio::test]
    async fn test_spop_wrong_args() {
        let store = DataStore::new();
        let spop = SPopCommand::new(store.clone());

        let r = spop.execute(vec![]).await.unwrap();
        assert!(matches!(r, RespValue::Error(_)));

        let r = spop
            .execute(vec![bulk("k"), bulk("1"), bulk("extra")])
            .await
            .unwrap();
        assert!(matches!(r, RespValue::Error(_)));
    }

    // 26. SPOP with count on missing key
    #[tokio::test]
    async fn test_spop_count_missing_key() {
        let store = DataStore::new();
        let spop = SPopCommand::new(store.clone());

        let r = spop.execute(vec![bulk("nokey"), bulk("2")]).await.unwrap();
        assert_eq!(r, RespValue::Array(Some(vec![])));
    }

    // 27. SSCAN wrong args
    #[tokio::test]
    async fn test_sscan_wrong_args() {
        let store = DataStore::new();
        let sscan = SScanCommand::new(store.clone());

        // Too few args
        let r = sscan.execute(vec![bulk("k")]).await.unwrap();
        assert!(matches!(r, RespValue::Error(_)));

        // Invalid cursor
        let r = sscan.execute(vec![bulk("k"), bulk("abc")]).await.unwrap();
        assert!(matches!(r, RespValue::Error(_)));
    }

    fn raw(b: &[u8]) -> RespValue {
        RespValue::BulkString(Some(b.to_vec()))
    }

    // 28. Binary keys and members round-trip unchanged
    #[tokio::test]
    async fn test_binary_members_roundtrip() {
        let store = DataStore::new();
        let sadd = SAddCommand::new(store.clone());
        let smembers = SMembersCommand::new(store.clone());
        let sismember = SIsMemberCommand::new(store.clone());

        let key = b"k\xff\x00".as_slice();
        let r = sadd
            .execute(vec![raw(key), raw(b"\xff\xfe"), raw(b"\xff\xfd")])
            .await
            .unwrap();
        assert_eq!(r, RespValue::Integer(2));

        let r = smembers.execute(vec![raw(key)]).await.unwrap();
        let mut got = match r {
            RespValue::Array(Some(arr)) => arr,
            other => panic!("expected Array, got {:?}", other),
        };
        got.sort_by_key(|v| format!("{:?}", v));
        assert_eq!(got, vec![raw(b"\xff\xfd"), raw(b"\xff\xfe")]);

        let r = sismember
            .execute(vec![raw(key), raw(b"\xff\xfe")])
            .await
            .unwrap();
        assert_eq!(r, RespValue::Integer(1));
        // Lossy conversion would have made these two members collide
        let r = sismember
            .execute(vec![raw(key), raw("\u{fffd}\u{fffd}".as_bytes())])
            .await
            .unwrap();
        assert_eq!(r, RespValue::Integer(0));
    }

    // 29. SSCAN MATCH works on raw bytes and handles pathological patterns
    #[tokio::test]
    async fn test_sscan_match_binary() {
        let store = DataStore::new();
        let sadd = SAddCommand::new(store.clone());
        let sscan = SScanCommand::new(store.clone());

        sadd.execute(vec![raw(b"s"), raw(b"\xffa"), raw(b"\xffb"), raw(b"za")])
            .await
            .unwrap();

        let r = sscan
            .execute(vec![raw(b"s"), bulk("0"), bulk("MATCH"), raw(b"\xff?")])
            .await
            .unwrap();
        assert_eq!(
            r,
            RespValue::Array(Some(vec![
                raw(b"0"),
                RespValue::Array(Some(vec![raw(b"\xffa"), raw(b"\xffb")])),
            ]))
        );

        let long = vec![b'a'; 200];
        sadd.execute(vec![raw(b"s"), raw(&long)]).await.unwrap();
        let pattern = [b"*a".repeat(30), b"b".to_vec()].concat();
        let r = sscan
            .execute(vec![raw(b"s"), bulk("0"), bulk("MATCH"), raw(&pattern)])
            .await
            .unwrap();
        assert_eq!(
            r,
            RespValue::Array(Some(vec![raw(b"0"), RespValue::Array(Some(vec![]))]))
        );
    }

    // 30. Sets that become empty are removed
    #[tokio::test]
    async fn test_empty_sets_are_removed() {
        let store = DataStore::new();
        let sadd = SAddCommand::new(store.clone());
        let srem = SRemCommand::new(store.clone());
        let spop = SPopCommand::new(store.clone());
        let smove = SMoveCommand::new(store.clone());

        sadd.execute(vec![bulk("a"), bulk("x")]).await.unwrap();
        srem.execute(vec![bulk("a"), bulk("x")]).await.unwrap();
        assert!(!store.sets.read().await.contains_key(b"a".as_slice()));

        sadd.execute(vec![bulk("b"), bulk("x")]).await.unwrap();
        spop.execute(vec![bulk("b")]).await.unwrap();
        assert!(!store.sets.read().await.contains_key(b"b".as_slice()));

        sadd.execute(vec![bulk("c"), bulk("x"), bulk("y")])
            .await
            .unwrap();
        spop.execute(vec![bulk("c"), bulk("5")]).await.unwrap();
        assert!(!store.sets.read().await.contains_key(b"c".as_slice()));

        sadd.execute(vec![bulk("d"), bulk("x")]).await.unwrap();
        let r = smove
            .execute(vec![bulk("d"), bulk("e"), bulk("x")])
            .await
            .unwrap();
        assert_eq!(r, RespValue::Integer(1));
        let sets = store.sets.read().await;
        assert!(!sets.contains_key(b"d".as_slice()));
        assert!(sets[b"e".as_slice()].contains(b"x".as_slice()));
    }

    // 31. *STORE with an empty result deletes the destination
    #[tokio::test]
    async fn test_store_empty_result_deletes_destination() {
        let store = DataStore::new();
        let sadd = SAddCommand::new(store.clone());
        let sinterstore = SInterStoreCommand::new(store.clone());
        let sunionstore = SUnionStoreCommand::new(store.clone());
        let sdiffstore = SDiffStoreCommand::new(store.clone());

        sadd.execute(vec![bulk("s1"), bulk("a")]).await.unwrap();
        sadd.execute(vec![bulk("s2"), bulk("b")]).await.unwrap();

        sadd.execute(vec![bulk("dest"), bulk("old")]).await.unwrap();
        let r = sinterstore
            .execute(vec![bulk("dest"), bulk("s1"), bulk("s2")])
            .await
            .unwrap();
        assert_eq!(r, RespValue::Integer(0));
        assert!(!store.sets.read().await.contains_key(b"dest".as_slice()));

        sadd.execute(vec![bulk("dest"), bulk("old")]).await.unwrap();
        let r = sunionstore
            .execute(vec![bulk("dest"), bulk("nokey")])
            .await
            .unwrap();
        assert_eq!(r, RespValue::Integer(0));
        assert!(!store.sets.read().await.contains_key(b"dest".as_slice()));

        sadd.execute(vec![bulk("dest"), bulk("old")]).await.unwrap();
        let r = sdiffstore
            .execute(vec![bulk("dest"), bulk("s1"), bulk("s1")])
            .await
            .unwrap();
        assert_eq!(r, RespValue::Integer(0));
        assert!(!store.sets.read().await.contains_key(b"dest".as_slice()));

        // Destination may also be one of the sources
        let r = sdiffstore
            .execute(vec![bulk("s1"), bulk("s1"), bulk("s2")])
            .await
            .unwrap();
        assert_eq!(r, RespValue::Integer(1));
    }

    // 32. Extreme count arguments neither panic nor overflow
    #[tokio::test]
    async fn test_extreme_counts() {
        let store = DataStore::new();
        let sadd = SAddCommand::new(store.clone());
        let spop = SPopCommand::new(store.clone());
        let srandmember = SRandMemberCommand::new(store.clone());
        let sscan = SScanCommand::new(store.clone());
        let sintercard = SInterCardCommand::new(store.clone());

        sadd.execute(vec![bulk("s"), bulk("a"), bulk("b"), bulk("c")])
            .await
            .unwrap();
        let min = i64::MIN.to_string();
        let max = i64::MAX.to_string();
        let umax = u64::MAX.to_string();

        let r = srandmember
            .execute(vec![bulk("s"), bulk(&min)])
            .await
            .unwrap();
        assert!(matches!(r, RespValue::Error(_)));
        let r = srandmember
            .execute(vec![bulk("s"), bulk(&max)])
            .await
            .unwrap();
        assert!(matches!(r, RespValue::Array(Some(ref a)) if a.len() == 3));

        let r = spop.execute(vec![bulk("s"), bulk(&min)]).await.unwrap();
        assert!(matches!(r, RespValue::Error(_)));

        let r = sscan
            .execute(vec![bulk("s"), bulk("1"), bulk("COUNT"), bulk(&umax)])
            .await
            .unwrap();
        assert!(matches!(r, RespValue::Array(Some(ref a)) if a[0] == raw(b"0")));
        let r = sscan
            .execute(vec![bulk("s"), bulk("0"), bulk("COUNT"), bulk(&min)])
            .await
            .unwrap();
        assert!(matches!(r, RespValue::Error(_)));

        let r = sintercard
            .execute(vec![bulk("1"), bulk("s"), bulk("LIMIT"), bulk(&min)])
            .await
            .unwrap();
        assert!(matches!(r, RespValue::Error(_)));
        let r = sintercard
            .execute(vec![bulk("1"), bulk("s"), bulk("LIMIT"), bulk(&umax)])
            .await
            .unwrap();
        assert_eq!(r, RespValue::Integer(3));
        let r = sintercard
            .execute(vec![bulk(&umax), bulk("s")])
            .await
            .unwrap();
        assert!(matches!(r, RespValue::Error(_)));

        let r = spop.execute(vec![bulk("s"), bulk(&max)]).await.unwrap();
        assert!(matches!(r, RespValue::Array(Some(ref a)) if a.len() == 3));
        assert!(!store.sets.read().await.contains_key(b"s".as_slice()));
    }
}
