use crate::commands::{arg_bytes, arg_str, bulk, parse_i64, CommandHandler};
use crate::resp::RespValue;
use crate::storage::DataStore;
use crate::Result;
use async_trait::async_trait;

fn arg_int(val: &RespValue) -> Option<i64> {
    match val {
        RespValue::BulkString(Some(bytes)) => parse_i64(bytes),
        _ => None,
    }
}

/// Resolves Redis-style start/stop indices against a list length.
/// Returns the inclusive range to keep, or None if it is empty.
fn resolve_range(start: i64, stop: i64, len: usize) -> Option<(usize, usize)> {
    let len = len as i64;
    let s = if start < 0 {
        len.saturating_add(start)
    } else {
        start
    }
    .max(0);
    let e = if stop < 0 {
        len.saturating_add(stop)
    } else {
        stop
    }
    .min(len - 1);
    if s > e || s >= len {
        None
    } else {
        Some((s as usize, e as usize))
    }
}

fn resolve_index(index: i64, len: usize) -> Option<usize> {
    let len = len as i64;
    let idx = if index < 0 {
        len.saturating_add(index)
    } else {
        index
    };
    if idx < 0 || idx >= len {
        None
    } else {
        Some(idx as usize)
    }
}

fn parse_pop_count(args: &[RespValue]) -> std::result::Result<Option<usize>, RespValue> {
    match args.get(1) {
        None => Ok(None),
        Some(arg) => match arg_int(arg) {
            Some(n) if n >= 0 => Ok(Some(usize::try_from(n).unwrap_or(usize::MAX))),
            _ => Err(RespValue::Error(
                "ERR value is out of range, must be positive".to_string(),
            )),
        },
    }
}

fn collect_values(args: &[RespValue]) -> Option<Vec<Vec<u8>>> {
    args.iter().map(arg_bytes).collect()
}

// --- LPUSH ---

#[derive(Clone)]
pub struct LPushCommand {
    store: DataStore,
}

impl LPushCommand {
    pub fn new(store: DataStore) -> Self {
        LPushCommand { store }
    }
}

#[async_trait]
impl CommandHandler for LPushCommand {
    async fn execute(&self, args: Vec<RespValue>) -> Result<RespValue> {
        if args.len() < 2 {
            return Ok(RespValue::Error(
                "ERR wrong number of arguments for 'lpush' command".to_string(),
            ));
        }
        let key = match arg_bytes(&args[0]) {
            Some(k) => k,
            None => return Ok(RespValue::Error("ERR invalid key".to_string())),
        };
        let values = match collect_values(&args[1..]) {
            Some(v) => v,
            None => return Ok(RespValue::Error("ERR invalid value".to_string())),
        };
        let mut store = self.store.lists.write().await;
        let list = store.entry(key).or_default();
        for value in values {
            list.push_front(value);
        }
        Ok(RespValue::Integer(list.len() as i64))
    }
}

// --- RPUSH ---

#[derive(Clone)]
pub struct RPushCommand {
    store: DataStore,
}

impl RPushCommand {
    pub fn new(store: DataStore) -> Self {
        RPushCommand { store }
    }
}

#[async_trait]
impl CommandHandler for RPushCommand {
    async fn execute(&self, args: Vec<RespValue>) -> Result<RespValue> {
        if args.len() < 2 {
            return Ok(RespValue::Error(
                "ERR wrong number of arguments for 'rpush' command".to_string(),
            ));
        }
        let key = match arg_bytes(&args[0]) {
            Some(k) => k,
            None => return Ok(RespValue::Error("ERR invalid key".to_string())),
        };
        let values = match collect_values(&args[1..]) {
            Some(v) => v,
            None => return Ok(RespValue::Error("ERR invalid value".to_string())),
        };
        let mut store = self.store.lists.write().await;
        let list = store.entry(key).or_default();
        list.extend(values);
        Ok(RespValue::Integer(list.len() as i64))
    }
}

// --- LPOP ---

#[derive(Clone)]
pub struct LPopCommand {
    store: DataStore,
}

impl LPopCommand {
    pub fn new(store: DataStore) -> Self {
        LPopCommand { store }
    }
}

#[async_trait]
impl CommandHandler for LPopCommand {
    async fn execute(&self, args: Vec<RespValue>) -> Result<RespValue> {
        if args.is_empty() || args.len() > 2 {
            return Ok(RespValue::Error(
                "ERR wrong number of arguments for 'lpop' command".to_string(),
            ));
        }
        let key = match arg_bytes(&args[0]) {
            Some(k) => k,
            None => return Ok(RespValue::Error("ERR invalid key".to_string())),
        };
        let count = match parse_pop_count(&args) {
            Ok(c) => c,
            Err(e) => return Ok(e),
        };

        let mut store = self.store.lists.write().await;
        match store.get_mut(&key) {
            Some(list) if !list.is_empty() => {
                if let Some(n) = count {
                    let n = n.min(list.len());
                    let popped: Vec<RespValue> = list.drain(..n).map(bulk).collect();
                    if list.is_empty() {
                        store.remove(&key);
                    }
                    Ok(RespValue::Array(Some(popped)))
                } else {
                    let value = list.pop_front().unwrap_or_default();
                    if list.is_empty() {
                        store.remove(&key);
                    }
                    Ok(bulk(value))
                }
            }
            _ => {
                if count.is_some() {
                    Ok(RespValue::Array(None))
                } else {
                    Ok(RespValue::BulkString(None))
                }
            }
        }
    }
}

// --- RPOP ---

#[derive(Clone)]
pub struct RPopCommand {
    store: DataStore,
}

impl RPopCommand {
    pub fn new(store: DataStore) -> Self {
        RPopCommand { store }
    }
}

#[async_trait]
impl CommandHandler for RPopCommand {
    async fn execute(&self, args: Vec<RespValue>) -> Result<RespValue> {
        if args.is_empty() || args.len() > 2 {
            return Ok(RespValue::Error(
                "ERR wrong number of arguments for 'rpop' command".to_string(),
            ));
        }
        let key = match arg_bytes(&args[0]) {
            Some(k) => k,
            None => return Ok(RespValue::Error("ERR invalid key".to_string())),
        };
        let count = match parse_pop_count(&args) {
            Ok(c) => c,
            Err(e) => return Ok(e),
        };

        let mut store = self.store.lists.write().await;
        match store.get_mut(&key) {
            Some(list) if !list.is_empty() => {
                let popped = if let Some(n) = count {
                    let n = n.min(list.len());
                    let start = list.len() - n;
                    let items: Vec<RespValue> = list.drain(start..).rev().map(bulk).collect();
                    RespValue::Array(Some(items))
                } else {
                    list.pop_back().map_or(RespValue::BulkString(None), bulk)
                };
                if list.is_empty() {
                    store.remove(&key);
                }
                Ok(popped)
            }
            _ => {
                if count.is_some() {
                    Ok(RespValue::Array(None))
                } else {
                    Ok(RespValue::BulkString(None))
                }
            }
        }
    }
}

// --- LRANGE ---

#[derive(Clone)]
pub struct LRangeCommand {
    store: DataStore,
}

impl LRangeCommand {
    pub fn new(store: DataStore) -> Self {
        LRangeCommand { store }
    }
}

#[async_trait]
impl CommandHandler for LRangeCommand {
    async fn execute(&self, args: Vec<RespValue>) -> Result<RespValue> {
        if args.len() != 3 {
            return Ok(RespValue::Error(
                "ERR wrong number of arguments for 'lrange' command".to_string(),
            ));
        }
        let key = match arg_bytes(&args[0]) {
            Some(k) => k,
            None => return Ok(RespValue::Error("ERR invalid key".to_string())),
        };
        let start = match arg_int(&args[1]) {
            Some(v) => v,
            None => return Ok(RespValue::Error("ERR value is not an integer".to_string())),
        };
        let stop = match arg_int(&args[2]) {
            Some(v) => v,
            None => return Ok(RespValue::Error("ERR value is not an integer".to_string())),
        };
        let store = self.store.lists.read().await;
        match store.get(&key) {
            Some(list) => match resolve_range(start, stop, list.len()) {
                Some((s, e)) => {
                    let result: Vec<RespValue> =
                        list.range(s..=e).map(|v| bulk(v.clone())).collect();
                    Ok(RespValue::Array(Some(result)))
                }
                None => Ok(RespValue::Array(Some(vec![]))),
            },
            None => Ok(RespValue::Array(Some(vec![]))),
        }
    }
}

// --- LLEN ---

#[derive(Clone)]
pub struct LLenCommand {
    store: DataStore,
}

impl LLenCommand {
    pub fn new(store: DataStore) -> Self {
        LLenCommand { store }
    }
}

#[async_trait]
impl CommandHandler for LLenCommand {
    async fn execute(&self, args: Vec<RespValue>) -> Result<RespValue> {
        if args.len() != 1 {
            return Ok(RespValue::Error(
                "ERR wrong number of arguments for 'llen' command".to_string(),
            ));
        }
        let key = match arg_bytes(&args[0]) {
            Some(k) => k,
            None => return Ok(RespValue::Error("ERR invalid key".to_string())),
        };
        let store = self.store.lists.read().await;
        match store.get(&key) {
            Some(list) => Ok(RespValue::Integer(list.len() as i64)),
            None => Ok(RespValue::Integer(0)),
        }
    }
}

// --- LINDEX ---

#[derive(Clone)]
pub struct LIndexCommand {
    store: DataStore,
}

impl LIndexCommand {
    pub fn new(store: DataStore) -> Self {
        LIndexCommand { store }
    }
}

#[async_trait]
impl CommandHandler for LIndexCommand {
    async fn execute(&self, args: Vec<RespValue>) -> Result<RespValue> {
        if args.len() != 2 {
            return Ok(RespValue::Error(
                "ERR wrong number of arguments for 'lindex' command".to_string(),
            ));
        }
        let key = match arg_bytes(&args[0]) {
            Some(k) => k,
            None => return Ok(RespValue::Error("ERR invalid key".to_string())),
        };
        let index = match arg_int(&args[1]) {
            Some(v) => v,
            None => {
                return Ok(RespValue::Error(
                    "ERR value is not an integer or out of range".to_string(),
                ))
            }
        };
        let store = self.store.lists.read().await;
        match store.get(&key) {
            Some(list) => match resolve_index(index, list.len()) {
                Some(idx) => Ok(bulk(list[idx].clone())),
                None => Ok(RespValue::BulkString(None)),
            },
            None => Ok(RespValue::BulkString(None)),
        }
    }
}

// --- LSET ---

#[derive(Clone)]
pub struct LSetCommand {
    store: DataStore,
}

impl LSetCommand {
    pub fn new(store: DataStore) -> Self {
        LSetCommand { store }
    }
}

#[async_trait]
impl CommandHandler for LSetCommand {
    async fn execute(&self, args: Vec<RespValue>) -> Result<RespValue> {
        if args.len() != 3 {
            return Ok(RespValue::Error(
                "ERR wrong number of arguments for 'lset' command".to_string(),
            ));
        }
        let key = match arg_bytes(&args[0]) {
            Some(k) => k,
            None => return Ok(RespValue::Error("ERR invalid key".to_string())),
        };
        let index = match arg_int(&args[1]) {
            Some(v) => v,
            None => {
                return Ok(RespValue::Error(
                    "ERR value is not an integer or out of range".to_string(),
                ))
            }
        };
        let value = match arg_bytes(&args[2]) {
            Some(v) => v,
            None => return Ok(RespValue::Error("ERR invalid value".to_string())),
        };
        let mut store = self.store.lists.write().await;
        match store.get_mut(&key) {
            Some(list) => match resolve_index(index, list.len()) {
                Some(idx) => {
                    list[idx] = value;
                    Ok(RespValue::SimpleString("OK".to_string()))
                }
                None => Ok(RespValue::Error("ERR index out of range".to_string())),
            },
            None => Ok(RespValue::Error("ERR no such key".to_string())),
        }
    }
}

// --- LTRIM ---

#[derive(Clone)]
pub struct LTrimCommand {
    store: DataStore,
}

impl LTrimCommand {
    pub fn new(store: DataStore) -> Self {
        LTrimCommand { store }
    }
}

#[async_trait]
impl CommandHandler for LTrimCommand {
    async fn execute(&self, args: Vec<RespValue>) -> Result<RespValue> {
        if args.len() != 3 {
            return Ok(RespValue::Error(
                "ERR wrong number of arguments for 'ltrim' command".to_string(),
            ));
        }
        let key = match arg_bytes(&args[0]) {
            Some(k) => k,
            None => return Ok(RespValue::Error("ERR invalid key".to_string())),
        };
        let start = match arg_int(&args[1]) {
            Some(v) => v,
            None => return Ok(RespValue::Error("ERR value is not an integer".to_string())),
        };
        let stop = match arg_int(&args[2]) {
            Some(v) => v,
            None => return Ok(RespValue::Error("ERR value is not an integer".to_string())),
        };
        let mut store = self.store.lists.write().await;
        if let Some(list) = store.get_mut(&key) {
            match resolve_range(start, stop, list.len()) {
                Some((s, e)) => {
                    list.truncate(e + 1);
                    list.drain(..s);
                }
                None => {
                    store.remove(&key);
                }
            }
        }
        Ok(RespValue::SimpleString("OK".to_string()))
    }
}

// --- LINSERT ---

#[derive(Clone)]
pub struct LInsertCommand {
    store: DataStore,
}

impl LInsertCommand {
    pub fn new(store: DataStore) -> Self {
        LInsertCommand { store }
    }
}

#[async_trait]
impl CommandHandler for LInsertCommand {
    async fn execute(&self, args: Vec<RespValue>) -> Result<RespValue> {
        if args.len() != 4 {
            return Ok(RespValue::Error(
                "ERR wrong number of arguments for 'linsert' command".to_string(),
            ));
        }
        let key = match arg_bytes(&args[0]) {
            Some(k) => k,
            None => return Ok(RespValue::Error("ERR invalid key".to_string())),
        };
        let after = match arg_str(&args[1]).map(|p| p.to_uppercase()).as_deref() {
            Some("BEFORE") => false,
            Some("AFTER") => true,
            _ => return Ok(RespValue::Error("ERR syntax error".to_string())),
        };
        let pivot = match arg_bytes(&args[2]) {
            Some(v) => v,
            None => return Ok(RespValue::Error("ERR invalid pivot".to_string())),
        };
        let element = match arg_bytes(&args[3]) {
            Some(v) => v,
            None => return Ok(RespValue::Error("ERR invalid element".to_string())),
        };

        let mut store = self.store.lists.write().await;
        match store.get_mut(&key) {
            Some(list) => {
                if let Some(pos) = list.iter().position(|v| v == &pivot) {
                    list.insert(if after { pos + 1 } else { pos }, element);
                    Ok(RespValue::Integer(list.len() as i64))
                } else {
                    Ok(RespValue::Integer(-1))
                }
            }
            None => Ok(RespValue::Integer(0)),
        }
    }
}

// --- LREM ---

#[derive(Clone)]
pub struct LRemCommand {
    store: DataStore,
}

impl LRemCommand {
    pub fn new(store: DataStore) -> Self {
        LRemCommand { store }
    }
}

#[async_trait]
impl CommandHandler for LRemCommand {
    async fn execute(&self, args: Vec<RespValue>) -> Result<RespValue> {
        if args.len() != 3 {
            return Ok(RespValue::Error(
                "ERR wrong number of arguments for 'lrem' command".to_string(),
            ));
        }
        let key = match arg_bytes(&args[0]) {
            Some(k) => k,
            None => return Ok(RespValue::Error("ERR invalid key".to_string())),
        };
        let count = match arg_int(&args[1]) {
            Some(v) => v,
            None => {
                return Ok(RespValue::Error(
                    "ERR value is not an integer or out of range".to_string(),
                ))
            }
        };
        let element = match arg_bytes(&args[2]) {
            Some(v) => v,
            None => return Ok(RespValue::Error("ERR invalid element".to_string())),
        };

        let mut store = self.store.lists.write().await;
        match store.get_mut(&key) {
            Some(list) => {
                let limit = if count == 0 {
                    u64::MAX
                } else {
                    count.unsigned_abs()
                };
                let mut removed = 0u64;
                let mut keep = |v: &Vec<u8>| {
                    if removed < limit && *v == element {
                        removed += 1;
                        false
                    } else {
                        true
                    }
                };
                if count >= 0 {
                    list.retain(&mut keep);
                } else {
                    let mut kept: Vec<Vec<u8>> = list.drain(..).rev().filter(&mut keep).collect();
                    kept.reverse();
                    *list = kept.into();
                }
                if list.is_empty() {
                    store.remove(&key);
                }
                Ok(RespValue::Integer(removed as i64))
            }
            None => Ok(RespValue::Integer(0)),
        }
    }
}

// --- LPOS ---

#[derive(Clone)]
pub struct LPosCommand {
    store: DataStore,
}

impl LPosCommand {
    pub fn new(store: DataStore) -> Self {
        LPosCommand { store }
    }
}

#[async_trait]
impl CommandHandler for LPosCommand {
    async fn execute(&self, args: Vec<RespValue>) -> Result<RespValue> {
        if args.len() < 2 {
            return Ok(RespValue::Error(
                "ERR wrong number of arguments for 'lpos' command".to_string(),
            ));
        }
        let key = match arg_bytes(&args[0]) {
            Some(k) => k,
            None => return Ok(RespValue::Error("ERR invalid key".to_string())),
        };
        let element = match arg_bytes(&args[1]) {
            Some(v) => v,
            None => return Ok(RespValue::Error("ERR invalid element".to_string())),
        };
        let mut count: Option<usize> = None;
        let mut rank: i64 = 1;
        let mut maxlen: usize = 0;
        let mut i = 2;
        while i < args.len() {
            let flag = match arg_str(&args[i]).map(|f| f.to_uppercase()) {
                Some(f) if matches!(f.as_str(), "RANK" | "COUNT" | "MAXLEN") => f,
                _ => return Ok(RespValue::Error("ERR syntax error".to_string())),
            };
            let value = match args.get(i + 1) {
                Some(v) => arg_int(v),
                None => return Ok(RespValue::Error("ERR syntax error".to_string())),
            };
            let value = match value {
                Some(v) => v,
                None => {
                    return Ok(RespValue::Error(
                        "ERR value is not an integer or out of range".to_string(),
                    ))
                }
            };
            match flag.as_str() {
                "RANK" => {
                    if value == 0 {
                        return Ok(RespValue::Error(
                            "ERR RANK can't be zero: use 1 to start from the first match, 2 from the second ... or use negative to start from the end of the list".to_string(),
                        ));
                    }
                    if value == i64::MIN {
                        return Ok(RespValue::Error(format!(
                            "ERR value is out of range, must be between {} and {}",
                            -i64::MAX,
                            i64::MAX
                        )));
                    }
                    rank = value;
                }
                "COUNT" => {
                    if value < 0 {
                        return Ok(RespValue::Error("ERR COUNT can't be negative".to_string()));
                    }
                    count = Some(usize::try_from(value).unwrap_or(usize::MAX));
                }
                "MAXLEN" => {
                    if value < 0 {
                        return Ok(RespValue::Error("ERR MAXLEN can't be negative".to_string()));
                    }
                    maxlen = usize::try_from(value).unwrap_or(usize::MAX);
                }
                _ => unreachable!(),
            }
            i += 2;
        }

        let store = self.store.lists.read().await;
        match store.get(&key) {
            Some(list) => {
                let len = list.len();
                let scan_len = if maxlen > 0 { maxlen.min(len) } else { len };
                let limit = match count {
                    Some(0) => usize::MAX,
                    Some(c) => c,
                    None => 1,
                };
                let skip = usize::try_from(rank.unsigned_abs() - 1).unwrap_or(usize::MAX);
                let matches = |&(_, item): &(usize, &Vec<u8>)| *item == element;
                let positions: Vec<i64> = if rank > 0 {
                    list.iter()
                        .enumerate()
                        .take(scan_len)
                        .filter(matches)
                        .skip(skip)
                        .take(limit)
                        .map(|(idx, _)| idx as i64)
                        .collect()
                } else {
                    list.iter()
                        .enumerate()
                        .rev()
                        .take(scan_len)
                        .filter(matches)
                        .skip(skip)
                        .take(limit)
                        .map(|(idx, _)| idx as i64)
                        .collect()
                };

                if count.is_some() {
                    Ok(RespValue::Array(Some(
                        positions.into_iter().map(RespValue::Integer).collect(),
                    )))
                } else if positions.is_empty() {
                    Ok(RespValue::BulkString(None))
                } else {
                    Ok(RespValue::Integer(positions[0]))
                }
            }
            None => {
                if count.is_some() {
                    Ok(RespValue::Array(Some(vec![])))
                } else {
                    Ok(RespValue::BulkString(None))
                }
            }
        }
    }
}

// --- LPUSHX ---

#[derive(Clone)]
pub struct LPushXCommand {
    store: DataStore,
}

impl LPushXCommand {
    pub fn new(store: DataStore) -> Self {
        LPushXCommand { store }
    }
}

#[async_trait]
impl CommandHandler for LPushXCommand {
    async fn execute(&self, args: Vec<RespValue>) -> Result<RespValue> {
        if args.len() < 2 {
            return Ok(RespValue::Error(
                "ERR wrong number of arguments for 'lpushx' command".to_string(),
            ));
        }
        let key = match arg_bytes(&args[0]) {
            Some(k) => k,
            None => return Ok(RespValue::Error("ERR invalid key".to_string())),
        };
        let values = match collect_values(&args[1..]) {
            Some(v) => v,
            None => return Ok(RespValue::Error("ERR invalid value".to_string())),
        };
        let mut store = self.store.lists.write().await;
        match store.get_mut(&key) {
            Some(list) => {
                for value in values {
                    list.push_front(value);
                }
                Ok(RespValue::Integer(list.len() as i64))
            }
            None => Ok(RespValue::Integer(0)),
        }
    }
}

// --- RPUSHX ---

#[derive(Clone)]
pub struct RPushXCommand {
    store: DataStore,
}

impl RPushXCommand {
    pub fn new(store: DataStore) -> Self {
        RPushXCommand { store }
    }
}

#[async_trait]
impl CommandHandler for RPushXCommand {
    async fn execute(&self, args: Vec<RespValue>) -> Result<RespValue> {
        if args.len() < 2 {
            return Ok(RespValue::Error(
                "ERR wrong number of arguments for 'rpushx' command".to_string(),
            ));
        }
        let key = match arg_bytes(&args[0]) {
            Some(k) => k,
            None => return Ok(RespValue::Error("ERR invalid key".to_string())),
        };
        let values = match collect_values(&args[1..]) {
            Some(v) => v,
            None => return Ok(RespValue::Error("ERR invalid value".to_string())),
        };
        let mut store = self.store.lists.write().await;
        match store.get_mut(&key) {
            Some(list) => {
                list.extend(values);
                Ok(RespValue::Integer(list.len() as i64))
            }
            None => Ok(RespValue::Integer(0)),
        }
    }
}

// --- LMOVE ---

#[derive(Clone)]
pub struct LMoveCommand {
    store: DataStore,
}

impl LMoveCommand {
    pub fn new(store: DataStore) -> Self {
        LMoveCommand { store }
    }
}

fn parse_side(val: &RespValue) -> Option<bool> {
    match arg_str(val)?.to_uppercase().as_str() {
        "LEFT" => Some(true),
        "RIGHT" => Some(false),
        _ => None,
    }
}

#[async_trait]
impl CommandHandler for LMoveCommand {
    async fn execute(&self, args: Vec<RespValue>) -> Result<RespValue> {
        if args.len() != 4 {
            return Ok(RespValue::Error(
                "ERR wrong number of arguments for 'lmove' command".to_string(),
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
        let (from_left, to_left) = match (parse_side(&args[2]), parse_side(&args[3])) {
            (Some(f), Some(t)) => (f, t),
            _ => return Ok(RespValue::Error("ERR syntax error".to_string())),
        };

        let mut store = self.store.lists.write().await;
        let src_list = match store.get_mut(&source) {
            Some(l) if !l.is_empty() => l,
            _ => return Ok(RespValue::BulkString(None)),
        };

        let popped = if from_left {
            src_list.pop_front()
        } else {
            src_list.pop_back()
        };
        let Some(element) = popped else {
            return Ok(RespValue::BulkString(None));
        };

        if src_list.is_empty() {
            store.remove(&source);
        }

        let dest_list = store.entry(dest).or_default();
        if to_left {
            dest_list.push_front(element.clone());
        } else {
            dest_list.push_back(element.clone());
        }

        Ok(bulk(element))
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

    // 1. LPUSH inserts at head, RPUSH appends at tail; verify with LRANGE 0 -1
    #[tokio::test]
    async fn test_lpush_rpush() {
        let store = DataStore::new();
        let lpush = LPushCommand::new(store.clone());
        let rpush = RPushCommand::new(store.clone());
        let lrange = LRangeCommand::new(store.clone());

        // LPUSH mylist a b c  =>  list is [c, b, a]
        let res = lpush
            .execute(vec![bulk("mylist"), bulk("a"), bulk("b"), bulk("c")])
            .await
            .unwrap();
        assert_eq!(res, RespValue::Integer(3));

        // RPUSH mylist d e  =>  list is [c, b, a, d, e]
        let res = rpush
            .execute(vec![bulk("mylist"), bulk("d"), bulk("e")])
            .await
            .unwrap();
        assert_eq!(res, RespValue::Integer(5));

        // Verify full list via LRANGE 0 -1
        let res = lrange
            .execute(vec![bulk("mylist"), bulk("0"), bulk("-1")])
            .await
            .unwrap();
        assert_eq!(
            res,
            RespValue::Array(Some(vec![
                bulk("c"),
                bulk("b"),
                bulk("a"),
                bulk("d"),
                bulk("e"),
            ]))
        );
    }

    // 2. LPOP without count returns a single bulk string
    #[tokio::test]
    async fn test_lpop_single() {
        let store = DataStore::new();
        let rpush = RPushCommand::new(store.clone());
        let lpop = LPopCommand::new(store.clone());

        rpush
            .execute(vec![bulk("k"), bulk("a"), bulk("b"), bulk("c")])
            .await
            .unwrap();

        let res = lpop.execute(vec![bulk("k")]).await.unwrap();
        assert_eq!(res, RespValue::BulkString(Some(b"a".to_vec())));

        // Pop from missing key returns nil
        let res = lpop.execute(vec![bulk("missing")]).await.unwrap();
        assert_eq!(res, RespValue::BulkString(None));
    }

    // 3. LPOP with count returns an array
    #[tokio::test]
    async fn test_lpop_count() {
        let store = DataStore::new();
        let rpush = RPushCommand::new(store.clone());
        let lpop = LPopCommand::new(store.clone());

        rpush
            .execute(vec![bulk("k"), bulk("a"), bulk("b"), bulk("c"), bulk("d")])
            .await
            .unwrap();

        let res = lpop.execute(vec![bulk("k"), bulk("2")]).await.unwrap();
        assert_eq!(
            res,
            RespValue::Array(Some(vec![
                RespValue::BulkString(Some(b"a".to_vec())),
                RespValue::BulkString(Some(b"b".to_vec())),
            ]))
        );

        // Pop with count from missing key returns nil array
        let res = lpop
            .execute(vec![bulk("missing"), bulk("2")])
            .await
            .unwrap();
        assert_eq!(res, RespValue::Array(None));
    }

    // 4. RPOP without count and with count
    #[tokio::test]
    async fn test_rpop() {
        let store = DataStore::new();
        let rpush = RPushCommand::new(store.clone());
        let rpop = RPopCommand::new(store.clone());

        rpush
            .execute(vec![bulk("k"), bulk("a"), bulk("b"), bulk("c")])
            .await
            .unwrap();

        // RPOP without count
        let res = rpop.execute(vec![bulk("k")]).await.unwrap();
        assert_eq!(res, RespValue::BulkString(Some(b"c".to_vec())));

        // RPOP with count=2 from remaining [a, b]
        let res = rpop.execute(vec![bulk("k"), bulk("2")]).await.unwrap();
        assert_eq!(
            res,
            RespValue::Array(Some(vec![
                RespValue::BulkString(Some(b"b".to_vec())),
                RespValue::BulkString(Some(b"a".to_vec())),
            ]))
        );

        // RPOP from now-empty key
        let res = rpop.execute(vec![bulk("k")]).await.unwrap();
        assert_eq!(res, RespValue::BulkString(None));
    }

    // 5. LRANGE with various indices including negative
    #[tokio::test]
    async fn test_lrange() {
        let store = DataStore::new();
        let rpush = RPushCommand::new(store.clone());
        let lrange = LRangeCommand::new(store.clone());

        // list = [a, b, c, d, e]
        rpush
            .execute(vec![
                bulk("k"),
                bulk("a"),
                bulk("b"),
                bulk("c"),
                bulk("d"),
                bulk("e"),
            ])
            .await
            .unwrap();

        // Positive range: 1..3
        let res = lrange
            .execute(vec![bulk("k"), bulk("1"), bulk("3")])
            .await
            .unwrap();
        assert_eq!(
            res,
            RespValue::Array(Some(vec![bulk("b"), bulk("c"), bulk("d")]))
        );

        // Negative range: last two elements
        let res = lrange
            .execute(vec![bulk("k"), bulk("-2"), bulk("-1")])
            .await
            .unwrap();
        assert_eq!(res, RespValue::Array(Some(vec![bulk("d"), bulk("e")])));

        // Out of range returns empty array
        let res = lrange
            .execute(vec![bulk("k"), bulk("10"), bulk("20")])
            .await
            .unwrap();
        assert_eq!(res, RespValue::Array(Some(vec![])));

        // Missing key returns empty array
        let res = lrange
            .execute(vec![bulk("nope"), bulk("0"), bulk("-1")])
            .await
            .unwrap();
        assert_eq!(res, RespValue::Array(Some(vec![])));
    }

    // 6. LLEN for existing and missing key
    #[tokio::test]
    async fn test_llen() {
        let store = DataStore::new();
        let rpush = RPushCommand::new(store.clone());
        let llen = LLenCommand::new(store.clone());

        // Missing key => 0
        let res = llen.execute(vec![bulk("k")]).await.unwrap();
        assert_eq!(res, RespValue::Integer(0));

        rpush
            .execute(vec![bulk("k"), bulk("a"), bulk("b"), bulk("c")])
            .await
            .unwrap();

        let res = llen.execute(vec![bulk("k")]).await.unwrap();
        assert_eq!(res, RespValue::Integer(3));
    }

    // 7. LINDEX with positive and negative indices
    #[tokio::test]
    async fn test_lindex() {
        let store = DataStore::new();
        let rpush = RPushCommand::new(store.clone());
        let lindex = LIndexCommand::new(store.clone());

        // list = [a, b, c]
        rpush
            .execute(vec![bulk("k"), bulk("a"), bulk("b"), bulk("c")])
            .await
            .unwrap();

        // Positive index
        let res = lindex.execute(vec![bulk("k"), bulk("0")]).await.unwrap();
        assert_eq!(res, RespValue::BulkString(Some(b"a".to_vec())));

        let res = lindex.execute(vec![bulk("k"), bulk("2")]).await.unwrap();
        assert_eq!(res, RespValue::BulkString(Some(b"c".to_vec())));

        // Negative index: -1 = last
        let res = lindex.execute(vec![bulk("k"), bulk("-1")]).await.unwrap();
        assert_eq!(res, RespValue::BulkString(Some(b"c".to_vec())));

        // Out of range returns nil
        let res = lindex.execute(vec![bulk("k"), bulk("10")]).await.unwrap();
        assert_eq!(res, RespValue::BulkString(None));
    }

    // 8. LSET at valid and invalid index
    #[tokio::test]
    async fn test_lset() {
        let store = DataStore::new();
        let rpush = RPushCommand::new(store.clone());
        let lset = LSetCommand::new(store.clone());
        let lindex = LIndexCommand::new(store.clone());

        // list = [a, b, c]
        rpush
            .execute(vec![bulk("k"), bulk("a"), bulk("b"), bulk("c")])
            .await
            .unwrap();

        // Valid LSET at index 1
        let res = lset
            .execute(vec![bulk("k"), bulk("1"), bulk("B")])
            .await
            .unwrap();
        assert_eq!(res, RespValue::SimpleString("OK".to_string()));

        let res = lindex.execute(vec![bulk("k"), bulk("1")]).await.unwrap();
        assert_eq!(res, RespValue::BulkString(Some(b"B".to_vec())));

        // LSET with negative index
        let res = lset
            .execute(vec![bulk("k"), bulk("-1"), bulk("C")])
            .await
            .unwrap();
        assert_eq!(res, RespValue::SimpleString("OK".to_string()));

        // Out of range index
        let res = lset
            .execute(vec![bulk("k"), bulk("99"), bulk("x")])
            .await
            .unwrap();
        assert!(matches!(res, RespValue::Error(_)));

        // Non-existent key
        let res = lset
            .execute(vec![bulk("nope"), bulk("0"), bulk("x")])
            .await
            .unwrap();
        assert!(matches!(res, RespValue::Error(_)));
    }

    // 9. LTRIM keeps only the specified range
    #[tokio::test]
    async fn test_ltrim() {
        let store = DataStore::new();
        let rpush = RPushCommand::new(store.clone());
        let ltrim = LTrimCommand::new(store.clone());
        let lrange = LRangeCommand::new(store.clone());

        // list = [a, b, c, d, e]
        rpush
            .execute(vec![
                bulk("k"),
                bulk("a"),
                bulk("b"),
                bulk("c"),
                bulk("d"),
                bulk("e"),
            ])
            .await
            .unwrap();

        // LTRIM 1 3 => keep [b, c, d]
        let res = ltrim
            .execute(vec![bulk("k"), bulk("1"), bulk("3")])
            .await
            .unwrap();
        assert_eq!(res, RespValue::SimpleString("OK".to_string()));

        let res = lrange
            .execute(vec![bulk("k"), bulk("0"), bulk("-1")])
            .await
            .unwrap();
        assert_eq!(
            res,
            RespValue::Array(Some(vec![bulk("b"), bulk("c"), bulk("d")]))
        );
    }

    // 10. LINSERT BEFORE and AFTER
    #[tokio::test]
    async fn test_linsert_before_after() {
        let store = DataStore::new();
        let rpush = RPushCommand::new(store.clone());
        let linsert = LInsertCommand::new(store.clone());
        let lrange = LRangeCommand::new(store.clone());

        // list = [a, b, c]
        rpush
            .execute(vec![bulk("k"), bulk("a"), bulk("b"), bulk("c")])
            .await
            .unwrap();

        // LINSERT BEFORE "b" "x"  =>  [a, x, b, c]
        let res = linsert
            .execute(vec![bulk("k"), bulk("BEFORE"), bulk("b"), bulk("x")])
            .await
            .unwrap();
        assert_eq!(res, RespValue::Integer(4));

        // LINSERT AFTER "b" "y"  =>  [a, x, b, y, c]
        let res = linsert
            .execute(vec![bulk("k"), bulk("AFTER"), bulk("b"), bulk("y")])
            .await
            .unwrap();
        assert_eq!(res, RespValue::Integer(5));

        let res = lrange
            .execute(vec![bulk("k"), bulk("0"), bulk("-1")])
            .await
            .unwrap();
        assert_eq!(
            res,
            RespValue::Array(Some(vec![
                bulk("a"),
                bulk("x"),
                bulk("b"),
                bulk("y"),
                bulk("c"),
            ]))
        );

        // Pivot not found returns -1
        let res = linsert
            .execute(vec![bulk("k"), bulk("BEFORE"), bulk("zzz"), bulk("w")])
            .await
            .unwrap();
        assert_eq!(res, RespValue::Integer(-1));

        // Missing key returns 0
        let res = linsert
            .execute(vec![bulk("nope"), bulk("BEFORE"), bulk("a"), bulk("w")])
            .await
            .unwrap();
        assert_eq!(res, RespValue::Integer(0));
    }

    // 11. LREM with positive count (remove from head)
    #[tokio::test]
    async fn test_lrem_positive() {
        let store = DataStore::new();
        let rpush = RPushCommand::new(store.clone());
        let lrem = LRemCommand::new(store.clone());
        let lrange = LRangeCommand::new(store.clone());

        // list = [a, b, a, c, a]
        rpush
            .execute(vec![
                bulk("k"),
                bulk("a"),
                bulk("b"),
                bulk("a"),
                bulk("c"),
                bulk("a"),
            ])
            .await
            .unwrap();

        // LREM k 2 a  => remove first 2 "a" from head => [b, c, a]
        let res = lrem
            .execute(vec![bulk("k"), bulk("2"), bulk("a")])
            .await
            .unwrap();
        assert_eq!(res, RespValue::Integer(2));

        let res = lrange
            .execute(vec![bulk("k"), bulk("0"), bulk("-1")])
            .await
            .unwrap();
        assert_eq!(
            res,
            RespValue::Array(Some(vec![bulk("b"), bulk("c"), bulk("a")]))
        );
    }

    // 12. LREM with count=0 (remove all occurrences)
    #[tokio::test]
    async fn test_lrem_zero() {
        let store = DataStore::new();
        let rpush = RPushCommand::new(store.clone());
        let lrem = LRemCommand::new(store.clone());
        let lrange = LRangeCommand::new(store.clone());

        // list = [a, b, a, c, a]
        rpush
            .execute(vec![
                bulk("k"),
                bulk("a"),
                bulk("b"),
                bulk("a"),
                bulk("c"),
                bulk("a"),
            ])
            .await
            .unwrap();

        // LREM k 0 a  => remove ALL "a" => [b, c]
        let res = lrem
            .execute(vec![bulk("k"), bulk("0"), bulk("a")])
            .await
            .unwrap();
        assert_eq!(res, RespValue::Integer(3));

        let res = lrange
            .execute(vec![bulk("k"), bulk("0"), bulk("-1")])
            .await
            .unwrap();
        assert_eq!(res, RespValue::Array(Some(vec![bulk("b"), bulk("c")])));
    }

    // 13. LPOS basic (find position of an element)
    #[tokio::test]
    async fn test_lpos() {
        let store = DataStore::new();
        let rpush = RPushCommand::new(store.clone());
        let lpos = LPosCommand::new(store.clone());

        // list = [a, b, c, b, d]
        rpush
            .execute(vec![
                bulk("k"),
                bulk("a"),
                bulk("b"),
                bulk("c"),
                bulk("b"),
                bulk("d"),
            ])
            .await
            .unwrap();

        // Basic LPOS: first occurrence of "b" is at index 1
        let res = lpos.execute(vec![bulk("k"), bulk("b")]).await.unwrap();
        assert_eq!(res, RespValue::Integer(1));

        // LPOS with COUNT 0 => all occurrences
        let res = lpos
            .execute(vec![bulk("k"), bulk("b"), bulk("COUNT"), bulk("0")])
            .await
            .unwrap();
        assert_eq!(
            res,
            RespValue::Array(Some(vec![RespValue::Integer(1), RespValue::Integer(3),]))
        );

        // LPOS with RANK 2 => second occurrence of "b" at index 3
        let res = lpos
            .execute(vec![bulk("k"), bulk("b"), bulk("RANK"), bulk("2")])
            .await
            .unwrap();
        assert_eq!(res, RespValue::Integer(3));

        // Element not found returns nil
        let res = lpos.execute(vec![bulk("k"), bulk("z")]).await.unwrap();
        assert_eq!(res, RespValue::BulkString(None));
    }

    // 14. LPUSHX/RPUSHX on existing and missing key
    #[tokio::test]
    async fn test_lpushx_rpushx() {
        let store = DataStore::new();
        let rpush = RPushCommand::new(store.clone());
        let lpushx = LPushXCommand::new(store.clone());
        let rpushx = RPushXCommand::new(store.clone());
        let lrange = LRangeCommand::new(store.clone());

        // LPUSHX on missing key does nothing, returns 0
        let res = lpushx.execute(vec![bulk("k"), bulk("x")]).await.unwrap();
        assert_eq!(res, RespValue::Integer(0));

        // RPUSHX on missing key does nothing, returns 0
        let res = rpushx.execute(vec![bulk("k"), bulk("x")]).await.unwrap();
        assert_eq!(res, RespValue::Integer(0));

        // Create the list first: [a, b]
        rpush
            .execute(vec![bulk("k"), bulk("a"), bulk("b")])
            .await
            .unwrap();

        // LPUSHX on existing key: [x, a, b]
        let res = lpushx.execute(vec![bulk("k"), bulk("x")]).await.unwrap();
        assert_eq!(res, RespValue::Integer(3));

        // RPUSHX on existing key: [x, a, b, y]
        let res = rpushx.execute(vec![bulk("k"), bulk("y")]).await.unwrap();
        assert_eq!(res, RespValue::Integer(4));

        let res = lrange
            .execute(vec![bulk("k"), bulk("0"), bulk("-1")])
            .await
            .unwrap();
        assert_eq!(
            res,
            RespValue::Array(Some(vec![bulk("x"), bulk("a"), bulk("b"), bulk("y"),]))
        );
    }

    // 15. LMOVE source LEFT -> dest RIGHT
    #[tokio::test]
    async fn test_lmove() {
        let store = DataStore::new();
        let rpush = RPushCommand::new(store.clone());
        let lmove = LMoveCommand::new(store.clone());
        let lrange = LRangeCommand::new(store.clone());

        // source = [a, b, c]
        rpush
            .execute(vec![bulk("src"), bulk("a"), bulk("b"), bulk("c")])
            .await
            .unwrap();

        // dest = [x]
        rpush.execute(vec![bulk("dst"), bulk("x")]).await.unwrap();

        // LMOVE src dst LEFT RIGHT => pops "a" from src left, pushes to dst right
        let res = lmove
            .execute(vec![bulk("src"), bulk("dst"), bulk("LEFT"), bulk("RIGHT")])
            .await
            .unwrap();
        assert_eq!(res, RespValue::BulkString(Some(b"a".to_vec())));

        // src = [b, c]
        let res = lrange
            .execute(vec![bulk("src"), bulk("0"), bulk("-1")])
            .await
            .unwrap();
        assert_eq!(res, RespValue::Array(Some(vec![bulk("b"), bulk("c")])));

        // dst = [x, a]
        let res = lrange
            .execute(vec![bulk("dst"), bulk("0"), bulk("-1")])
            .await
            .unwrap();
        assert_eq!(res, RespValue::Array(Some(vec![bulk("x"), bulk("a")])));

        // LMOVE src dst RIGHT LEFT => pops "c" from src right, pushes to dst left
        let res = lmove
            .execute(vec![bulk("src"), bulk("dst"), bulk("RIGHT"), bulk("LEFT")])
            .await
            .unwrap();
        assert_eq!(res, RespValue::BulkString(Some(b"c".to_vec())));

        // src = [b]
        let res = lrange
            .execute(vec![bulk("src"), bulk("0"), bulk("-1")])
            .await
            .unwrap();
        assert_eq!(res, RespValue::Array(Some(vec![bulk("b")])));

        // dst = [c, x, a]
        let res = lrange
            .execute(vec![bulk("dst"), bulk("0"), bulk("-1")])
            .await
            .unwrap();
        assert_eq!(
            res,
            RespValue::Array(Some(vec![bulk("c"), bulk("x"), bulk("a")]))
        );

        // LMOVE from missing key returns nil
        let res = lmove
            .execute(vec![bulk("nope"), bulk("dst"), bulk("LEFT"), bulk("RIGHT")])
            .await
            .unwrap();
        assert_eq!(res, RespValue::BulkString(None));
    }

    fn raw(b: &[u8]) -> RespValue {
        RespValue::BulkString(Some(b.to_vec()))
    }

    #[tokio::test]
    async fn test_binary_safe_elements() {
        let store = DataStore::new();
        let rpush = RPushCommand::new(store.clone());
        let lpop = LPopCommand::new(store.clone());
        let lrange = LRangeCommand::new(store.clone());
        let lpos = LPosCommand::new(store.clone());
        let lrem = LRemCommand::new(store.clone());

        rpush
            .execute(vec![
                raw(b"k\xff"),
                raw(b"\xff\xfe"),
                raw(b"\x00a"),
                raw(b"\xfe\xff"),
            ])
            .await
            .unwrap();
        assert_eq!(
            store.lists.read().await.get(&b"k\xff".to_vec()).unwrap()[0],
            b"\xff\xfe".to_vec()
        );

        let res = lrange
            .execute(vec![raw(b"k\xff"), bulk("0"), bulk("-1")])
            .await
            .unwrap();
        assert_eq!(
            res,
            RespValue::Array(Some(vec![
                raw(b"\xff\xfe"),
                raw(b"\x00a"),
                raw(b"\xfe\xff")
            ]))
        );

        // Invalid UTF-8 sequences must not collapse into the same value
        let res = lpos
            .execute(vec![raw(b"k\xff"), raw(b"\xfe\xff")])
            .await
            .unwrap();
        assert_eq!(res, RespValue::Integer(2));
        let res = lrem
            .execute(vec![raw(b"k\xff"), bulk("0"), raw(b"\xfe\xff")])
            .await
            .unwrap();
        assert_eq!(res, RespValue::Integer(1));

        let res = lpop.execute(vec![raw(b"k\xff")]).await.unwrap();
        assert_eq!(res, raw(b"\xff\xfe"));
    }

    #[tokio::test]
    async fn test_extreme_indices_do_not_panic() {
        let store = DataStore::new();
        let rpush = RPushCommand::new(store.clone());
        let lrange = LRangeCommand::new(store.clone());
        let lindex = LIndexCommand::new(store.clone());
        let lset = LSetCommand::new(store.clone());
        let ltrim = LTrimCommand::new(store.clone());
        let min = i64::MIN.to_string();
        let max = i64::MAX.to_string();

        rpush
            .execute(vec![bulk("k"), bulk("a"), bulk("b"), bulk("c")])
            .await
            .unwrap();

        let res = lrange
            .execute(vec![bulk("k"), bulk(&min), bulk(&max)])
            .await
            .unwrap();
        assert_eq!(
            res,
            RespValue::Array(Some(vec![bulk("a"), bulk("b"), bulk("c")]))
        );
        let res = lrange
            .execute(vec![bulk("k"), bulk(&max), bulk(&min)])
            .await
            .unwrap();
        assert_eq!(res, RespValue::Array(Some(vec![])));

        for idx in [&min, &max] {
            let res = lindex.execute(vec![bulk("k"), bulk(idx)]).await.unwrap();
            assert_eq!(res, RespValue::BulkString(None));
            let res = lset
                .execute(vec![bulk("k"), bulk(idx), bulk("x")])
                .await
                .unwrap();
            assert!(matches!(res, RespValue::Error(_)));
        }

        let res = ltrim
            .execute(vec![bulk("k"), bulk(&min), bulk(&max)])
            .await
            .unwrap();
        assert_eq!(res, RespValue::SimpleString("OK".to_string()));
        assert_eq!(
            store.lists.read().await.get(&b"k".to_vec()).unwrap().len(),
            3
        );

        let res = ltrim
            .execute(vec![bulk("k"), bulk(&max), bulk(&max)])
            .await
            .unwrap();
        assert_eq!(res, RespValue::SimpleString("OK".to_string()));
        assert!(store.lists.read().await.is_empty());
    }

    #[tokio::test]
    async fn test_pop_count_extremes() {
        let store = DataStore::new();
        let rpush = RPushCommand::new(store.clone());
        let lpop = LPopCommand::new(store.clone());
        let rpop = RPopCommand::new(store.clone());

        rpush
            .execute(vec![bulk("k"), bulk("a"), bulk("b"), bulk("c")])
            .await
            .unwrap();

        for count in ["-1", "abc", &i64::MIN.to_string()] {
            let res = lpop.execute(vec![bulk("k"), bulk(count)]).await.unwrap();
            assert!(matches!(res, RespValue::Error(_)));
            let res = rpop.execute(vec![bulk("k"), bulk(count)]).await.unwrap();
            assert!(matches!(res, RespValue::Error(_)));
        }

        let res = lpop.execute(vec![bulk("k"), bulk("0")]).await.unwrap();
        assert_eq!(res, RespValue::Array(Some(vec![])));

        let res = rpop
            .execute(vec![bulk("k"), bulk(&i64::MAX.to_string())])
            .await
            .unwrap();
        assert_eq!(
            res,
            RespValue::Array(Some(vec![bulk("c"), bulk("b"), bulk("a")]))
        );
        assert!(store.lists.read().await.is_empty());
    }

    #[tokio::test]
    async fn test_lrem_extreme_counts() {
        let store = DataStore::new();
        let rpush = RPushCommand::new(store.clone());
        let lrem = LRemCommand::new(store.clone());
        let lrange = LRangeCommand::new(store.clone());

        rpush
            .execute(vec![bulk("k"), bulk("a"), bulk("b"), bulk("a"), bulk("a")])
            .await
            .unwrap();

        // Negative count removes from the tail
        let res = lrem
            .execute(vec![bulk("k"), bulk("-2"), bulk("a")])
            .await
            .unwrap();
        assert_eq!(res, RespValue::Integer(2));
        let res = lrange
            .execute(vec![bulk("k"), bulk("0"), bulk("-1")])
            .await
            .unwrap();
        assert_eq!(res, RespValue::Array(Some(vec![bulk("a"), bulk("b")])));

        let res = lrem
            .execute(vec![bulk("k"), bulk(&i64::MIN.to_string()), bulk("a")])
            .await
            .unwrap();
        assert_eq!(res, RespValue::Integer(1));
        let res = lrem
            .execute(vec![bulk("k"), bulk(&i64::MAX.to_string()), bulk("b")])
            .await
            .unwrap();
        assert_eq!(res, RespValue::Integer(1));
        assert!(store.lists.read().await.is_empty());
    }

    #[tokio::test]
    async fn test_lpos_options() {
        let store = DataStore::new();
        let rpush = RPushCommand::new(store.clone());
        let lpos = LPosCommand::new(store.clone());

        // list = [a, b, a, b, a]
        rpush
            .execute(vec![
                bulk("k"),
                bulk("a"),
                bulk("b"),
                bulk("a"),
                bulk("b"),
                bulk("a"),
            ])
            .await
            .unwrap();

        let res = lpos
            .execute(vec![bulk("k"), bulk("a"), bulk("RANK"), bulk("-1")])
            .await
            .unwrap();
        assert_eq!(res, RespValue::Integer(4));

        let res = lpos
            .execute(vec![
                bulk("k"),
                bulk("a"),
                bulk("RANK"),
                bulk("-2"),
                bulk("COUNT"),
                bulk("0"),
            ])
            .await
            .unwrap();
        assert_eq!(
            res,
            RespValue::Array(Some(vec![RespValue::Integer(2), RespValue::Integer(0)]))
        );

        let res = lpos
            .execute(vec![
                bulk("k"),
                bulk("a"),
                bulk("COUNT"),
                bulk("0"),
                bulk("MAXLEN"),
                bulk("3"),
            ])
            .await
            .unwrap();
        assert_eq!(
            res,
            RespValue::Array(Some(vec![RespValue::Integer(0), RespValue::Integer(2)]))
        );

        let max = i64::MAX.to_string();
        let min_plus_one = (i64::MIN + 1).to_string();
        for rank in [max.as_str(), min_plus_one.as_str()] {
            let res = lpos
                .execute(vec![
                    bulk("k"),
                    bulk("a"),
                    bulk("RANK"),
                    bulk(rank),
                    bulk("COUNT"),
                    bulk(&max),
                    bulk("MAXLEN"),
                    bulk(&max),
                ])
                .await
                .unwrap();
            assert_eq!(res, RespValue::Array(Some(vec![])));
        }

        let invalid: [&[&str]; 7] = [
            &["RANK", "0"],
            &["RANK", "-9223372036854775808"],
            &["COUNT", "-1"],
            &["MAXLEN", "-1"],
            &["RANK"],
            &["RANK", "x"],
            &["FOO", "1"],
        ];
        for opts in invalid {
            let mut args = vec![bulk("k"), bulk("a")];
            args.extend(opts.iter().map(|o| bulk(o)));
            let res = lpos.execute(args).await.unwrap();
            assert!(matches!(res, RespValue::Error(_)), "{:?}", opts);
        }
    }

    #[tokio::test]
    async fn test_lmove_removes_empty_source() {
        let store = DataStore::new();
        let rpush = RPushCommand::new(store.clone());
        let lmove = LMoveCommand::new(store.clone());

        rpush.execute(vec![bulk("src"), bulk("a")]).await.unwrap();

        // Invalid direction must not pop anything
        let res = lmove
            .execute(vec![bulk("src"), bulk("dst"), bulk("LEFT"), bulk("UP")])
            .await
            .unwrap();
        assert!(matches!(res, RespValue::Error(_)));
        assert_eq!(
            store
                .lists
                .read()
                .await
                .get(&b"src".to_vec())
                .unwrap()
                .len(),
            1
        );

        let res = lmove
            .execute(vec![bulk("src"), bulk("dst"), bulk("LEFT"), bulk("LEFT")])
            .await
            .unwrap();
        assert_eq!(res, bulk("a"));
        let lists = store.lists.read().await;
        assert!(!lists.contains_key(&b"src".to_vec()));
        assert_eq!(lists.get(&b"dst".to_vec()).unwrap(), &vec![b"a".to_vec()]);
        drop(lists);

        // Rotating a single-element list onto itself keeps it
        let res = lmove
            .execute(vec![bulk("dst"), bulk("dst"), bulk("RIGHT"), bulk("LEFT")])
            .await
            .unwrap();
        assert_eq!(res, bulk("a"));
        assert_eq!(
            store
                .lists
                .read()
                .await
                .get(&b"dst".to_vec())
                .unwrap()
                .len(),
            1
        );
    }

    #[tokio::test]
    async fn test_push_invalid_value_creates_nothing() {
        let store = DataStore::new();
        let lpush = LPushCommand::new(store.clone());

        let res = lpush
            .execute(vec![bulk("k"), RespValue::BulkString(None)])
            .await
            .unwrap();
        assert!(matches!(res, RespValue::Error(_)));
        assert!(store.lists.read().await.is_empty());
    }

    #[tokio::test]
    async fn test_large_list_both_ends() {
        let store = DataStore::new();
        let lpush = LPushCommand::new(store.clone());
        let rpush = RPushCommand::new(store.clone());
        let lpop = LPopCommand::new(store.clone());
        let rpop = RPopCommand::new(store.clone());
        for i in 0..20_000 {
            let v = i.to_string();
            lpush.execute(vec![bulk("big"), bulk(&v)]).await.unwrap();
            rpush.execute(vec![bulk("big"), bulk(&v)]).await.unwrap();
        }
        assert_eq!(
            store
                .lists
                .read()
                .await
                .get(b"big".as_slice())
                .unwrap()
                .len(),
            40_000
        );
        for i in (0..20_000).rev() {
            let v = i.to_string();
            assert_eq!(lpop.execute(vec![bulk("big")]).await.unwrap(), bulk(&v));
            assert_eq!(rpop.execute(vec![bulk("big")]).await.unwrap(), bulk(&v));
        }
        assert!(store.lists.read().await.is_empty());
    }
}
