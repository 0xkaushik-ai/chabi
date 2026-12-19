use crate::commands::{arg_bytes, arg_str, bulk, glob_match, parse_f64, parse_i64, CommandHandler};
use crate::resp::RespValue;
use crate::storage::DataStore;
use crate::Result;
use async_trait::async_trait;
use ordered_float::OrderedFloat;
use serde::ser::SerializeStruct;
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use std::collections::{BTreeMap, HashMap};

type ScoredMember = (OrderedFloat<f64>, Vec<u8>);

#[derive(Clone, Debug, Default)]
pub struct SortedSet {
    pub scores: HashMap<Vec<u8>, f64>,
    pub members: BTreeMap<ScoredMember, ()>,
}

// Maps are written as pair sequences so that JSON (string-only map keys) works too.
struct PairSeq<'a, M>(&'a M);

impl<'a, M> Serialize for PairSeq<'a, M>
where
    &'a M: IntoIterator,
    <&'a M as IntoIterator>::Item: Serialize,
{
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        serializer.collect_seq(self.0)
    }
}

impl Serialize for SortedSet {
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        let mut state = serializer.serialize_struct("SortedSet", 2)?;
        state.serialize_field("scores", &PairSeq(&self.scores))?;
        state.serialize_field("members", &PairSeq(&self.members))?;
        state.end()
    }
}

#[derive(Deserialize)]
#[serde(rename = "SortedSet")]
struct SortedSetRepr {
    scores: Vec<(Vec<u8>, f64)>,
    #[serde(rename = "members")]
    _members: Vec<(ScoredMember, ())>,
}

impl<'de> Deserialize<'de> for SortedSet {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> std::result::Result<Self, D::Error> {
        let repr = SortedSetRepr::deserialize(deserializer)?;
        let mut zset = SortedSet::new();
        for (member, score) in repr.scores {
            zset.insert(member, score);
        }
        Ok(zset)
    }
}

impl SortedSet {
    pub fn new() -> Self {
        SortedSet {
            scores: HashMap::new(),
            members: BTreeMap::new(),
        }
    }

    pub fn insert(&mut self, member: Vec<u8>, score: f64) -> bool {
        let is_new = if let Some(&old_score) = self.scores.get(&member) {
            self.members
                .remove(&(OrderedFloat(old_score), member.clone()));
            false
        } else {
            true
        };
        self.scores.insert(member.clone(), score);
        self.members.insert((OrderedFloat(score), member), ());
        is_new
    }

    pub fn remove(&mut self, member: &[u8]) -> bool {
        if let Some(score) = self.scores.remove(member) {
            self.members.remove(&(OrderedFloat(score), member.to_vec()));
            true
        } else {
            false
        }
    }

    pub fn score(&self, member: &[u8]) -> Option<f64> {
        self.scores.get(member).copied()
    }

    pub fn len(&self) -> usize {
        self.scores.len()
    }

    pub fn is_empty(&self) -> bool {
        self.scores.is_empty()
    }

    pub fn rank(&self, member: &[u8]) -> Option<usize> {
        let score = self.scores.get(member)?;
        let target = (OrderedFloat(*score), member.to_vec());
        Some(self.members.range(..&target).count())
    }

    pub fn rev_rank(&self, member: &[u8]) -> Option<usize> {
        let rank = self.rank(member)?;
        Some(self.len() - 1 - rank)
    }

    /// Resolves Redis-style start/stop indices to a `(skip, take)` pair.
    fn index_window(&self, start: i64, stop: i64) -> Option<(usize, usize)> {
        let len = self.len() as i64;
        let s = if start < 0 {
            (len + start).max(0)
        } else {
            start
        };
        let e = if stop < 0 {
            len + stop
        } else {
            stop.min(len - 1)
        };
        if s > e || s >= len {
            return None;
        }
        Some((s as usize, (e - s + 1) as usize))
    }

    pub fn range_by_index(&self, start: i64, stop: i64) -> Vec<(Vec<u8>, f64)> {
        let Some((skip, take)) = self.index_window(start, stop) else {
            return vec![];
        };
        self.members
            .keys()
            .skip(skip)
            .take(take)
            .map(|(score, member)| (member.clone(), score.0))
            .collect()
    }

    pub fn rev_range_by_index(&self, start: i64, stop: i64) -> Vec<(Vec<u8>, f64)> {
        let Some((skip, take)) = self.index_window(start, stop) else {
            return vec![];
        };
        self.members
            .keys()
            .rev()
            .skip(skip)
            .take(take)
            .map(|(score, member)| (member.clone(), score.0))
            .collect()
    }

    fn bounded(
        &self,
        min: ScoreBound,
        max: ScoreBound,
    ) -> impl Iterator<Item = (&Vec<u8>, f64)> + '_ {
        self.members
            .range((OrderedFloat(min.value), Vec::new())..)
            .map(|((score, member), _)| (member, score.0))
            .skip_while(move |(_, score)| min.exclusive && *score <= min.value)
            .take_while(move |(_, score)| {
                if max.exclusive {
                    *score < max.value
                } else {
                    *score <= max.value
                }
            })
    }

    fn range_by_bounds(&self, min: ScoreBound, max: ScoreBound) -> Vec<(Vec<u8>, f64)> {
        self.bounded(min, max)
            .map(|(member, score)| (member.clone(), score))
            .collect()
    }

    pub fn range_by_score(&self, min: f64, max: f64) -> Vec<(Vec<u8>, f64)> {
        self.range_by_bounds(ScoreBound::inclusive(min), ScoreBound::inclusive(max))
    }

    pub fn count_in_score_range(&self, min: f64, max: f64) -> usize {
        self.bounded(ScoreBound::inclusive(min), ScoreBound::inclusive(max))
            .count()
    }

    pub fn pop_min(&mut self, count: usize) -> Vec<(Vec<u8>, f64)> {
        let mut result = Vec::new();
        for _ in 0..count {
            match self.members.pop_first() {
                Some(((score, member), _)) => {
                    self.scores.remove(&member);
                    result.push((member, score.0));
                }
                None => break,
            }
        }
        result
    }

    pub fn pop_max(&mut self, count: usize) -> Vec<(Vec<u8>, f64)> {
        let mut result = Vec::new();
        for _ in 0..count {
            match self.members.pop_last() {
                Some(((score, member), _)) => {
                    self.scores.remove(&member);
                    result.push((member, score.0));
                }
                None => break,
            }
        }
        result
    }
}

fn format_score(s: f64) -> String {
    if s.fract() == 0.0 && s.abs() < 1e17 {
        format!("{:.0}", s)
    } else {
        format!("{}", s)
    }
}

fn score_to_resp(member: &[u8], score: f64, withscores: bool) -> Vec<RespValue> {
    let mut v = vec![bulk(member.to_vec())];
    if withscores {
        v.push(bulk(format_score(score).into_bytes()));
    }
    v
}

fn pairs_to_resp(items: &[(Vec<u8>, f64)], withscores: bool) -> RespValue {
    let mut result = Vec::with_capacity(items.len() * if withscores { 2 } else { 1 });
    for (member, score) in items {
        result.extend(score_to_resp(member, *score, withscores));
    }
    RespValue::Array(Some(result))
}

/// Count argument that must be a non-negative integer.
fn parse_positive_count(val: &RespValue) -> std::result::Result<usize, RespValue> {
    match arg_bytes(val).as_deref().and_then(parse_i64) {
        Some(n) if n >= 0 => Ok(usize::try_from(n).unwrap_or(usize::MAX)),
        Some(_) => Err(RespValue::Error(
            "ERR value is out of range, must be positive".to_string(),
        )),
        None => Err(RespValue::Error(
            "ERR value is not an integer or out of range".to_string(),
        )),
    }
}

/// LIMIT offset count: a negative offset yields nothing, a negative count means no limit.
fn apply_limit(items: Vec<(Vec<u8>, f64)>, limit: Option<(i64, i64)>) -> Vec<(Vec<u8>, f64)> {
    match limit {
        None => items,
        Some((offset, _)) if offset < 0 => vec![],
        Some((offset, count)) => {
            let iter = items
                .into_iter()
                .skip(usize::try_from(offset).unwrap_or(usize::MAX));
            if count < 0 {
                iter.collect()
            } else {
                iter.take(usize::try_from(count).unwrap_or(usize::MAX))
                    .collect()
            }
        }
    }
}

fn parse_limit_args(offset: &RespValue, count: &RespValue) -> Option<(i64, i64)> {
    let offset = arg_bytes(offset).as_deref().and_then(parse_i64)?;
    let count = arg_bytes(count).as_deref().and_then(parse_i64)?;
    Some((offset, count))
}

// --- ZADD ---

#[derive(Clone)]
pub struct ZAddCommand {
    store: DataStore,
}

impl ZAddCommand {
    pub fn new(store: DataStore) -> Self {
        ZAddCommand { store }
    }
}

#[async_trait]
impl CommandHandler for ZAddCommand {
    async fn execute(&self, args: Vec<RespValue>) -> Result<RespValue> {
        if args.len() < 3 {
            return Ok(RespValue::Error(
                "ERR wrong number of arguments for 'zadd' command".to_string(),
            ));
        }
        let key = match arg_bytes(&args[0]) {
            Some(k) => k,
            None => return Ok(RespValue::Error("ERR invalid key".to_string())),
        };

        let mut nx = false;
        let mut xx = false;
        let mut gt = false;
        let mut lt = false;
        let mut ch = false;
        let mut i = 1;

        // Parse flags
        while i < args.len() {
            let maybe_flag = arg_str(&args[i]).map(|s| s.to_uppercase());
            match maybe_flag.as_deref() {
                Some("NX") => {
                    nx = true;
                    i += 1;
                }
                Some("XX") => {
                    xx = true;
                    i += 1;
                }
                Some("GT") => {
                    gt = true;
                    i += 1;
                }
                Some("LT") => {
                    lt = true;
                    i += 1;
                }
                Some("CH") => {
                    ch = true;
                    i += 1;
                }
                _ => break,
            }
        }

        // Remaining args are score member pairs
        if !(args.len() - i).is_multiple_of(2) || args.len() - i == 0 {
            return Ok(RespValue::Error(
                "ERR wrong number of arguments for 'zadd' command".to_string(),
            ));
        }

        let mut pairs = Vec::with_capacity((args.len() - i) / 2);
        for [score_arg, member_arg] in args[i..].as_chunks::<2>().0 {
            let score = match arg_bytes(score_arg).as_deref().and_then(parse_f64) {
                Some(v) => v,
                None => {
                    return Ok(RespValue::Error(
                        "ERR value is not a valid float".to_string(),
                    ))
                }
            };
            let member = match arg_bytes(member_arg) {
                Some(m) => m,
                None => return Ok(RespValue::Error("ERR invalid member".to_string())),
            };
            pairs.push((score, member));
        }

        let mut store = self.store.sorted_sets.write().await;
        let zset = store.entry(key.clone()).or_default();
        let mut added = 0i64;
        let mut changed = 0i64;

        for (score, member) in pairs {
            let existing_score = zset.score(&member);

            if nx && existing_score.is_some() {
                continue;
            }
            if xx && existing_score.is_none() {
                continue;
            }

            let should_update = match existing_score {
                Some(old) => !(gt && score <= old || lt && score >= old),
                None => true,
            };

            if should_update {
                let is_new = zset.insert(member, score);
                if is_new {
                    added += 1;
                } else {
                    changed += 1;
                }
            }
        }
        if zset.is_empty() {
            store.remove(&key);
        }

        if ch {
            Ok(RespValue::Integer(added + changed))
        } else {
            Ok(RespValue::Integer(added))
        }
    }
}

// --- ZREM ---

#[derive(Clone)]
pub struct ZRemCommand {
    store: DataStore,
}

impl ZRemCommand {
    pub fn new(store: DataStore) -> Self {
        ZRemCommand { store }
    }
}

#[async_trait]
impl CommandHandler for ZRemCommand {
    async fn execute(&self, args: Vec<RespValue>) -> Result<RespValue> {
        if args.len() < 2 {
            return Ok(RespValue::Error(
                "ERR wrong number of arguments for 'zrem' command".to_string(),
            ));
        }
        let key = match arg_bytes(&args[0]) {
            Some(k) => k,
            None => return Ok(RespValue::Error("ERR invalid key".to_string())),
        };
        let mut store = self.store.sorted_sets.write().await;
        match store.get_mut(&key) {
            Some(zset) => {
                let mut removed = 0i64;
                for arg in args.iter().skip(1) {
                    let member = match arg_bytes(arg) {
                        Some(m) => m,
                        None => continue,
                    };
                    if zset.remove(&member) {
                        removed += 1;
                    }
                }
                if zset.is_empty() {
                    store.remove(&key);
                }
                Ok(RespValue::Integer(removed))
            }
            None => Ok(RespValue::Integer(0)),
        }
    }
}

// --- ZSCORE ---

#[derive(Clone)]
pub struct ZScoreCommand {
    store: DataStore,
}

impl ZScoreCommand {
    pub fn new(store: DataStore) -> Self {
        ZScoreCommand { store }
    }
}

#[async_trait]
impl CommandHandler for ZScoreCommand {
    async fn execute(&self, args: Vec<RespValue>) -> Result<RespValue> {
        if args.len() != 2 {
            return Ok(RespValue::Error(
                "ERR wrong number of arguments for 'zscore' command".to_string(),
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
        let store = self.store.sorted_sets.read().await;
        match store.get(&key).and_then(|z| z.score(&member)) {
            Some(s) => Ok(bulk(format_score(s).into_bytes())),
            None => Ok(RespValue::BulkString(None)),
        }
    }
}

// --- ZCARD ---

#[derive(Clone)]
pub struct ZCardCommand {
    store: DataStore,
}

impl ZCardCommand {
    pub fn new(store: DataStore) -> Self {
        ZCardCommand { store }
    }
}

#[async_trait]
impl CommandHandler for ZCardCommand {
    async fn execute(&self, args: Vec<RespValue>) -> Result<RespValue> {
        if args.len() != 1 {
            return Ok(RespValue::Error(
                "ERR wrong number of arguments for 'zcard' command".to_string(),
            ));
        }
        let key = match arg_bytes(&args[0]) {
            Some(k) => k,
            None => return Ok(RespValue::Error("ERR invalid key".to_string())),
        };
        let store = self.store.sorted_sets.read().await;
        match store.get(&key) {
            Some(z) => Ok(RespValue::Integer(z.len() as i64)),
            None => Ok(RespValue::Integer(0)),
        }
    }
}

// --- ZCOUNT ---

#[derive(Clone)]
pub struct ZCountCommand {
    store: DataStore,
}

impl ZCountCommand {
    pub fn new(store: DataStore) -> Self {
        ZCountCommand { store }
    }
}

#[derive(Clone, Copy, Debug)]
struct ScoreBound {
    value: f64,
    exclusive: bool,
}

impl ScoreBound {
    fn inclusive(value: f64) -> Self {
        ScoreBound {
            value,
            exclusive: false,
        }
    }
}

fn parse_score_bound(s: &[u8]) -> Option<ScoreBound> {
    match s.strip_prefix(b"(") {
        Some(rest) => parse_f64(rest).map(|value| ScoreBound {
            value,
            exclusive: true,
        }),
        None => parse_f64(s).map(ScoreBound::inclusive),
    }
}

fn score_bound_arg(val: &RespValue) -> std::result::Result<ScoreBound, RespValue> {
    arg_bytes(val)
        .as_deref()
        .and_then(parse_score_bound)
        .ok_or_else(|| RespValue::Error("ERR min or max is not a float".to_string()))
}

#[async_trait]
impl CommandHandler for ZCountCommand {
    async fn execute(&self, args: Vec<RespValue>) -> Result<RespValue> {
        if args.len() != 3 {
            return Ok(RespValue::Error(
                "ERR wrong number of arguments for 'zcount' command".to_string(),
            ));
        }
        let key = match arg_bytes(&args[0]) {
            Some(k) => k,
            None => return Ok(RespValue::Error("ERR invalid key".to_string())),
        };
        let min = match score_bound_arg(&args[1]) {
            Ok(v) => v,
            Err(e) => return Ok(e),
        };
        let max = match score_bound_arg(&args[2]) {
            Ok(v) => v,
            Err(e) => return Ok(e),
        };
        let store = self.store.sorted_sets.read().await;
        match store.get(&key) {
            Some(z) => Ok(RespValue::Integer(z.bounded(min, max).count() as i64)),
            None => Ok(RespValue::Integer(0)),
        }
    }
}

// --- ZRANGE ---

#[derive(Clone)]
pub struct ZRangeCommand {
    store: DataStore,
}

impl ZRangeCommand {
    pub fn new(store: DataStore) -> Self {
        ZRangeCommand { store }
    }
}

#[async_trait]
impl CommandHandler for ZRangeCommand {
    async fn execute(&self, args: Vec<RespValue>) -> Result<RespValue> {
        if args.len() < 3 {
            return Ok(RespValue::Error(
                "ERR wrong number of arguments for 'zrange' command".to_string(),
            ));
        }
        let key = match arg_bytes(&args[0]) {
            Some(k) => k,
            None => return Ok(RespValue::Error("ERR invalid key".to_string())),
        };
        let start_arg = match arg_bytes(&args[1]) {
            Some(s) => s,
            None => return Ok(RespValue::Error("ERR invalid start".to_string())),
        };
        let stop_arg = match arg_bytes(&args[2]) {
            Some(s) => s,
            None => return Ok(RespValue::Error("ERR invalid stop".to_string())),
        };

        let mut withscores = false;
        let mut rev = false;
        let mut byscore = false;
        let mut limit: Option<(i64, i64)> = None;

        let mut i = 3;
        while i < args.len() {
            let flag = match arg_str(&args[i]) {
                Some(f) => f.to_uppercase(),
                None => {
                    i += 1;
                    continue;
                }
            };
            match flag.as_str() {
                "WITHSCORES" => withscores = true,
                "REV" => rev = true,
                "BYSCORE" => byscore = true,
                "LIMIT" if i + 2 < args.len() => {
                    limit = parse_limit_args(&args[i + 1], &args[i + 2]);
                    i += 2;
                }
                _ => {}
            }
            i += 1;
        }

        let store = self.store.sorted_sets.read().await;
        let zset = match store.get(&key) {
            Some(z) => z,
            None => return Ok(RespValue::Array(Some(vec![]))),
        };

        let items = if byscore {
            // With REV the range is given as max then min
            let (min_arg, max_arg) = if rev {
                (&stop_arg, &start_arg)
            } else {
                (&start_arg, &stop_arg)
            };
            let min =
                parse_score_bound(min_arg).unwrap_or(ScoreBound::inclusive(f64::NEG_INFINITY));
            let max = parse_score_bound(max_arg).unwrap_or(ScoreBound::inclusive(f64::INFINITY));
            let mut result = zset.range_by_bounds(min, max);
            if rev {
                result.reverse();
            }
            apply_limit(result, limit)
        } else {
            let start = parse_i64(&start_arg).unwrap_or(0);
            let stop = parse_i64(&stop_arg).unwrap_or(-1);
            if rev {
                zset.rev_range_by_index(start, stop)
            } else {
                zset.range_by_index(start, stop)
            }
        };

        Ok(pairs_to_resp(&items, withscores))
    }
}

// --- ZREVRANGE ---

#[derive(Clone)]
pub struct ZRevRangeCommand {
    store: DataStore,
}

impl ZRevRangeCommand {
    pub fn new(store: DataStore) -> Self {
        ZRevRangeCommand { store }
    }
}

#[async_trait]
impl CommandHandler for ZRevRangeCommand {
    async fn execute(&self, args: Vec<RespValue>) -> Result<RespValue> {
        if args.len() < 3 {
            return Ok(RespValue::Error(
                "ERR wrong number of arguments for 'zrevrange' command".to_string(),
            ));
        }
        let key = match arg_bytes(&args[0]) {
            Some(k) => k,
            None => return Ok(RespValue::Error("ERR invalid key".to_string())),
        };
        let start = match arg_bytes(&args[1]).as_deref().and_then(parse_i64) {
            Some(v) => v,
            None => return Ok(RespValue::Error("ERR value is not an integer".to_string())),
        };
        let stop = match arg_bytes(&args[2]).as_deref().and_then(parse_i64) {
            Some(v) => v,
            None => return Ok(RespValue::Error("ERR value is not an integer".to_string())),
        };
        let withscores = args.len() > 3
            && arg_str(&args[3])
                .map(|s| s.to_uppercase() == "WITHSCORES")
                .unwrap_or(false);

        let store = self.store.sorted_sets.read().await;
        match store.get(&key) {
            Some(zset) => Ok(pairs_to_resp(
                &zset.rev_range_by_index(start, stop),
                withscores,
            )),
            None => Ok(RespValue::Array(Some(vec![]))),
        }
    }
}

/// Parses `[WITHSCORES] [LIMIT offset count]` options starting at `args[3]`.
fn parse_score_range_options(args: &[RespValue]) -> (bool, Option<(i64, i64)>) {
    let mut withscores = false;
    let mut limit = None;
    let mut i = 3;
    while i < args.len() {
        let flag = match arg_str(&args[i]) {
            Some(f) => f.to_uppercase(),
            None => {
                i += 1;
                continue;
            }
        };
        match flag.as_str() {
            "WITHSCORES" => withscores = true,
            "LIMIT" if i + 2 < args.len() => {
                limit = parse_limit_args(&args[i + 1], &args[i + 2]);
                i += 2;
            }
            _ => {}
        }
        i += 1;
    }
    (withscores, limit)
}

// --- ZRANGEBYSCORE ---

#[derive(Clone)]
pub struct ZRangeByScoreCommand {
    store: DataStore,
}

impl ZRangeByScoreCommand {
    pub fn new(store: DataStore) -> Self {
        ZRangeByScoreCommand { store }
    }
}

#[async_trait]
impl CommandHandler for ZRangeByScoreCommand {
    async fn execute(&self, args: Vec<RespValue>) -> Result<RespValue> {
        if args.len() < 3 {
            return Ok(RespValue::Error(
                "ERR wrong number of arguments for 'zrangebyscore' command".to_string(),
            ));
        }
        let key = match arg_bytes(&args[0]) {
            Some(k) => k,
            None => return Ok(RespValue::Error("ERR invalid key".to_string())),
        };
        let min = match score_bound_arg(&args[1]) {
            Ok(v) => v,
            Err(e) => return Ok(e),
        };
        let max = match score_bound_arg(&args[2]) {
            Ok(v) => v,
            Err(e) => return Ok(e),
        };
        let (withscores, limit) = parse_score_range_options(&args);

        let store = self.store.sorted_sets.read().await;
        match store.get(&key) {
            Some(zset) => {
                let items = apply_limit(zset.range_by_bounds(min, max), limit);
                Ok(pairs_to_resp(&items, withscores))
            }
            None => Ok(RespValue::Array(Some(vec![]))),
        }
    }
}

// --- ZREVRANGEBYSCORE ---

#[derive(Clone)]
pub struct ZRevRangeByScoreCommand {
    store: DataStore,
}

impl ZRevRangeByScoreCommand {
    pub fn new(store: DataStore) -> Self {
        ZRevRangeByScoreCommand { store }
    }
}

#[async_trait]
impl CommandHandler for ZRevRangeByScoreCommand {
    async fn execute(&self, args: Vec<RespValue>) -> Result<RespValue> {
        if args.len() < 3 {
            return Ok(RespValue::Error(
                "ERR wrong number of arguments for 'zrevrangebyscore' command".to_string(),
            ));
        }
        let key = match arg_bytes(&args[0]) {
            Some(k) => k,
            None => return Ok(RespValue::Error("ERR invalid key".to_string())),
        };
        // Note: in ZREVRANGEBYSCORE, max comes first, then min
        let max = match score_bound_arg(&args[1]) {
            Ok(v) => v,
            Err(e) => return Ok(e),
        };
        let min = match score_bound_arg(&args[2]) {
            Ok(v) => v,
            Err(e) => return Ok(e),
        };
        let (withscores, limit) = parse_score_range_options(&args);

        let store = self.store.sorted_sets.read().await;
        match store.get(&key) {
            Some(zset) => {
                let mut items = zset.range_by_bounds(min, max);
                items.reverse();
                let items = apply_limit(items, limit);
                Ok(pairs_to_resp(&items, withscores))
            }
            None => Ok(RespValue::Array(Some(vec![]))),
        }
    }
}

// --- ZRANK ---

#[derive(Clone)]
pub struct ZRankCommand {
    store: DataStore,
}

impl ZRankCommand {
    pub fn new(store: DataStore) -> Self {
        ZRankCommand { store }
    }
}

#[async_trait]
impl CommandHandler for ZRankCommand {
    async fn execute(&self, args: Vec<RespValue>) -> Result<RespValue> {
        if args.len() != 2 {
            return Ok(RespValue::Error(
                "ERR wrong number of arguments for 'zrank' command".to_string(),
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
        let store = self.store.sorted_sets.read().await;
        match store.get(&key).and_then(|z| z.rank(&member)) {
            Some(r) => Ok(RespValue::Integer(r as i64)),
            None => Ok(RespValue::BulkString(None)),
        }
    }
}

// --- ZREVRANK ---

#[derive(Clone)]
pub struct ZRevRankCommand {
    store: DataStore,
}

impl ZRevRankCommand {
    pub fn new(store: DataStore) -> Self {
        ZRevRankCommand { store }
    }
}

#[async_trait]
impl CommandHandler for ZRevRankCommand {
    async fn execute(&self, args: Vec<RespValue>) -> Result<RespValue> {
        if args.len() != 2 {
            return Ok(RespValue::Error(
                "ERR wrong number of arguments for 'zrevrank' command".to_string(),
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
        let store = self.store.sorted_sets.read().await;
        match store.get(&key).and_then(|z| z.rev_rank(&member)) {
            Some(r) => Ok(RespValue::Integer(r as i64)),
            None => Ok(RespValue::BulkString(None)),
        }
    }
}

// --- ZINCRBY ---

#[derive(Clone)]
pub struct ZIncrByCommand {
    store: DataStore,
}

impl ZIncrByCommand {
    pub fn new(store: DataStore) -> Self {
        ZIncrByCommand { store }
    }
}

#[async_trait]
impl CommandHandler for ZIncrByCommand {
    async fn execute(&self, args: Vec<RespValue>) -> Result<RespValue> {
        if args.len() != 3 {
            return Ok(RespValue::Error(
                "ERR wrong number of arguments for 'zincrby' command".to_string(),
            ));
        }
        let key = match arg_bytes(&args[0]) {
            Some(k) => k,
            None => return Ok(RespValue::Error("ERR invalid key".to_string())),
        };
        let increment = match arg_bytes(&args[1]).as_deref().and_then(parse_f64) {
            Some(v) => v,
            None => {
                return Ok(RespValue::Error(
                    "ERR value is not a valid float".to_string(),
                ))
            }
        };
        let member = match arg_bytes(&args[2]) {
            Some(m) => m,
            None => return Ok(RespValue::Error("ERR invalid member".to_string())),
        };
        let mut store = self.store.sorted_sets.write().await;
        let old_score = store
            .get(&key)
            .and_then(|z| z.score(&member))
            .unwrap_or(0.0);
        let new_score = old_score + increment;
        if new_score.is_nan() {
            return Ok(RespValue::Error(
                "ERR resulting score is not a number (NaN)".to_string(),
            ));
        }
        store.entry(key).or_default().insert(member, new_score);
        Ok(bulk(format_score(new_score).into_bytes()))
    }
}

fn popped_to_resp(popped: Vec<(Vec<u8>, f64)>) -> RespValue {
    let mut result = Vec::with_capacity(popped.len() * 2);
    for (member, score) in popped {
        result.push(bulk(member));
        result.push(bulk(format_score(score).into_bytes()));
    }
    RespValue::Array(Some(result))
}

// --- ZPOPMIN ---

#[derive(Clone)]
pub struct ZPopMinCommand {
    store: DataStore,
}

impl ZPopMinCommand {
    pub fn new(store: DataStore) -> Self {
        ZPopMinCommand { store }
    }
}

#[async_trait]
impl CommandHandler for ZPopMinCommand {
    async fn execute(&self, args: Vec<RespValue>) -> Result<RespValue> {
        if args.is_empty() {
            return Ok(RespValue::Error(
                "ERR wrong number of arguments for 'zpopmin' command".to_string(),
            ));
        }
        let key = match arg_bytes(&args[0]) {
            Some(k) => k,
            None => return Ok(RespValue::Error("ERR invalid key".to_string())),
        };
        let count = if args.len() > 1 {
            match parse_positive_count(&args[1]) {
                Ok(n) => n,
                Err(e) => return Ok(e),
            }
        } else {
            1
        };
        let mut store = self.store.sorted_sets.write().await;
        match store.get_mut(&key) {
            Some(zset) => {
                let popped = zset.pop_min(count);
                if zset.is_empty() {
                    store.remove(&key);
                }
                Ok(popped_to_resp(popped))
            }
            None => Ok(RespValue::Array(Some(vec![]))),
        }
    }
}

// --- ZPOPMAX ---

#[derive(Clone)]
pub struct ZPopMaxCommand {
    store: DataStore,
}

impl ZPopMaxCommand {
    pub fn new(store: DataStore) -> Self {
        ZPopMaxCommand { store }
    }
}

#[async_trait]
impl CommandHandler for ZPopMaxCommand {
    async fn execute(&self, args: Vec<RespValue>) -> Result<RespValue> {
        if args.is_empty() {
            return Ok(RespValue::Error(
                "ERR wrong number of arguments for 'zpopmax' command".to_string(),
            ));
        }
        let key = match arg_bytes(&args[0]) {
            Some(k) => k,
            None => return Ok(RespValue::Error("ERR invalid key".to_string())),
        };
        let count = if args.len() > 1 {
            match parse_positive_count(&args[1]) {
                Ok(n) => n,
                Err(e) => return Ok(e),
            }
        } else {
            1
        };
        let mut store = self.store.sorted_sets.write().await;
        match store.get_mut(&key) {
            Some(zset) => {
                let popped = zset.pop_max(count);
                if zset.is_empty() {
                    store.remove(&key);
                }
                Ok(popped_to_resp(popped))
            }
            None => Ok(RespValue::Array(Some(vec![]))),
        }
    }
}

// --- ZRANDMEMBER ---

#[derive(Clone)]
pub struct ZRandMemberCommand {
    store: DataStore,
}

impl ZRandMemberCommand {
    pub fn new(store: DataStore) -> Self {
        ZRandMemberCommand { store }
    }
}

#[async_trait]
impl CommandHandler for ZRandMemberCommand {
    async fn execute(&self, args: Vec<RespValue>) -> Result<RespValue> {
        if args.is_empty() {
            return Ok(RespValue::Error(
                "ERR wrong number of arguments for 'zrandmember' command".to_string(),
            ));
        }
        let key = match arg_bytes(&args[0]) {
            Some(k) => k,
            None => return Ok(RespValue::Error("ERR invalid key".to_string())),
        };
        let count: Option<i64> = if args.len() >= 2 {
            match arg_bytes(&args[1]).as_deref().and_then(parse_i64) {
                Some(n) if n < -(i64::MAX / 2) => {
                    return Ok(RespValue::Error("ERR value is out of range".to_string()))
                }
                Some(n) => Some(n),
                None => {
                    return Ok(RespValue::Error(
                        "ERR value is not an integer or out of range".to_string(),
                    ))
                }
            }
        } else {
            None
        };
        let withscores = args.len() >= 3
            && arg_str(&args[2])
                .map(|s| s.to_uppercase() == "WITHSCORES")
                .unwrap_or(false);

        let store = self.store.sorted_sets.read().await;
        match store.get(&key) {
            Some(zset) if !zset.is_empty() => {
                use rand::seq::SliceRandom;
                use rand::Rng;
                let members: Vec<(&Vec<u8>, &f64)> = zset.scores.iter().collect();
                let mut rng = rand::thread_rng();

                let push = |result: &mut Vec<RespValue>, (m, s): (&Vec<u8>, &f64)| {
                    result.push(bulk(m.clone()));
                    if withscores {
                        result.push(bulk(format_score(*s).into_bytes()));
                    }
                };

                match count {
                    None => {
                        let idx = rng.gen_range(0..members.len());
                        Ok(bulk(members[idx].0.clone()))
                    }
                    Some(n) if n >= 0 => {
                        let n = usize::try_from(n).unwrap_or(usize::MAX).min(members.len());
                        let mut result = Vec::new();
                        for &pair in members.choose_multiple(&mut rng, n) {
                            push(&mut result, pair);
                        }
                        Ok(RespValue::Array(Some(result)))
                    }
                    Some(n) => {
                        let abs_n = usize::try_from(n.unsigned_abs()).unwrap_or(usize::MAX);
                        let mut result = Vec::new();
                        for _ in 0..abs_n {
                            let idx = rng.gen_range(0..members.len());
                            push(&mut result, members[idx]);
                        }
                        Ok(RespValue::Array(Some(result)))
                    }
                }
            }
            _ => {
                if count.is_some() {
                    Ok(RespValue::Array(Some(vec![])))
                } else {
                    Ok(RespValue::BulkString(None))
                }
            }
        }
    }
}

// --- ZMSCORE ---

#[derive(Clone)]
pub struct ZMScoreCommand {
    store: DataStore,
}

impl ZMScoreCommand {
    pub fn new(store: DataStore) -> Self {
        ZMScoreCommand { store }
    }
}

#[async_trait]
impl CommandHandler for ZMScoreCommand {
    async fn execute(&self, args: Vec<RespValue>) -> Result<RespValue> {
        if args.len() < 2 {
            return Ok(RespValue::Error(
                "ERR wrong number of arguments for 'zmscore' command".to_string(),
            ));
        }
        let key = match arg_bytes(&args[0]) {
            Some(k) => k,
            None => return Ok(RespValue::Error("ERR invalid key".to_string())),
        };
        let store = self.store.sorted_sets.read().await;
        let zset = store.get(&key);
        let results: Vec<RespValue> = args[1..]
            .iter()
            .map(|arg| {
                let member = match arg_bytes(arg) {
                    Some(m) => m,
                    None => return RespValue::BulkString(None),
                };
                match zset.and_then(|z| z.score(&member)) {
                    Some(s) => bulk(format_score(s).into_bytes()),
                    None => RespValue::BulkString(None),
                }
            })
            .collect();
        Ok(RespValue::Array(Some(results)))
    }
}

/// Sum used when combining scores; `+inf + -inf` is taken as 0 like Redis does.
fn add_scores(a: f64, b: f64) -> f64 {
    let sum = a + b;
    if sum.is_nan() {
        0.0
    } else {
        sum
    }
}

fn parse_numkeys(args: &[RespValue]) -> std::result::Result<usize, RespValue> {
    let numkeys = arg_bytes(&args[1])
        .as_deref()
        .and_then(parse_i64)
        .and_then(|n| usize::try_from(n).ok())
        .ok_or_else(|| {
            RespValue::Error("ERR value is not an integer or out of range".to_string())
        })?;
    if numkeys > args.len() - 2 {
        return Err(RespValue::Error("ERR syntax error".to_string()));
    }
    Ok(numkeys)
}

// --- ZUNIONSTORE ---

#[derive(Clone)]
pub struct ZUnionStoreCommand {
    store: DataStore,
}

impl ZUnionStoreCommand {
    pub fn new(store: DataStore) -> Self {
        ZUnionStoreCommand { store }
    }
}

#[async_trait]
impl CommandHandler for ZUnionStoreCommand {
    async fn execute(&self, args: Vec<RespValue>) -> Result<RespValue> {
        if args.len() < 3 {
            return Ok(RespValue::Error(
                "ERR wrong number of arguments for 'zunionstore' command".to_string(),
            ));
        }
        let dest = match arg_bytes(&args[0]) {
            Some(k) => k,
            None => return Ok(RespValue::Error("ERR invalid key".to_string())),
        };
        let numkeys = match parse_numkeys(&args) {
            Ok(n) => n,
            Err(e) => return Ok(e),
        };

        let mut store = self.store.sorted_sets.write().await;
        let mut result_scores: HashMap<Vec<u8>, f64> = HashMap::new();

        for arg in &args[2..2 + numkeys] {
            let key = match arg_bytes(arg) {
                Some(k) => k,
                None => continue,
            };
            if let Some(zset) = store.get(&key) {
                for (member, &score) in &zset.scores {
                    result_scores
                        .entry(member.clone())
                        .and_modify(|s| *s = add_scores(*s, score))
                        .or_insert(score);
                }
            }
        }

        let mut result = SortedSet::new();
        for (member, score) in result_scores {
            result.insert(member, score);
        }
        let len = result.len() as i64;
        if result.is_empty() {
            store.remove(&dest);
        } else {
            store.insert(dest, result);
        }
        Ok(RespValue::Integer(len))
    }
}

// --- ZINTERSTORE ---

#[derive(Clone)]
pub struct ZInterStoreCommand {
    store: DataStore,
}

impl ZInterStoreCommand {
    pub fn new(store: DataStore) -> Self {
        ZInterStoreCommand { store }
    }
}

#[async_trait]
impl CommandHandler for ZInterStoreCommand {
    async fn execute(&self, args: Vec<RespValue>) -> Result<RespValue> {
        if args.len() < 3 {
            return Ok(RespValue::Error(
                "ERR wrong number of arguments for 'zinterstore' command".to_string(),
            ));
        }
        let dest = match arg_bytes(&args[0]) {
            Some(k) => k,
            None => return Ok(RespValue::Error("ERR invalid key".to_string())),
        };
        let numkeys = match parse_numkeys(&args) {
            Ok(n) => n,
            Err(e) => return Ok(e),
        };
        if numkeys == 0 {
            return Ok(RespValue::Error("ERR syntax error".to_string()));
        }

        let mut store = self.store.sorted_sets.write().await;

        // Start with the first set's members
        let first_key = match arg_bytes(&args[2]) {
            Some(k) => k,
            None => return Ok(RespValue::Error("ERR invalid key".to_string())),
        };
        let mut result_scores: HashMap<Vec<u8>, f64> = store
            .get(&first_key)
            .map(|z| z.scores.clone())
            .unwrap_or_default();

        for arg in &args[3..2 + numkeys] {
            if result_scores.is_empty() {
                break;
            }
            let key = match arg_bytes(arg) {
                Some(k) => k,
                None => continue,
            };
            match store.get(&key) {
                Some(zset) => {
                    result_scores.retain(|member, score| {
                        if let Some(&other_score) = zset.scores.get(member) {
                            *score = add_scores(*score, other_score);
                            true
                        } else {
                            false
                        }
                    });
                }
                None => result_scores.clear(),
            }
        }

        let mut result = SortedSet::new();
        for (member, score) in result_scores {
            result.insert(member, score);
        }
        let len = result.len() as i64;
        if result.is_empty() {
            store.remove(&dest);
        } else {
            store.insert(dest, result);
        }
        Ok(RespValue::Integer(len))
    }
}

// --- ZSCAN ---

#[derive(Clone)]
pub struct ZScanCommand {
    store: DataStore,
}

impl ZScanCommand {
    pub fn new(store: DataStore) -> Self {
        ZScanCommand { store }
    }
}

#[async_trait]
impl CommandHandler for ZScanCommand {
    async fn execute(&self, args: Vec<RespValue>) -> Result<RespValue> {
        if args.len() < 2 {
            return Ok(RespValue::Error(
                "ERR wrong number of arguments for 'zscan' command".to_string(),
            ));
        }
        let key = match arg_bytes(&args[0]) {
            Some(k) => k,
            None => return Ok(RespValue::Error("ERR invalid key".to_string())),
        };
        let cursor: usize = match arg_str(&args[1]).and_then(|s| s.parse().ok()) {
            Some(v) => v,
            None => return Ok(RespValue::Error("ERR invalid cursor".to_string())),
        };
        let mut count: usize = 10;
        let mut pattern: Option<Vec<u8>> = None;
        let mut i = 2;
        while i < args.len() {
            let flag = match arg_str(&args[i]) {
                Some(f) => f.to_uppercase(),
                None => {
                    i += 1;
                    continue;
                }
            };
            match flag.as_str() {
                "COUNT" | "MATCH" if i + 1 >= args.len() => {
                    return Ok(RespValue::Error("ERR syntax error".to_string()));
                }
                "COUNT" => {
                    i += 1;
                    count = match arg_bytes(&args[i]).as_deref().and_then(parse_i64) {
                        Some(n) if n >= 1 => usize::try_from(n).unwrap_or(usize::MAX),
                        Some(_) => return Ok(RespValue::Error("ERR syntax error".to_string())),
                        None => {
                            return Ok(RespValue::Error(
                                "ERR value is not an integer or out of range".to_string(),
                            ))
                        }
                    };
                }
                "MATCH" => {
                    i += 1;
                    pattern = arg_bytes(&args[i]);
                }
                _ => {}
            }
            i += 1;
        }

        let store = self.store.sorted_sets.read().await;
        match store.get(&key) {
            Some(zset) => {
                let mut members: Vec<(&Vec<u8>, &f64)> = zset.scores.iter().collect();
                members.sort_unstable_by_key(|(k, _)| *k);
                let start = cursor.min(members.len());
                let end = start.saturating_add(count).min(members.len());
                let next_cursor = if end >= members.len() { 0 } else { end };

                let mut items = Vec::new();
                for (member, score) in &members[start..end] {
                    if let Some(p) = &pattern {
                        if !glob_match(p, member) {
                            continue;
                        }
                    }
                    items.push(bulk((*member).clone()));
                    items.push(bulk(format_score(**score).into_bytes()));
                }

                Ok(RespValue::Array(Some(vec![
                    bulk(next_cursor.to_string().into_bytes()),
                    RespValue::Array(Some(items)),
                ])))
            }
            None => Ok(RespValue::Array(Some(vec![
                bulk(b"0".to_vec()),
                RespValue::Array(Some(vec![])),
            ]))),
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

    fn bulk_bytes(s: &str) -> RespValue {
        RespValue::BulkString(Some(s.as_bytes().to_vec()))
    }

    // Helper to seed a sorted set with ZADD command
    async fn seed_zset(store: &DataStore, key: &str, pairs: &[(&str, &str)]) {
        let cmd = ZAddCommand::new(store.clone());
        let mut args = vec![bulk(key)];
        for (score, member) in pairs {
            args.push(bulk(score));
            args.push(bulk(member));
        }
        cmd.execute(args).await.unwrap();
    }

    // ---------------------------------------------------------------
    // 1. SortedSet struct: insert and score
    // ---------------------------------------------------------------
    #[test]
    fn test_sorted_set_insert_and_score() {
        let mut zs = SortedSet::new();
        assert!(zs.is_empty());
        assert_eq!(zs.len(), 0);

        // Insert returns true for new member
        assert!(zs.insert("a".into(), 1.0));
        assert!(zs.insert("b".into(), 2.0));
        assert_eq!(zs.len(), 2);

        // Score retrieval
        assert_eq!(zs.score(b"a"), Some(1.0));
        assert_eq!(zs.score(b"b"), Some(2.0));
        assert_eq!(zs.score(b"nonexistent"), None);

        // Update existing member returns false
        assert!(!zs.insert("a".into(), 5.0));
        assert_eq!(zs.score(b"a"), Some(5.0));
        assert_eq!(zs.len(), 2);
    }

    // ---------------------------------------------------------------
    // 2. SortedSet struct: remove
    // ---------------------------------------------------------------
    #[test]
    fn test_sorted_set_remove() {
        let mut zs = SortedSet::new();
        zs.insert("a".into(), 1.0);
        zs.insert("b".into(), 2.0);

        assert!(zs.remove(b"a"));
        assert!(!zs.remove(b"a")); // already removed
        assert_eq!(zs.len(), 1);
        assert_eq!(zs.score(b"a"), None);
        assert_eq!(zs.score(b"b"), Some(2.0));
    }

    // ---------------------------------------------------------------
    // 3. SortedSet struct: rank / rev_rank
    // ---------------------------------------------------------------
    #[test]
    fn test_sorted_set_rank() {
        let mut zs = SortedSet::new();
        zs.insert("a".into(), 1.0);
        zs.insert("b".into(), 2.0);
        zs.insert("c".into(), 3.0);

        assert_eq!(zs.rank(b"a"), Some(0));
        assert_eq!(zs.rank(b"b"), Some(1));
        assert_eq!(zs.rank(b"c"), Some(2));
        assert_eq!(zs.rank(b"missing"), None);

        assert_eq!(zs.rev_rank(b"a"), Some(2));
        assert_eq!(zs.rev_rank(b"b"), Some(1));
        assert_eq!(zs.rev_rank(b"c"), Some(0));
    }

    // ---------------------------------------------------------------
    // 4. SortedSet struct: range_by_index
    // ---------------------------------------------------------------
    #[test]
    fn test_sorted_set_range_by_index() {
        let mut zs = SortedSet::new();
        zs.insert("a".into(), 1.0);
        zs.insert("b".into(), 2.0);
        zs.insert("c".into(), 3.0);

        // Full range
        let all = zs.range_by_index(0, -1);
        assert_eq!(all.len(), 3);
        assert_eq!(all[0].0, b"a");
        assert_eq!(all[2].0, b"c");

        // Partial range
        let partial = zs.range_by_index(1, 2);
        assert_eq!(partial.len(), 2);
        assert_eq!(partial[0].0, b"b");
        assert_eq!(partial[1].0, b"c");

        // Negative indices
        let last_two = zs.range_by_index(-2, -1);
        assert_eq!(last_two.len(), 2);
        assert_eq!(last_two[0].0, b"b");

        // Out of bounds returns empty
        let empty = zs.range_by_index(5, 10);
        assert!(empty.is_empty());

        // Reversed range (rev_range_by_index)
        let rev = zs.rev_range_by_index(0, -1);
        assert_eq!(rev.len(), 3);
        assert_eq!(rev[0].0, b"c");
        assert_eq!(rev[2].0, b"a");
    }

    // ---------------------------------------------------------------
    // 5. SortedSet struct: range_by_score
    // ---------------------------------------------------------------
    #[test]
    fn test_sorted_set_range_by_score() {
        let mut zs = SortedSet::new();
        zs.insert("a".into(), 1.0);
        zs.insert("b".into(), 2.0);
        zs.insert("c".into(), 3.0);
        zs.insert("d".into(), 4.0);

        let result = zs.range_by_score(2.0, 3.0);
        assert_eq!(result.len(), 2);
        assert_eq!(result[0].0, b"b");
        assert_eq!(result[1].0, b"c");

        let count = zs.count_in_score_range(1.0, 4.0);
        assert_eq!(count, 4);

        let count = zs.count_in_score_range(2.5, 3.5);
        assert_eq!(count, 1);
    }

    // ---------------------------------------------------------------
    // 6. SortedSet struct: pop_min / pop_max
    // ---------------------------------------------------------------
    #[test]
    fn test_sorted_set_pop_min_max() {
        let mut zs = SortedSet::new();
        zs.insert("a".into(), 1.0);
        zs.insert("b".into(), 2.0);
        zs.insert("c".into(), 3.0);

        let mins = zs.pop_min(2);
        assert_eq!(mins.len(), 2);
        assert_eq!(mins[0].0, b"a");
        assert_eq!(mins[0].1, 1.0);
        assert_eq!(mins[1].0, b"b");
        assert_eq!(zs.len(), 1);

        // Rebuild for pop_max test
        zs.insert("a".into(), 1.0);
        zs.insert("b".into(), 2.0);
        let maxes = zs.pop_max(2);
        assert_eq!(maxes.len(), 2);
        assert_eq!(maxes[0].0, b"c");
        assert_eq!(maxes[0].1, 3.0);
        assert_eq!(maxes[1].0, b"b");
        assert_eq!(maxes[1].1, 2.0);
    }

    // ---------------------------------------------------------------
    // 7. ZADD + ZSCORE commands
    // ---------------------------------------------------------------
    #[tokio::test]
    async fn test_zadd_zscore() {
        let store = DataStore::new();

        // ZADD zkey 1 a 2 b 3 c
        let zadd = ZAddCommand::new(store.clone());
        let result = zadd
            .execute(vec![
                bulk("zkey"),
                bulk("1"),
                bulk("a"),
                bulk("2"),
                bulk("b"),
                bulk("3"),
                bulk("c"),
            ])
            .await
            .unwrap();
        assert_eq!(result, RespValue::Integer(3));

        // ZSCORE zkey b
        let zscore = ZScoreCommand::new(store.clone());
        let result = zscore.execute(vec![bulk("zkey"), bulk("b")]).await.unwrap();
        assert_eq!(result, bulk_bytes("2"));

        // ZSCORE for non-existent member
        let result = zscore
            .execute(vec![bulk("zkey"), bulk("missing")])
            .await
            .unwrap();
        assert_eq!(result, RespValue::BulkString(None));
    }

    // ---------------------------------------------------------------
    // 8. ZADD with NX / XX flags
    // ---------------------------------------------------------------
    #[tokio::test]
    async fn test_zadd_nx_xx() {
        let store = DataStore::new();
        seed_zset(&store, "zk", &[("1", "a"), ("2", "b")]).await;

        let zadd = ZAddCommand::new(store.clone());

        // NX: only add new members, skip existing
        let result = zadd
            .execute(vec![
                bulk("zk"),
                bulk("NX"),
                bulk("5"),
                bulk("a"),
                bulk("10"),
                bulk("c"),
            ])
            .await
            .unwrap();
        assert_eq!(result, RespValue::Integer(1)); // only c added

        let zscore = ZScoreCommand::new(store.clone());
        // "a" should still be 1 (not updated to 5)
        let result = zscore.execute(vec![bulk("zk"), bulk("a")]).await.unwrap();
        assert_eq!(result, bulk_bytes("1"));

        // XX: only update existing members, don't add new
        let result = zadd
            .execute(vec![
                bulk("zk"),
                bulk("XX"),
                bulk("99"),
                bulk("a"),
                bulk("100"),
                bulk("newmember"),
            ])
            .await
            .unwrap();
        // XX does not count updates as added (CH not set), so returns 0
        assert_eq!(result, RespValue::Integer(0));

        // But "a" was updated
        let result = zscore.execute(vec![bulk("zk"), bulk("a")]).await.unwrap();
        assert_eq!(result, bulk_bytes("99"));

        // "newmember" was NOT added
        let result = zscore
            .execute(vec![bulk("zk"), bulk("newmember")])
            .await
            .unwrap();
        assert_eq!(result, RespValue::BulkString(None));
    }

    // ---------------------------------------------------------------
    // 9. ZADD with GT / LT flags
    // ---------------------------------------------------------------
    #[tokio::test]
    async fn test_zadd_gt_lt() {
        let store = DataStore::new();
        seed_zset(&store, "zk", &[("5", "a")]).await;

        let zadd = ZAddCommand::new(store.clone());
        let zscore = ZScoreCommand::new(store.clone());

        // GT: only update if new score > existing
        let result = zadd
            .execute(vec![bulk("zk"), bulk("GT"), bulk("3"), bulk("a")])
            .await
            .unwrap();
        assert_eq!(result, RespValue::Integer(0));
        let score = zscore.execute(vec![bulk("zk"), bulk("a")]).await.unwrap();
        assert_eq!(score, bulk_bytes("5")); // unchanged, 3 < 5

        let result = zadd
            .execute(vec![bulk("zk"), bulk("GT"), bulk("10"), bulk("a")])
            .await
            .unwrap();
        assert_eq!(result, RespValue::Integer(0)); // not "added" (existing member)
        let score = zscore.execute(vec![bulk("zk"), bulk("a")]).await.unwrap();
        assert_eq!(score, bulk_bytes("10")); // updated, 10 > 5

        // LT: only update if new score < existing
        let _result = zadd
            .execute(vec![bulk("zk"), bulk("LT"), bulk("100"), bulk("a")])
            .await
            .unwrap();
        let score = zscore.execute(vec![bulk("zk"), bulk("a")]).await.unwrap();
        assert_eq!(score, bulk_bytes("10")); // unchanged, 100 > 10

        let _result = zadd
            .execute(vec![bulk("zk"), bulk("LT"), bulk("1"), bulk("a")])
            .await
            .unwrap();
        let score = zscore.execute(vec![bulk("zk"), bulk("a")]).await.unwrap();
        assert_eq!(score, bulk_bytes("1")); // updated, 1 < 10
    }

    // ---------------------------------------------------------------
    // 10. ZADD with CH flag
    // ---------------------------------------------------------------
    #[tokio::test]
    async fn test_zadd_ch() {
        let store = DataStore::new();
        seed_zset(&store, "zk", &[("1", "a"), ("2", "b")]).await;

        let zadd = ZAddCommand::new(store.clone());

        // CH: return count of changed (added + updated)
        let result = zadd
            .execute(vec![
                bulk("zk"),
                bulk("CH"),
                bulk("10"),
                bulk("a"),
                bulk("20"),
                bulk("c"),
            ])
            .await
            .unwrap();
        // a updated (changed), c added => 2
        assert_eq!(result, RespValue::Integer(2));
    }

    // ---------------------------------------------------------------
    // 11. ZREM
    // ---------------------------------------------------------------
    #[tokio::test]
    async fn test_zrem() {
        let store = DataStore::new();
        seed_zset(&store, "zk", &[("1", "a"), ("2", "b"), ("3", "c")]).await;

        let zrem = ZRemCommand::new(store.clone());
        let result = zrem
            .execute(vec![bulk("zk"), bulk("a"), bulk("c"), bulk("nonexistent")])
            .await
            .unwrap();
        assert_eq!(result, RespValue::Integer(2));

        // Only "b" should remain
        let zcard = ZCardCommand::new(store.clone());
        let result = zcard.execute(vec![bulk("zk")]).await.unwrap();
        assert_eq!(result, RespValue::Integer(1));

        // ZREM on non-existent key
        let result = zrem.execute(vec![bulk("nokey"), bulk("x")]).await.unwrap();
        assert_eq!(result, RespValue::Integer(0));
    }

    // ---------------------------------------------------------------
    // 12. ZCARD
    // ---------------------------------------------------------------
    #[tokio::test]
    async fn test_zcard() {
        let store = DataStore::new();

        let zcard = ZCardCommand::new(store.clone());

        // Non-existent key
        let result = zcard.execute(vec![bulk("zk")]).await.unwrap();
        assert_eq!(result, RespValue::Integer(0));

        seed_zset(&store, "zk", &[("1", "a"), ("2", "b")]).await;
        let result = zcard.execute(vec![bulk("zk")]).await.unwrap();
        assert_eq!(result, RespValue::Integer(2));
    }

    // ---------------------------------------------------------------
    // 13. ZCOUNT
    // ---------------------------------------------------------------
    #[tokio::test]
    async fn test_zcount() {
        let store = DataStore::new();
        seed_zset(
            &store,
            "zk",
            &[("1", "a"), ("2", "b"), ("3", "c"), ("4", "d"), ("5", "e")],
        )
        .await;

        let zcount = ZCountCommand::new(store.clone());

        // Full range
        let result = zcount
            .execute(vec![bulk("zk"), bulk("-inf"), bulk("+inf")])
            .await
            .unwrap();
        assert_eq!(result, RespValue::Integer(5));

        // Subset
        let result = zcount
            .execute(vec![bulk("zk"), bulk("2"), bulk("4")])
            .await
            .unwrap();
        assert_eq!(result, RespValue::Integer(3));

        // Non-existent key
        let result = zcount
            .execute(vec![bulk("nokey"), bulk("-inf"), bulk("+inf")])
            .await
            .unwrap();
        assert_eq!(result, RespValue::Integer(0));
    }

    // ---------------------------------------------------------------
    // 14. ZRANGE basic (by index)
    // ---------------------------------------------------------------
    #[tokio::test]
    async fn test_zrange_basic() {
        let store = DataStore::new();
        seed_zset(&store, "zk", &[("1", "a"), ("2", "b"), ("3", "c")]).await;

        let zrange = ZRangeCommand::new(store.clone());

        // ZRANGE zk 0 -1
        let result = zrange
            .execute(vec![bulk("zk"), bulk("0"), bulk("-1")])
            .await
            .unwrap();
        match result {
            RespValue::Array(Some(arr)) => {
                assert_eq!(arr.len(), 3);
                assert_eq!(arr[0], bulk_bytes("a"));
                assert_eq!(arr[1], bulk_bytes("b"));
                assert_eq!(arr[2], bulk_bytes("c"));
            }
            other => panic!("Expected Array, got {:?}", other),
        }

        // ZRANGE zk 1 1 -> just "b"
        let result = zrange
            .execute(vec![bulk("zk"), bulk("1"), bulk("1")])
            .await
            .unwrap();
        match result {
            RespValue::Array(Some(arr)) => {
                assert_eq!(arr.len(), 1);
                assert_eq!(arr[0], bulk_bytes("b"));
            }
            other => panic!("Expected Array, got {:?}", other),
        }

        // Non-existent key
        let result = zrange
            .execute(vec![bulk("nokey"), bulk("0"), bulk("-1")])
            .await
            .unwrap();
        assert_eq!(result, RespValue::Array(Some(vec![])));
    }

    // ---------------------------------------------------------------
    // 15. ZRANGE with WITHSCORES
    // ---------------------------------------------------------------
    #[tokio::test]
    async fn test_zrange_withscores() {
        let store = DataStore::new();
        seed_zset(&store, "zk", &[("1", "a"), ("2", "b")]).await;

        let zrange = ZRangeCommand::new(store.clone());

        let result = zrange
            .execute(vec![bulk("zk"), bulk("0"), bulk("-1"), bulk("WITHSCORES")])
            .await
            .unwrap();
        match result {
            RespValue::Array(Some(arr)) => {
                // a, 1, b, 2
                assert_eq!(arr.len(), 4);
                assert_eq!(arr[0], bulk_bytes("a"));
                assert_eq!(arr[1], bulk_bytes("1"));
                assert_eq!(arr[2], bulk_bytes("b"));
                assert_eq!(arr[3], bulk_bytes("2"));
            }
            other => panic!("Expected Array, got {:?}", other),
        }
    }

    // ---------------------------------------------------------------
    // 16. ZREVRANGE
    // ---------------------------------------------------------------
    #[tokio::test]
    async fn test_zrevrange() {
        let store = DataStore::new();
        seed_zset(&store, "zk", &[("1", "a"), ("2", "b"), ("3", "c")]).await;

        let zrevrange = ZRevRangeCommand::new(store.clone());

        // ZREVRANGE zk 0 -1
        let result = zrevrange
            .execute(vec![bulk("zk"), bulk("0"), bulk("-1")])
            .await
            .unwrap();
        match result {
            RespValue::Array(Some(arr)) => {
                assert_eq!(arr.len(), 3);
                assert_eq!(arr[0], bulk_bytes("c"));
                assert_eq!(arr[1], bulk_bytes("b"));
                assert_eq!(arr[2], bulk_bytes("a"));
            }
            other => panic!("Expected Array, got {:?}", other),
        }

        // ZREVRANGE zk 0 -1 WITHSCORES
        let result = zrevrange
            .execute(vec![bulk("zk"), bulk("0"), bulk("-1"), bulk("WITHSCORES")])
            .await
            .unwrap();
        match result {
            RespValue::Array(Some(arr)) => {
                assert_eq!(arr.len(), 6);
                assert_eq!(arr[0], bulk_bytes("c"));
                assert_eq!(arr[1], bulk_bytes("3"));
                assert_eq!(arr[4], bulk_bytes("a"));
                assert_eq!(arr[5], bulk_bytes("1"));
            }
            other => panic!("Expected Array, got {:?}", other),
        }
    }

    // ---------------------------------------------------------------
    // 17. ZRANGEBYSCORE
    // ---------------------------------------------------------------
    #[tokio::test]
    async fn test_zrangebyscore() {
        let store = DataStore::new();
        seed_zset(
            &store,
            "zk",
            &[("1", "a"), ("2", "b"), ("3", "c"), ("4", "d")],
        )
        .await;

        let cmd = ZRangeByScoreCommand::new(store.clone());

        // ZRANGEBYSCORE zk 2 3
        let result = cmd
            .execute(vec![bulk("zk"), bulk("2"), bulk("3")])
            .await
            .unwrap();
        match result {
            RespValue::Array(Some(arr)) => {
                assert_eq!(arr.len(), 2);
                assert_eq!(arr[0], bulk_bytes("b"));
                assert_eq!(arr[1], bulk_bytes("c"));
            }
            other => panic!("Expected Array, got {:?}", other),
        }

        // ZRANGEBYSCORE zk -inf +inf WITHSCORES
        let result = cmd
            .execute(vec![
                bulk("zk"),
                bulk("-inf"),
                bulk("+inf"),
                bulk("WITHSCORES"),
            ])
            .await
            .unwrap();
        match result {
            RespValue::Array(Some(arr)) => {
                assert_eq!(arr.len(), 8); // 4 members * 2
                assert_eq!(arr[0], bulk_bytes("a"));
                assert_eq!(arr[1], bulk_bytes("1"));
            }
            other => panic!("Expected Array, got {:?}", other),
        }

        // ZRANGEBYSCORE with LIMIT
        let result = cmd
            .execute(vec![
                bulk("zk"),
                bulk("-inf"),
                bulk("+inf"),
                bulk("LIMIT"),
                bulk("1"),
                bulk("2"),
            ])
            .await
            .unwrap();
        match result {
            RespValue::Array(Some(arr)) => {
                assert_eq!(arr.len(), 2);
                assert_eq!(arr[0], bulk_bytes("b"));
                assert_eq!(arr[1], bulk_bytes("c"));
            }
            other => panic!("Expected Array, got {:?}", other),
        }
    }

    // ---------------------------------------------------------------
    // 18. ZRANK / ZREVRANK
    // ---------------------------------------------------------------
    #[tokio::test]
    async fn test_zrank_zrevrank() {
        let store = DataStore::new();
        seed_zset(&store, "zk", &[("1", "a"), ("2", "b"), ("3", "c")]).await;

        let zrank = ZRankCommand::new(store.clone());
        let zrevrank = ZRevRankCommand::new(store.clone());

        // ZRANK
        let result = zrank.execute(vec![bulk("zk"), bulk("a")]).await.unwrap();
        assert_eq!(result, RespValue::Integer(0));

        let result = zrank.execute(vec![bulk("zk"), bulk("c")]).await.unwrap();
        assert_eq!(result, RespValue::Integer(2));

        // ZRANK non-existent member
        let result = zrank
            .execute(vec![bulk("zk"), bulk("missing")])
            .await
            .unwrap();
        assert_eq!(result, RespValue::BulkString(None));

        // ZREVRANK
        let result = zrevrank.execute(vec![bulk("zk"), bulk("a")]).await.unwrap();
        assert_eq!(result, RespValue::Integer(2));

        let result = zrevrank.execute(vec![bulk("zk"), bulk("c")]).await.unwrap();
        assert_eq!(result, RespValue::Integer(0));
    }

    // ---------------------------------------------------------------
    // 19. ZINCRBY
    // ---------------------------------------------------------------
    #[tokio::test]
    async fn test_zincrby() {
        let store = DataStore::new();
        seed_zset(&store, "zk", &[("5", "a")]).await;

        let zincrby = ZIncrByCommand::new(store.clone());

        // Increment existing member
        let result = zincrby
            .execute(vec![bulk("zk"), bulk("3"), bulk("a")])
            .await
            .unwrap();
        assert_eq!(result, bulk_bytes("8")); // 5 + 3

        // Increment non-existing member (starts at 0)
        let result = zincrby
            .execute(vec![bulk("zk"), bulk("10"), bulk("newmember")])
            .await
            .unwrap();
        assert_eq!(result, bulk_bytes("10"));

        // Negative increment
        let result = zincrby
            .execute(vec![bulk("zk"), bulk("-2"), bulk("a")])
            .await
            .unwrap();
        assert_eq!(result, bulk_bytes("6")); // 8 - 2

        // ZINCRBY on non-existent key creates it
        let result = zincrby
            .execute(vec![bulk("newkey"), bulk("42"), bulk("x")])
            .await
            .unwrap();
        assert_eq!(result, bulk_bytes("42"));
    }

    // ---------------------------------------------------------------
    // 20. ZPOPMIN / ZPOPMAX
    // ---------------------------------------------------------------
    #[tokio::test]
    async fn test_zpopmin_zpopmax() {
        let store = DataStore::new();
        seed_zset(
            &store,
            "zk",
            &[("1", "a"), ("2", "b"), ("3", "c"), ("4", "d")],
        )
        .await;

        let zpopmin = ZPopMinCommand::new(store.clone());
        let zpopmax = ZPopMaxCommand::new(store.clone());

        // ZPOPMIN zk 2  -> pops a(1), b(2)
        let result = zpopmin.execute(vec![bulk("zk"), bulk("2")]).await.unwrap();
        match result {
            RespValue::Array(Some(arr)) => {
                assert_eq!(arr.len(), 4); // 2 pairs of (member, score)
                assert_eq!(arr[0], bulk_bytes("a"));
                assert_eq!(arr[1], bulk_bytes("1"));
                assert_eq!(arr[2], bulk_bytes("b"));
                assert_eq!(arr[3], bulk_bytes("2"));
            }
            other => panic!("Expected Array, got {:?}", other),
        }

        // ZPOPMAX zk 1 -> pops d(4)
        let result = zpopmax.execute(vec![bulk("zk"), bulk("1")]).await.unwrap();
        match result {
            RespValue::Array(Some(arr)) => {
                assert_eq!(arr.len(), 2);
                assert_eq!(arr[0], bulk_bytes("d"));
                assert_eq!(arr[1], bulk_bytes("4"));
            }
            other => panic!("Expected Array, got {:?}", other),
        }

        // Only "c" remains
        let zcard = ZCardCommand::new(store.clone());
        let result = zcard.execute(vec![bulk("zk")]).await.unwrap();
        assert_eq!(result, RespValue::Integer(1));

        // ZPOPMIN on non-existent key
        let result = zpopmin.execute(vec![bulk("nokey")]).await.unwrap();
        assert_eq!(result, RespValue::Array(Some(vec![])));
    }

    // ---------------------------------------------------------------
    // 21. ZMSCORE
    // ---------------------------------------------------------------
    #[tokio::test]
    async fn test_zmscore() {
        let store = DataStore::new();
        seed_zset(&store, "zk", &[("1", "a"), ("2", "b"), ("3", "c")]).await;

        let cmd = ZMScoreCommand::new(store.clone());

        // ZMSCORE zk a missing c
        let result = cmd
            .execute(vec![bulk("zk"), bulk("a"), bulk("missing"), bulk("c")])
            .await
            .unwrap();
        match result {
            RespValue::Array(Some(arr)) => {
                assert_eq!(arr.len(), 3);
                assert_eq!(arr[0], bulk_bytes("1"));
                assert_eq!(arr[1], RespValue::BulkString(None));
                assert_eq!(arr[2], bulk_bytes("3"));
            }
            other => panic!("Expected Array, got {:?}", other),
        }

        // ZMSCORE on non-existent key
        let result = cmd.execute(vec![bulk("nokey"), bulk("a")]).await.unwrap();
        match result {
            RespValue::Array(Some(arr)) => {
                assert_eq!(arr.len(), 1);
                assert_eq!(arr[0], RespValue::BulkString(None));
            }
            other => panic!("Expected Array, got {:?}", other),
        }
    }

    // ---------------------------------------------------------------
    // 22. ZUNIONSTORE
    // ---------------------------------------------------------------
    #[tokio::test]
    async fn test_zunionstore() {
        let store = DataStore::new();
        seed_zset(&store, "z1", &[("1", "a"), ("2", "b")]).await;
        seed_zset(&store, "z2", &[("3", "b"), ("4", "c")]).await;

        let cmd = ZUnionStoreCommand::new(store.clone());

        // ZUNIONSTORE dest 2 z1 z2
        let result = cmd
            .execute(vec![bulk("dest"), bulk("2"), bulk("z1"), bulk("z2")])
            .await
            .unwrap();
        assert_eq!(result, RespValue::Integer(3)); // a, b, c

        // Verify scores: a=1, b=2+3=5, c=4
        let zscore = ZScoreCommand::new(store.clone());
        let a = zscore.execute(vec![bulk("dest"), bulk("a")]).await.unwrap();
        assert_eq!(a, bulk_bytes("1"));

        let b = zscore.execute(vec![bulk("dest"), bulk("b")]).await.unwrap();
        assert_eq!(b, bulk_bytes("5"));

        let c = zscore.execute(vec![bulk("dest"), bulk("c")]).await.unwrap();
        assert_eq!(c, bulk_bytes("4"));
    }

    // ---------------------------------------------------------------
    // 23. ZINTERSTORE
    // ---------------------------------------------------------------
    #[tokio::test]
    async fn test_zinterstore() {
        let store = DataStore::new();
        seed_zset(&store, "z1", &[("1", "a"), ("2", "b"), ("3", "c")]).await;
        seed_zset(&store, "z2", &[("10", "b"), ("20", "c"), ("30", "d")]).await;

        let cmd = ZInterStoreCommand::new(store.clone());

        // ZINTERSTORE dest 2 z1 z2
        let result = cmd
            .execute(vec![bulk("dest"), bulk("2"), bulk("z1"), bulk("z2")])
            .await
            .unwrap();
        assert_eq!(result, RespValue::Integer(2)); // b and c

        let zscore = ZScoreCommand::new(store.clone());
        let b = zscore.execute(vec![bulk("dest"), bulk("b")]).await.unwrap();
        assert_eq!(b, bulk_bytes("12")); // 2 + 10

        let c = zscore.execute(vec![bulk("dest"), bulk("c")]).await.unwrap();
        assert_eq!(c, bulk_bytes("23")); // 3 + 20

        // "a" and "d" should not be present
        let a = zscore.execute(vec![bulk("dest"), bulk("a")]).await.unwrap();
        assert_eq!(a, RespValue::BulkString(None));

        // ZINTERSTORE with non-existent key yields 0
        let result = cmd
            .execute(vec![bulk("dest2"), bulk("2"), bulk("z1"), bulk("nokey")])
            .await
            .unwrap();
        assert_eq!(result, RespValue::Integer(0));
    }

    // ---------------------------------------------------------------
    // 24. ZSCAN
    // ---------------------------------------------------------------
    #[tokio::test]
    async fn test_zscan() {
        let store = DataStore::new();
        seed_zset(&store, "zk", &[("1", "a"), ("2", "b"), ("3", "c")]).await;

        let zscan = ZScanCommand::new(store.clone());

        // ZSCAN zk 0 (default count = 10, returns all)
        let result = zscan.execute(vec![bulk("zk"), bulk("0")]).await.unwrap();
        match result {
            RespValue::Array(Some(arr)) => {
                assert_eq!(arr.len(), 2); // [cursor, [items...]]
                                          // cursor should be "0" since all items fit in one scan
                assert_eq!(arr[0], bulk_bytes("0"));
                match &arr[1] {
                    RespValue::Array(Some(items)) => {
                        // 3 members * 2 (member + score) = 6
                        assert_eq!(items.len(), 6);
                    }
                    other => panic!("Expected inner Array, got {:?}", other),
                }
            }
            other => panic!("Expected Array, got {:?}", other),
        }

        // ZSCAN on non-existent key
        let result = zscan.execute(vec![bulk("nokey"), bulk("0")]).await.unwrap();
        match result {
            RespValue::Array(Some(arr)) => {
                assert_eq!(arr[0], bulk_bytes("0"));
                match &arr[1] {
                    RespValue::Array(Some(items)) => {
                        assert!(items.is_empty());
                    }
                    other => panic!("Expected empty inner Array, got {:?}", other),
                }
            }
            other => panic!("Expected Array, got {:?}", other),
        }

        // ZSCAN with COUNT 1 (paginated)
        let result = zscan
            .execute(vec![bulk("zk"), bulk("0"), bulk("COUNT"), bulk("1")])
            .await
            .unwrap();
        match result {
            RespValue::Array(Some(arr)) => {
                // cursor should be non-zero since there are more items
                assert_ne!(arr[0], bulk_bytes("0"));
                match &arr[1] {
                    RespValue::Array(Some(items)) => {
                        assert_eq!(items.len(), 2); // 1 member * 2
                    }
                    other => panic!("Expected inner Array, got {:?}", other),
                }
            }
            other => panic!("Expected Array, got {:?}", other),
        }
    }

    fn raw(b: &[u8]) -> RespValue {
        RespValue::BulkString(Some(b.to_vec()))
    }

    fn array(v: RespValue) -> Vec<RespValue> {
        match v {
            RespValue::Array(Some(arr)) => arr,
            other => panic!("Expected Array, got {:?}", other),
        }
    }

    // ---------------------------------------------------------------
    // 25. Binary-safe members, byte ordering for equal scores
    // ---------------------------------------------------------------
    #[tokio::test]
    async fn test_binary_members() {
        let store = DataStore::new();
        let zadd = ZAddCommand::new(store.clone());
        let result = zadd
            .execute(vec![
                raw(b"z\xff"),
                bulk("1"),
                raw(b"\xff\xfe"),
                bulk("1"),
                raw(b"a"),
                bulk("0"),
                raw(b"\x00"),
            ])
            .await
            .unwrap();
        assert_eq!(result, RespValue::Integer(3));

        let zrange = ZRangeCommand::new(store.clone());
        let arr = array(
            zrange
                .execute(vec![raw(b"z\xff"), bulk("0"), bulk("-1")])
                .await
                .unwrap(),
        );
        assert_eq!(arr, vec![raw(b"\x00"), raw(b"a"), raw(b"\xff\xfe")]);

        let zscore = ZScoreCommand::new(store.clone());
        let result = zscore
            .execute(vec![raw(b"z\xff"), raw(b"\xff\xfe")])
            .await
            .unwrap();
        assert_eq!(result, bulk_bytes("1"));

        // Members above 0x7f must still be included in score ranges
        let cmd = ZRangeByScoreCommand::new(store.clone());
        let arr = array(
            cmd.execute(vec![raw(b"z\xff"), bulk("1"), bulk("1")])
                .await
                .unwrap(),
        );
        assert_eq!(arr, vec![raw(b"a"), raw(b"\xff\xfe")]);

        let zrank = ZRankCommand::new(store.clone());
        let result = zrank
            .execute(vec![raw(b"z\xff"), raw(b"\xff\xfe")])
            .await
            .unwrap();
        assert_eq!(result, RespValue::Integer(2));
    }

    // ---------------------------------------------------------------
    // 26. NaN handling in ZADD / ZINCRBY
    // ---------------------------------------------------------------
    #[tokio::test]
    async fn test_nan_scores() {
        let store = DataStore::new();
        let zadd = ZAddCommand::new(store.clone());
        let result = zadd
            .execute(vec![bulk("zk"), bulk("nan"), bulk("a")])
            .await
            .unwrap();
        assert_eq!(
            result,
            RespValue::Error("ERR value is not a valid float".to_string())
        );
        assert!(store.sorted_sets.read().await.is_empty());

        seed_zset(&store, "zk", &[("+inf", "a")]).await;
        let zincrby = ZIncrByCommand::new(store.clone());
        let result = zincrby
            .execute(vec![bulk("zk"), bulk("-inf"), bulk("a")])
            .await
            .unwrap();
        assert_eq!(
            result,
            RespValue::Error("ERR resulting score is not a number (NaN)".to_string())
        );
        let zscore = ZScoreCommand::new(store.clone());
        let result = zscore.execute(vec![bulk("zk"), bulk("a")]).await.unwrap();
        assert_eq!(result, bulk_bytes("inf"));

        // A NaN result must not create the key
        let result = zincrby
            .execute(vec![bulk("other"), bulk("nan"), bulk("a")])
            .await
            .unwrap();
        assert!(matches!(result, RespValue::Error(_)));
        assert!(!store.sorted_sets.read().await.contains_key(&b"other"[..]));
    }

    // ---------------------------------------------------------------
    // 27. Empty sorted sets are removed
    // ---------------------------------------------------------------
    #[tokio::test]
    async fn test_empty_sets_are_removed() {
        let store = DataStore::new();

        // ZADD XX on a missing key does not create it
        let zadd = ZAddCommand::new(store.clone());
        let result = zadd
            .execute(vec![bulk("zk"), bulk("XX"), bulk("1"), bulk("a")])
            .await
            .unwrap();
        assert_eq!(result, RespValue::Integer(0));
        assert!(store.sorted_sets.read().await.is_empty());

        seed_zset(&store, "zk", &[("1", "a"), ("2", "b")]).await;
        let zrem = ZRemCommand::new(store.clone());
        zrem.execute(vec![bulk("zk"), bulk("a"), bulk("b")])
            .await
            .unwrap();
        assert!(store.sorted_sets.read().await.is_empty());

        seed_zset(&store, "zk", &[("1", "a"), ("2", "b")]).await;
        let zpopmax = ZPopMaxCommand::new(store.clone());
        let arr = array(zpopmax.execute(vec![bulk("zk"), bulk("5")]).await.unwrap());
        assert_eq!(arr.len(), 4);
        assert!(store.sorted_sets.read().await.is_empty());

        // *STORE with an empty result deletes the destination
        seed_zset(&store, "dest", &[("1", "x")]).await;
        seed_zset(&store, "z1", &[("1", "a")]).await;
        seed_zset(&store, "z2", &[("1", "b")]).await;
        let inter = ZInterStoreCommand::new(store.clone());
        let result = inter
            .execute(vec![bulk("dest"), bulk("2"), bulk("z1"), bulk("z2")])
            .await
            .unwrap();
        assert_eq!(result, RespValue::Integer(0));
        assert!(!store.sorted_sets.read().await.contains_key(&b"dest"[..]));

        seed_zset(&store, "dest", &[("1", "x")]).await;
        let result = inter
            .execute(vec![bulk("dest"), bulk("1"), bulk("missing")])
            .await
            .unwrap();
        assert_eq!(result, RespValue::Integer(0));
        assert!(!store.sorted_sets.read().await.contains_key(&b"dest"[..]));

        seed_zset(&store, "dest", &[("1", "x")]).await;
        let union = ZUnionStoreCommand::new(store.clone());
        let result = union
            .execute(vec![
                bulk("dest"),
                bulk("2"),
                bulk("nokey1"),
                bulk("nokey2"),
            ])
            .await
            .unwrap();
        assert_eq!(result, RespValue::Integer(0));
        assert!(!store.sorted_sets.read().await.contains_key(&b"dest"[..]));
    }

    // ---------------------------------------------------------------
    // 28. Extreme index / count arguments
    // ---------------------------------------------------------------
    #[tokio::test]
    async fn test_extreme_counts() {
        let store = DataStore::new();
        seed_zset(&store, "zk", &[("1", "a"), ("2", "b"), ("3", "c")]).await;
        let min = i64::MIN.to_string();
        let max = i64::MAX.to_string();

        let zrange = ZRangeCommand::new(store.clone());
        let arr = array(
            zrange
                .execute(vec![bulk("zk"), bulk(&min), bulk(&max)])
                .await
                .unwrap(),
        );
        assert_eq!(arr.len(), 3);
        let arr = array(
            zrange
                .execute(vec![bulk("zk"), bulk(&max), bulk(&min)])
                .await
                .unwrap(),
        );
        assert!(arr.is_empty());
        let arr = array(
            zrange
                .execute(vec![bulk("zk"), bulk(&min), bulk(&min), bulk("REV")])
                .await
                .unwrap(),
        );
        assert!(arr.is_empty());
        // A stop index before the start of the set selects nothing
        let arr = array(
            zrange
                .execute(vec![bulk("zk"), bulk("0"), bulk("-10")])
                .await
                .unwrap(),
        );
        assert!(arr.is_empty());

        for (offset, count, expected) in [
            (max.as_str(), max.as_str(), 0),
            (min.as_str(), max.as_str(), 0),
            ("1", min.as_str(), 2),
            ("0", &max, 3),
        ] {
            let arr = array(
                zrange
                    .execute(vec![
                        bulk("zk"),
                        bulk("-inf"),
                        bulk("+inf"),
                        bulk("BYSCORE"),
                        bulk("LIMIT"),
                        bulk(offset),
                        bulk(count),
                    ])
                    .await
                    .unwrap(),
            );
            assert_eq!(arr.len(), expected, "LIMIT {} {}", offset, count);
        }

        let zrandmember = ZRandMemberCommand::new(store.clone());
        let arr = array(
            zrandmember
                .execute(vec![bulk("zk"), bulk(&max)])
                .await
                .unwrap(),
        );
        assert_eq!(arr.len(), 3);
        let result = zrandmember
            .execute(vec![bulk("zk"), bulk(&min)])
            .await
            .unwrap();
        assert!(matches!(result, RespValue::Error(_)));
        let arr = array(
            zrandmember
                .execute(vec![bulk("zk"), bulk("-5"), bulk("WITHSCORES")])
                .await
                .unwrap(),
        );
        assert_eq!(arr.len(), 10);

        let zscan = ZScanCommand::new(store.clone());
        let arr = array(
            zscan
                .execute(vec![bulk("zk"), bulk("1"), bulk("COUNT"), bulk(&max)])
                .await
                .unwrap(),
        );
        assert_eq!(arr[0], bulk_bytes("0"));
        assert_eq!(array(arr[1].clone()).len(), 4);
        let arr = array(
            zscan
                .execute(vec![bulk("zk"), bulk(&u64::MAX.to_string())])
                .await
                .unwrap(),
        );
        assert_eq!(arr[0], bulk_bytes("0"));
        let result = zscan
            .execute(vec![bulk("zk"), bulk("0"), bulk("COUNT"), bulk(&min)])
            .await
            .unwrap();
        assert!(matches!(result, RespValue::Error(_)));
        let result = zscan
            .execute(vec![bulk("zk"), bulk("0"), bulk("COUNT")])
            .await
            .unwrap();
        assert!(matches!(result, RespValue::Error(_)));

        let union = ZUnionStoreCommand::new(store.clone());
        let result = union
            .execute(vec![bulk("dest"), bulk(&max), bulk("zk")])
            .await
            .unwrap();
        assert_eq!(result, RespValue::Error("ERR syntax error".to_string()));

        let zpopmin = ZPopMinCommand::new(store.clone());
        let result = zpopmin.execute(vec![bulk("zk"), bulk(&min)]).await.unwrap();
        assert_eq!(
            result,
            RespValue::Error("ERR value is out of range, must be positive".to_string())
        );
        let arr = array(zpopmin.execute(vec![bulk("zk"), bulk(&max)]).await.unwrap());
        assert_eq!(arr.len(), 6);
        assert!(store.sorted_sets.read().await.is_empty());
    }

    // ---------------------------------------------------------------
    // 29. Exclusive score bounds and inverted ranges
    // ---------------------------------------------------------------
    #[tokio::test]
    async fn test_score_bounds() {
        let store = DataStore::new();
        seed_zset(
            &store,
            "zk",
            &[("1", "a"), ("2", "b"), ("3", "c"), ("4", "d")],
        )
        .await;

        let zcount = ZCountCommand::new(store.clone());
        let result = zcount
            .execute(vec![bulk("zk"), bulk("(1"), bulk("(4")])
            .await
            .unwrap();
        assert_eq!(result, RespValue::Integer(2));
        let result = zcount
            .execute(vec![bulk("zk"), bulk("3"), bulk("1")])
            .await
            .unwrap();
        assert_eq!(result, RespValue::Integer(0));

        let cmd = ZRevRangeByScoreCommand::new(store.clone());
        let arr = array(
            cmd.execute(vec![bulk("zk"), bulk("(4"), bulk("2")])
                .await
                .unwrap(),
        );
        assert_eq!(arr, vec![bulk_bytes("c"), bulk_bytes("b")]);

        let zrange = ZRangeCommand::new(store.clone());
        let arr = array(
            zrange
                .execute(vec![
                    bulk("zk"),
                    bulk("+inf"),
                    bulk("(2"),
                    bulk("BYSCORE"),
                    bulk("REV"),
                ])
                .await
                .unwrap(),
        );
        assert_eq!(arr, vec![bulk_bytes("d"), bulk_bytes("c")]);
    }

    // ---------------------------------------------------------------
    // 30. ZSCAN MATCH
    // ---------------------------------------------------------------
    #[tokio::test]
    async fn test_zscan_match() {
        let store = DataStore::new();
        let zadd = ZAddCommand::new(store.clone());
        zadd.execute(vec![
            bulk("zk"),
            bulk("1"),
            bulk("foo"),
            bulk("2"),
            bulk("bar"),
            bulk("3"),
            raw(b"f\xff"),
        ])
        .await
        .unwrap();

        let zscan = ZScanCommand::new(store.clone());
        let arr = array(
            zscan
                .execute(vec![bulk("zk"), bulk("0"), bulk("MATCH"), bulk("f*")])
                .await
                .unwrap(),
        );
        assert_eq!(arr[0], bulk_bytes("0"));
        assert_eq!(
            array(arr[1].clone()),
            vec![
                bulk_bytes("foo"),
                bulk_bytes("1"),
                raw(b"f\xff"),
                bulk_bytes("3")
            ]
        );
    }

    // ---------------------------------------------------------------
    // 31. Serialization round trip
    // ---------------------------------------------------------------
    #[test]
    fn test_sorted_set_serde_roundtrip() {
        let mut zs = SortedSet::new();
        zs.insert(b"\xff\xfe".to_vec(), 1.5);
        zs.insert(b"a".to_vec(), -2.0);

        let json = serde_json::to_vec(&zs).unwrap();
        let back: SortedSet = serde_json::from_slice(&json).unwrap();
        assert_eq!(back.len(), 2);
        assert_eq!(back.score(b"\xff\xfe"), Some(1.5));
        assert_eq!(back.rank(b"a"), Some(0));
        assert_eq!(back.members.len(), 2);
    }
}
