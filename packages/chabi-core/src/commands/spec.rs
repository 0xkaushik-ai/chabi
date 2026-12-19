use crate::commands::{arg_bytes, parse_i64};
use crate::resp::RespValue;
use crate::storage::KeyType;

/// Where the key arguments of a command are.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Keys {
    None,
    First,
    FirstTwo,
    Second,
    /// Every argument from this index on.
    From(usize),
    /// Arguments 0, 2, 4, ... (MSET-style key/value pairs).
    EveryOther,
    /// `numkeys` at this index, followed by that many keys.
    NumKeys(usize),
    /// Destination at 0, `numkeys` at 1, then the source keys.
    DestNumKeys,
}

impl Keys {
    pub fn positions(self, args: &[RespValue]) -> Vec<usize> {
        let n = args.len();
        match self {
            Keys::None => vec![],
            Keys::First => (0..n.min(1)).collect(),
            Keys::FirstTwo => (0..n.min(2)).collect(),
            Keys::Second => (1..n.min(2)).collect(),
            Keys::From(i) => (i.min(n)..n).collect(),
            Keys::EveryOther => (0..n).step_by(2).collect(),
            Keys::NumKeys(at) => numkeys_range(args, at),
            Keys::DestNumKeys => {
                let mut v: Vec<usize> = (0..n.min(1)).collect();
                v.extend(numkeys_range(args, 1));
                v
            }
        }
    }

    pub fn keys(self, args: &[RespValue]) -> Vec<Vec<u8>> {
        self.positions(args)
            .into_iter()
            .filter_map(|i| arg_bytes(&args[i]))
            .collect()
    }
}

fn numkeys_range(args: &[RespValue], at: usize) -> Vec<usize> {
    let count = args
        .get(at)
        .and_then(arg_bytes)
        .and_then(|b| parse_i64(&b))
        .unwrap_or(0)
        .max(0) as usize;
    let start = at + 1;
    let end = start.saturating_add(count).min(args.len());
    (start.min(end)..end).collect()
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct CommandSpec {
    pub write: bool,
    /// Every key the command reads or writes.
    pub keys: Keys,
    /// Keys that must already hold `ty` (if they exist).
    pub checked: Keys,
    pub ty: Option<KeyType>,
    /// Argument index of a destination that is replaced whatever its current type.
    pub dest: Option<usize>,
}

const fn spec(write: bool, keys: Keys, ty: Option<KeyType>) -> CommandSpec {
    CommandSpec {
        write,
        keys,
        checked: if ty.is_some() { keys } else { Keys::None },
        ty,
        dest: None,
    }
}

const R: bool = false;
const W: bool = true;

pub fn command_spec(name: &str) -> CommandSpec {
    use KeyType::*;
    use Keys::*;
    match name {
        "DEL" | "UNLINK" => spec(W, From(0), Option::None),
        "EXISTS" | "TOUCH" => spec(R, From(0), Option::None),
        "TYPE" | "TTL" | "PTTL" => spec(R, First, Option::None),
        "EXPIRE" | "PEXPIRE" | "EXPIREAT" | "PEXPIREAT" | "PERSIST" => spec(W, First, Option::None),
        "RENAME" | "RENAMENX" | "COPY" => spec(W, FirstTwo, Option::None),
        "OBJECT" => spec(R, Second, Option::None),
        "FLUSHDB" => spec(W, None, Option::None),

        "GET" | "STRLEN" | "GETRANGE" | "GETBIT" | "BITCOUNT" | "BITPOS" => {
            spec(R, First, Some(String))
        }
        "APPEND" | "INCR" | "DECR" | "INCRBY" | "DECRBY" | "INCRBYFLOAT" | "SETRANGE"
        | "GETDEL" | "GETEX" | "SETBIT" => spec(W, First, Some(String)),
        "MGET" => spec(R, From(0), Option::None),
        // SET-family replaces values of any type; the handlers deal with NX/GET.
        "SET" | "SETNX" | "SETEX" | "PSETEX" => spec(W, First, Option::None),
        "MSET" | "MSETNX" => spec(W, EveryOther, Option::None),

        "LPUSH" | "RPUSH" | "LPOP" | "RPOP" | "LSET" | "LTRIM" | "LINSERT" | "LREM" | "LPUSHX"
        | "RPUSHX" => spec(W, First, Some(List)),
        "LRANGE" | "LLEN" | "LINDEX" | "LPOS" => spec(R, First, Some(List)),
        "LMOVE" => spec(W, FirstTwo, Some(List)),

        "SADD" | "SREM" | "SPOP" => spec(W, First, Some(Set)),
        "SMEMBERS" | "SISMEMBER" | "SCARD" | "SRANDMEMBER" | "SSCAN" | "SMISMEMBER" => {
            spec(R, First, Some(Set))
        }
        "SMOVE" => spec(W, FirstTwo, Some(Set)),
        "SINTER" | "SUNION" | "SDIFF" => spec(R, From(0), Some(Set)),
        "SINTERCARD" => spec(R, NumKeys(0), Some(Set)),
        "SINTERSTORE" | "SUNIONSTORE" | "SDIFFSTORE" => CommandSpec {
            write: W,
            keys: From(0),
            checked: From(1),
            ty: Some(Set),
            dest: Some(0),
        },

        "HSET" | "HMSET" | "HDEL" | "HINCRBY" | "HINCRBYFLOAT" | "HSETNX" => {
            spec(W, First, Some(Hash))
        }
        "HGET" | "HGETALL" | "HEXISTS" | "HLEN" | "HKEYS" | "HVALS" | "HMGET" | "HSTRLEN"
        | "HSCAN" | "HRANDFIELD" => spec(R, First, Some(Hash)),

        "ZADD" | "ZREM" | "ZINCRBY" | "ZPOPMIN" | "ZPOPMAX" => spec(W, First, Some(ZSet)),
        "ZSCORE" | "ZCARD" | "ZCOUNT" | "ZRANGE" | "ZREVRANGE" | "ZRANGEBYSCORE"
        | "ZREVRANGEBYSCORE" | "ZRANK" | "ZREVRANK" | "ZRANDMEMBER" | "ZMSCORE" | "ZSCAN" => {
            spec(R, First, Some(ZSet))
        }
        "ZUNIONSTORE" | "ZINTERSTORE" => CommandSpec {
            write: W,
            keys: DestNumKeys,
            checked: None,
            ty: Some(ZSet),
            dest: Some(0),
        },

        "PFADD" => spec(W, First, Some(Hll)),
        "PFCOUNT" => spec(R, From(0), Some(Hll)),
        "PFMERGE" => spec(W, From(0), Some(Hll)),

        _ => spec(R, None, Option::None),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn args(items: &[&str]) -> Vec<RespValue> {
        items
            .iter()
            .map(|s| RespValue::BulkString(Some(s.as_bytes().to_vec())))
            .collect()
    }

    #[test]
    fn test_key_positions() {
        let a = args(&["k1", "v1", "k2", "v2"]);
        assert_eq!(Keys::EveryOther.positions(&a), vec![0, 2]);
        assert_eq!(Keys::From(1).positions(&a), vec![1, 2, 3]);
        assert_eq!(Keys::First.positions(&a), vec![0]);
        assert_eq!(Keys::FirstTwo.positions(&a), vec![0, 1]);
        assert_eq!(Keys::None.positions(&a), Vec::<usize>::new());
        assert_eq!(Keys::First.positions(&[]), Vec::<usize>::new());
    }

    #[test]
    fn test_numkeys_positions() {
        let a = args(&["dest", "2", "a", "b", "WEIGHTS", "1", "2"]);
        assert_eq!(Keys::DestNumKeys.positions(&a), vec![0, 2, 3]);
        let a = args(&["2", "a", "b", "LIMIT", "1"]);
        assert_eq!(Keys::NumKeys(0).positions(&a), vec![1, 2]);
        let a = args(&["99", "a"]);
        assert_eq!(Keys::NumKeys(0).positions(&a), vec![1]);
        let a = args(&["-5", "a"]);
        assert!(Keys::NumKeys(0).positions(&a).is_empty());
        let a = args(&["x"]);
        assert!(Keys::NumKeys(0).positions(&a).is_empty());
    }

    #[test]
    fn test_specs() {
        let s = command_spec("LPUSH");
        assert!(s.write);
        assert_eq!(s.ty, Some(KeyType::List));
        assert_eq!(s.checked, Keys::First);

        let s = command_spec("SINTERSTORE");
        assert_eq!(s.checked, Keys::From(1));
        assert_eq!(s.dest, Some(0));

        let s = command_spec("SET");
        assert!(s.write);
        assert_eq!(s.ty, None);

        assert!(!command_spec("GET").write);
        assert_eq!(command_spec("PING").keys, Keys::None);
    }
}
