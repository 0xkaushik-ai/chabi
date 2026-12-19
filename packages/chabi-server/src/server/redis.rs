use chabi_core::commands::pubsub::{PubSubRegistry, SharedPubSub, Subscriber};
use chabi_core::commands::sorted_set::SortedSet;
use chabi_core::commands::spec::{command_spec, CommandSpec};
use chabi_core::commands::{arg_bytes, CommandHandler, WRONGTYPE};
use chabi_core::resp::{RespParser, RespValue};
use chabi_core::storage::{DataStore, Snapshot};
use chabi_core::Result;
use chabi_core::RwLock;
use futures::{Sink, SinkExt, StreamExt};
use redb::{
    Database, ReadTransaction, ReadableDatabase, ReadableTable, TableDefinition, TableError,
};
use serde::de::DeserializeOwned;
use std::collections::{HashMap, HashSet};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc;
use tokio::time::sleep;
use tokio_util::codec::Framed;

type BoxedError = Box<dyn std::error::Error + Send + Sync>;
type Registry = Arc<HashMap<String, Box<dyn CommandHandler + Send + Sync>>>;

static NEXT_CONN_ID: AtomicUsize = AtomicUsize::new(1);

pub const NUM_DBS: usize = 16;
const PUBSUB_QUEUE_LEN: usize = 4096;
const EXPIRE_CYCLE: Duration = Duration::from_secs(1);
const EXPIRE_BATCH: usize = 1000;

/// Build a command registry bound to the given DataStore and PubSub channels.
/// SELECT and FLUSHALL are NOT included — they are handled specially in dispatch.
fn build_command_registry(
    store: &DataStore,
    pubsub: &SharedPubSub,
) -> HashMap<String, Box<dyn CommandHandler + Send + Sync>> {
    let mut reg = HashMap::new();

    macro_rules! insert {
        ($name:expr, $cmd:expr) => {
            reg.insert(
                $name.to_string(),
                Box::new($cmd) as Box<dyn CommandHandler + Send + Sync>,
            );
        };
    }

    // --- Connection commands ---
    insert!("PING", chabi_core::commands::connection::PingCommand::new());
    insert!("ECHO", chabi_core::commands::connection::EchoCommand::new());
    insert!("QUIT", chabi_core::commands::connection::QuitCommand::new());
    insert!(
        "RESET",
        chabi_core::commands::connection::ResetCommand::new()
    );
    insert!("AUTH", chabi_core::commands::connection::AuthCommand::new());
    insert!(
        "CLIENT",
        chabi_core::commands::connection::ClientCommand::new()
    );
    insert!(
        "HELLO",
        chabi_core::commands::connection::HelloCommand::new()
    );

    // --- String commands ---
    insert!(
        "SET",
        chabi_core::commands::string::SetCommand::new(store.clone())
    );
    insert!(
        "GET",
        chabi_core::commands::string::GetCommand::new(store.clone())
    );
    insert!(
        "DEL",
        chabi_core::commands::string::DelCommand::new(store.clone())
    );
    insert!(
        "EXISTS",
        chabi_core::commands::string::ExistsCommand::new(store.clone())
    );
    insert!(
        "APPEND",
        chabi_core::commands::string::AppendCommand::new(store.clone())
    );
    insert!(
        "STRLEN",
        chabi_core::commands::string::StrlenCommand::new(store.clone())
    );
    insert!(
        "INCR",
        chabi_core::commands::string::IncrCommand::new(store.clone())
    );
    insert!(
        "DECR",
        chabi_core::commands::string::DecrCommand::new(store.clone())
    );
    insert!(
        "INCRBY",
        chabi_core::commands::string::IncrByCommand::new(store.clone())
    );
    insert!(
        "DECRBY",
        chabi_core::commands::string::DecrByCommand::new(store.clone())
    );
    insert!(
        "INCRBYFLOAT",
        chabi_core::commands::string::IncrByFloatCommand::new(store.clone())
    );
    insert!(
        "MGET",
        chabi_core::commands::string::MGetCommand::new(store.clone())
    );
    insert!(
        "MSET",
        chabi_core::commands::string::MSetCommand::new(store.clone())
    );
    insert!(
        "MSETNX",
        chabi_core::commands::string::MSetNxCommand::new(store.clone())
    );
    insert!(
        "SETNX",
        chabi_core::commands::string::SetNxCommand::new(store.clone())
    );
    insert!(
        "SETEX",
        chabi_core::commands::string::SetExCommand::new(store.clone())
    );
    insert!(
        "PSETEX",
        chabi_core::commands::string::PSetExCommand::new(store.clone())
    );
    insert!(
        "GETRANGE",
        chabi_core::commands::string::GetRangeCommand::new(store.clone())
    );
    insert!(
        "SETRANGE",
        chabi_core::commands::string::SetRangeCommand::new(store.clone())
    );
    insert!(
        "GETDEL",
        chabi_core::commands::string::GetDelCommand::new(store.clone())
    );
    insert!(
        "GETEX",
        chabi_core::commands::string::GetExCommand::new(store.clone())
    );

    // --- Key commands ---
    insert!(
        "KEYS",
        chabi_core::commands::key::KeysCommand::new(store.clone())
    );
    insert!(
        "TTL",
        chabi_core::commands::key::TTLCommand::new(store.clone())
    );
    insert!(
        "PTTL",
        chabi_core::commands::key::PTTLCommand::new(store.clone())
    );
    insert!(
        "EXPIRE",
        chabi_core::commands::key::ExpireCommand::new(store.clone())
    );
    insert!(
        "PEXPIRE",
        chabi_core::commands::key::PExpireCommand::new(store.clone())
    );
    insert!(
        "EXPIREAT",
        chabi_core::commands::key::ExpireAtCommand::new(store.clone())
    );
    insert!(
        "PEXPIREAT",
        chabi_core::commands::key::PExpireAtCommand::new(store.clone())
    );
    insert!(
        "RENAME",
        chabi_core::commands::key::RenameCommand::new(store.clone())
    );
    insert!(
        "RENAMENX",
        chabi_core::commands::key::RenameNxCommand::new(store.clone())
    );
    insert!(
        "TYPE",
        chabi_core::commands::key::TypeCommand::new(store.clone())
    );
    insert!(
        "PERSIST",
        chabi_core::commands::key::PersistCommand::new(store.clone())
    );
    insert!(
        "UNLINK",
        chabi_core::commands::key::UnlinkCommand::new(store.clone())
    );
    insert!(
        "RANDOMKEY",
        chabi_core::commands::key::RandomKeyCommand::new(store.clone())
    );
    insert!(
        "SCAN",
        chabi_core::commands::key::ScanCommand::new(store.clone())
    );
    insert!(
        "COPY",
        chabi_core::commands::key::CopyCommand::new(store.clone())
    );
    insert!(
        "TOUCH",
        chabi_core::commands::key::TouchCommand::new(store.clone())
    );
    insert!("OBJECT", chabi_core::commands::key::ObjectCommand::new());

    // --- List commands ---
    insert!(
        "LPUSH",
        chabi_core::commands::list::LPushCommand::new(store.clone())
    );
    insert!(
        "RPUSH",
        chabi_core::commands::list::RPushCommand::new(store.clone())
    );
    insert!(
        "LPOP",
        chabi_core::commands::list::LPopCommand::new(store.clone())
    );
    insert!(
        "RPOP",
        chabi_core::commands::list::RPopCommand::new(store.clone())
    );
    insert!(
        "LRANGE",
        chabi_core::commands::list::LRangeCommand::new(store.clone())
    );
    insert!(
        "LLEN",
        chabi_core::commands::list::LLenCommand::new(store.clone())
    );
    insert!(
        "LINDEX",
        chabi_core::commands::list::LIndexCommand::new(store.clone())
    );
    insert!(
        "LSET",
        chabi_core::commands::list::LSetCommand::new(store.clone())
    );
    insert!(
        "LTRIM",
        chabi_core::commands::list::LTrimCommand::new(store.clone())
    );
    insert!(
        "LINSERT",
        chabi_core::commands::list::LInsertCommand::new(store.clone())
    );
    insert!(
        "LREM",
        chabi_core::commands::list::LRemCommand::new(store.clone())
    );
    insert!(
        "LPOS",
        chabi_core::commands::list::LPosCommand::new(store.clone())
    );
    insert!(
        "LPUSHX",
        chabi_core::commands::list::LPushXCommand::new(store.clone())
    );
    insert!(
        "RPUSHX",
        chabi_core::commands::list::RPushXCommand::new(store.clone())
    );
    insert!(
        "LMOVE",
        chabi_core::commands::list::LMoveCommand::new(store.clone())
    );

    // --- Set commands ---
    insert!(
        "SADD",
        chabi_core::commands::set::SAddCommand::new(store.clone())
    );
    insert!(
        "SMEMBERS",
        chabi_core::commands::set::SMembersCommand::new(store.clone())
    );
    insert!(
        "SISMEMBER",
        chabi_core::commands::set::SIsMemberCommand::new(store.clone())
    );
    insert!(
        "SCARD",
        chabi_core::commands::set::SCardCommand::new(store.clone())
    );
    insert!(
        "SREM",
        chabi_core::commands::set::SRemCommand::new(store.clone())
    );
    insert!(
        "SPOP",
        chabi_core::commands::set::SPopCommand::new(store.clone())
    );
    insert!(
        "SRANDMEMBER",
        chabi_core::commands::set::SRandMemberCommand::new(store.clone())
    );
    insert!(
        "SMOVE",
        chabi_core::commands::set::SMoveCommand::new(store.clone())
    );
    insert!(
        "SINTER",
        chabi_core::commands::set::SInterCommand::new(store.clone())
    );
    insert!(
        "SUNION",
        chabi_core::commands::set::SUnionCommand::new(store.clone())
    );
    insert!(
        "SDIFF",
        chabi_core::commands::set::SDiffCommand::new(store.clone())
    );
    insert!(
        "SINTERSTORE",
        chabi_core::commands::set::SInterStoreCommand::new(store.clone())
    );
    insert!(
        "SUNIONSTORE",
        chabi_core::commands::set::SUnionStoreCommand::new(store.clone())
    );
    insert!(
        "SDIFFSTORE",
        chabi_core::commands::set::SDiffStoreCommand::new(store.clone())
    );
    insert!(
        "SSCAN",
        chabi_core::commands::set::SScanCommand::new(store.clone())
    );
    insert!(
        "SMISMEMBER",
        chabi_core::commands::set::SMisMemberCommand::new(store.clone())
    );
    insert!(
        "SINTERCARD",
        chabi_core::commands::set::SInterCardCommand::new(store.clone())
    );

    // --- Hash commands ---
    insert!(
        "HSET",
        chabi_core::commands::hash::HSetCommand::new(store.clone())
    );
    // HMSET is an alias for HSET
    insert!(
        "HMSET",
        chabi_core::commands::hash::HSetCommand::new(store.clone())
    );
    insert!(
        "HGET",
        chabi_core::commands::hash::HGetCommand::new(store.clone())
    );
    insert!(
        "HGETALL",
        chabi_core::commands::hash::HGetAllCommand::new(store.clone())
    );
    insert!(
        "HEXISTS",
        chabi_core::commands::hash::HExistsCommand::new(store.clone())
    );
    insert!(
        "HDEL",
        chabi_core::commands::hash::HDelCommand::new(store.clone())
    );
    insert!(
        "HLEN",
        chabi_core::commands::hash::HLenCommand::new(store.clone())
    );
    insert!(
        "HKEYS",
        chabi_core::commands::hash::HKeysCommand::new(store.clone())
    );
    insert!(
        "HVALS",
        chabi_core::commands::hash::HValsCommand::new(store.clone())
    );
    insert!(
        "HMGET",
        chabi_core::commands::hash::HMGetCommand::new(store.clone())
    );
    insert!(
        "HINCRBY",
        chabi_core::commands::hash::HIncrByCommand::new(store.clone())
    );
    insert!(
        "HINCRBYFLOAT",
        chabi_core::commands::hash::HIncrByFloatCommand::new(store.clone())
    );
    insert!(
        "HSETNX",
        chabi_core::commands::hash::HSetNxCommand::new(store.clone())
    );
    insert!(
        "HSTRLEN",
        chabi_core::commands::hash::HStrLenCommand::new(store.clone())
    );
    insert!(
        "HSCAN",
        chabi_core::commands::hash::HScanCommand::new(store.clone())
    );
    insert!(
        "HRANDFIELD",
        chabi_core::commands::hash::HRandFieldCommand::new(store.clone())
    );

    // --- Sorted set commands ---
    insert!(
        "ZADD",
        chabi_core::commands::sorted_set::ZAddCommand::new(store.clone())
    );
    insert!(
        "ZREM",
        chabi_core::commands::sorted_set::ZRemCommand::new(store.clone())
    );
    insert!(
        "ZSCORE",
        chabi_core::commands::sorted_set::ZScoreCommand::new(store.clone())
    );
    insert!(
        "ZCARD",
        chabi_core::commands::sorted_set::ZCardCommand::new(store.clone())
    );
    insert!(
        "ZCOUNT",
        chabi_core::commands::sorted_set::ZCountCommand::new(store.clone())
    );
    insert!(
        "ZRANGE",
        chabi_core::commands::sorted_set::ZRangeCommand::new(store.clone())
    );
    insert!(
        "ZREVRANGE",
        chabi_core::commands::sorted_set::ZRevRangeCommand::new(store.clone())
    );
    insert!(
        "ZRANGEBYSCORE",
        chabi_core::commands::sorted_set::ZRangeByScoreCommand::new(store.clone())
    );
    insert!(
        "ZREVRANGEBYSCORE",
        chabi_core::commands::sorted_set::ZRevRangeByScoreCommand::new(store.clone())
    );
    insert!(
        "ZRANK",
        chabi_core::commands::sorted_set::ZRankCommand::new(store.clone())
    );
    insert!(
        "ZREVRANK",
        chabi_core::commands::sorted_set::ZRevRankCommand::new(store.clone())
    );
    insert!(
        "ZINCRBY",
        chabi_core::commands::sorted_set::ZIncrByCommand::new(store.clone())
    );
    insert!(
        "ZPOPMIN",
        chabi_core::commands::sorted_set::ZPopMinCommand::new(store.clone())
    );
    insert!(
        "ZPOPMAX",
        chabi_core::commands::sorted_set::ZPopMaxCommand::new(store.clone())
    );
    insert!(
        "ZRANDMEMBER",
        chabi_core::commands::sorted_set::ZRandMemberCommand::new(store.clone())
    );
    insert!(
        "ZMSCORE",
        chabi_core::commands::sorted_set::ZMScoreCommand::new(store.clone())
    );
    insert!(
        "ZUNIONSTORE",
        chabi_core::commands::sorted_set::ZUnionStoreCommand::new(store.clone())
    );
    insert!(
        "ZINTERSTORE",
        chabi_core::commands::sorted_set::ZInterStoreCommand::new(store.clone())
    );
    insert!(
        "ZSCAN",
        chabi_core::commands::sorted_set::ZScanCommand::new(store.clone())
    );

    // --- Bitmap commands ---
    insert!(
        "SETBIT",
        chabi_core::commands::bitmap::SetBitCommand::new(store.clone())
    );
    insert!(
        "GETBIT",
        chabi_core::commands::bitmap::GetBitCommand::new(store.clone())
    );
    insert!(
        "BITCOUNT",
        chabi_core::commands::bitmap::BitCountCommand::new(store.clone())
    );
    insert!(
        "BITPOS",
        chabi_core::commands::bitmap::BitPosCommand::new(store.clone())
    );

    // --- HyperLogLog commands ---
    insert!(
        "PFADD",
        chabi_core::commands::hyperloglog::PfAddCommand::new(store.clone())
    );
    insert!(
        "PFCOUNT",
        chabi_core::commands::hyperloglog::PfCountCommand::new(store.clone())
    );
    insert!(
        "PFMERGE",
        chabi_core::commands::hyperloglog::PfMergeCommand::new(store.clone())
    );

    // --- Server commands (per-DB) ---
    insert!(
        "INFO",
        chabi_core::commands::server::InfoCommand::new(store.clone())
    );
    insert!("SAVE", chabi_core::commands::server::SaveCommand::new());
    insert!(
        "DBSIZE",
        chabi_core::commands::server::DbSizeCommand::new(store.clone())
    );
    insert!(
        "FLUSHDB",
        chabi_core::commands::server::FlushDbCommand::new(store.clone())
    );
    insert!("CONFIG", chabi_core::commands::server::ConfigCommand::new());
    insert!(
        "COMMAND",
        chabi_core::commands::server::CommandCommand::new()
    );
    insert!("TIME", chabi_core::commands::server::TimeCommand::new());
    insert!("BGSAVE", chabi_core::commands::server::BgSaveCommand::new());

    // --- PubSub commands ---
    insert!(
        "PUBLISH",
        chabi_core::commands::pubsub::PublishCommand::new(Arc::clone(pubsub))
    );
    insert!(
        "SUBSCRIBE",
        chabi_core::commands::pubsub::SubscribeCommand::new(Arc::clone(pubsub))
    );
    insert!(
        "UNSUBSCRIBE",
        chabi_core::commands::pubsub::UnsubscribeCommand::new(Arc::clone(pubsub))
    );
    insert!(
        "PUBSUB",
        chabi_core::commands::pubsub::PubSubCommand::new(Arc::clone(pubsub))
    );

    reg
}

fn ok() -> RespValue {
    RespValue::SimpleString("OK".to_string())
}

fn err(msg: impl Into<String>) -> RespValue {
    RespValue::Error(msg.into())
}

fn unknown_command(name: &str) -> RespValue {
    err(format!("ERR unknown command '{}'", name))
}

fn wrong_args(name: &str) -> RespValue {
    err(format!(
        "ERR wrong number of arguments for '{}' command",
        name.to_lowercase()
    ))
}

fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    a.len() == b.len() && a.iter().zip(b).fold(0u8, |acc, (x, y)| acc | (x ^ y)) == 0
}

fn subscription_reply(kind: &str, target: Option<Vec<u8>>, count: usize) -> RespValue {
    RespValue::Array(Some(vec![
        RespValue::BulkString(Some(kind.as_bytes().to_vec())),
        RespValue::BulkString(target),
        RespValue::Integer(count as i64),
    ]))
}

async fn write_replies<S>(sink: &mut S, replies: Vec<RespValue>) -> bool
where
    S: Sink<RespValue> + Unpin,
{
    for reply in replies {
        if sink.feed(reply).await.is_err() {
            return false;
        }
    }
    sink.flush().await.is_ok()
}

/// (connection id, flag set when a watched key changes)
type Watcher = (usize, Arc<AtomicBool>);

/// Keys watched by connections, so writes can invalidate their transactions.
#[derive(Default)]
struct Watches {
    keys: HashMap<(usize, Vec<u8>), Vec<Watcher>>,
}

impl Watches {
    fn add(&mut self, db: usize, key: Vec<u8>, conn_id: usize, dirty: &Arc<AtomicBool>) {
        let watchers = self.keys.entry((db, key)).or_default();
        if !watchers.iter().any(|(id, _)| *id == conn_id) {
            watchers.push((conn_id, Arc::clone(dirty)));
        }
    }

    fn remove(&mut self, conn_id: usize, watched: &[(usize, Vec<u8>)]) {
        for key in watched {
            if let Some(watchers) = self.keys.get_mut(key) {
                watchers.retain(|(id, _)| *id != conn_id);
                if watchers.is_empty() {
                    self.keys.remove(key);
                }
            }
        }
    }

    fn touch(&self, db: usize, key: &[u8]) {
        if self.keys.is_empty() {
            return;
        }
        if let Some(watchers) = self.keys.get(&(db, key.to_vec())) {
            for (_, dirty) in watchers {
                dirty.store(true, Ordering::Relaxed);
            }
        }
    }

    fn touch_db(&self, db: Option<usize>) {
        for ((watched_db, _), watchers) in &self.keys {
            if db.is_none_or(|d| d == *watched_db) {
                for (_, dirty) in watchers {
                    dirty.store(true, Ordering::Relaxed);
                }
            }
        }
    }
}

struct Conn {
    id: usize,
    db: usize,
    authenticated: bool,
    multi: Option<Vec<(String, Vec<RespValue>)>>,
    multi_failed: bool,
    watched: Vec<(usize, Vec<u8>)>,
    dirty: Arc<AtomicBool>,
    channels: HashSet<Vec<u8>>,
    patterns: HashSet<Vec<u8>>,
    subscriber: Subscriber,
}

impl Conn {
    fn subscriptions(&self) -> usize {
        self.channels.len() + self.patterns.len()
    }
}

fn select(conn: &mut Conn, args: &[RespValue]) -> RespValue {
    if args.len() != 1 {
        return wrong_args("select");
    }
    let idx = arg_bytes(&args[0])
        .and_then(|b| String::from_utf8(b).ok())
        .and_then(|s| s.parse::<usize>().ok());
    match idx {
        Some(idx) if idx < NUM_DBS => {
            conn.db = idx;
            ok()
        }
        _ => err("ERR DB index is out of range"),
    }
}

#[derive(Clone)]
pub struct RedisServer {
    databases: [DataStore; NUM_DBS],
    registries: [Registry; NUM_DBS],
    pubsub: SharedPubSub,
    /// Writes and transactions take this exclusively; reads share it.
    keyspace: Arc<RwLock<()>>,
    watches: Arc<Mutex<Watches>>,
    requirepass: Option<Arc<Vec<u8>>>,
    snapshot_dir: Arc<RwLock<Option<String>>>,
    total_connections_served: Arc<AtomicUsize>,
    total_commands_processed: Arc<AtomicUsize>,
    connected_clients: Arc<AtomicUsize>,
}

impl RedisServer {
    pub fn new() -> Self {
        let pubsub: SharedPubSub = Arc::new(std::sync::RwLock::new(PubSubRegistry::default()));
        let databases: [DataStore; NUM_DBS] = std::array::from_fn(|_| DataStore::new());
        let registries: [Registry; NUM_DBS] =
            std::array::from_fn(|i| Arc::new(build_command_registry(&databases[i], &pubsub)));

        RedisServer {
            databases,
            registries,
            pubsub,
            keyspace: Arc::new(RwLock::new(())),
            watches: Arc::new(Mutex::new(Watches::default())),
            requirepass: None,
            snapshot_dir: Arc::new(RwLock::new(None)),
            total_connections_served: Arc::new(AtomicUsize::new(0)),
            total_commands_processed: Arc::new(AtomicUsize::new(0)),
            connected_clients: Arc::new(AtomicUsize::new(0)),
        }
    }

    pub fn with_requirepass(mut self, password: Option<String>) -> Self {
        self.requirepass = password
            .filter(|p| !p.is_empty())
            .map(|p| Arc::new(p.into_bytes()));
        self
    }

    pub async fn set_snapshot_dir(&self, dir: String) {
        let mut g = self.snapshot_dir.write().await;
        *g = Some(dir);
    }

    fn db_file_path(dir: &str) -> PathBuf {
        Path::new(dir).join("chabi.kdb")
    }

    pub fn start_snapshot_task(&self, dir: String, interval: Duration) {
        let server = self.clone();
        tokio::spawn(async move {
            loop {
                sleep(interval).await;
                let snapshots = server.build_all_snapshots().await;
                if let Err(e) = Self::persist_snapshot_to_dir(&dir, snapshots).await {
                    tracing::error!("snapshot persist error: {}", e);
                } else {
                    tracing::debug!("snapshot saved to {}/chabi.kdb", dir);
                }
            }
        });
    }

    pub fn start_expiry_task(&self) {
        let server = self.clone();
        tokio::spawn(async move {
            loop {
                sleep(EXPIRE_CYCLE).await;
                let removed = server.expire_cycle().await;
                if removed > 0 {
                    tracing::debug!("expired {} keys", removed);
                }
            }
        });
    }

    /// Deletes keys whose TTL has passed, across all databases.
    pub async fn expire_cycle(&self) -> usize {
        let mut removed = 0;
        for (db, store) in self.databases.iter().enumerate() {
            loop {
                let batch = store.collect_expired(EXPIRE_BATCH).await;
                if batch.is_empty() {
                    break;
                }
                let _guard = self.keyspace.write().await;
                for key in &batch {
                    if store.expire_if_needed(key).await {
                        removed += 1;
                        self.watches.lock().unwrap().touch(db, key);
                    }
                }
                if batch.len() < EXPIRE_BATCH {
                    break;
                }
            }
        }
        removed
    }

    pub async fn prometheus_metrics(&self) -> String {
        let connected = self.connected_clients.load(Ordering::Relaxed);
        let total_conns = self.total_connections_served.load(Ordering::Relaxed);
        let total_cmds = self.total_commands_processed.load(Ordering::Relaxed);

        let mut string_count = 0;
        let mut list_count = 0;
        let mut set_count = 0;
        let mut hash_count = 0;
        let mut sorted_set_count = 0;
        let mut expiration_count = 0;

        for db in &self.databases {
            string_count += db.strings.read().await.len() + db.hll.read().await.len();
            list_count += db.lists.read().await.len();
            set_count += db.sets.read().await.len();
            hash_count += db.hashes.read().await.len();
            sorted_set_count += db.sorted_sets.read().await.len();
            expiration_count += db.expirations.read().await.len();
        }

        let pubsub_channels = self.pubsub.read().map(|r| r.num_channels()).unwrap_or(0);

        format!(
            "# HELP chabi_connected_clients Number of currently connected clients\n\
             # TYPE chabi_connected_clients gauge\n\
             chabi_connected_clients {}\n\
             # HELP chabi_total_connections_served Total connections served since start\n\
             # TYPE chabi_total_connections_served counter\n\
             chabi_total_connections_served {}\n\
             # HELP chabi_total_commands_processed Total commands processed since start\n\
             # TYPE chabi_total_commands_processed counter\n\
             chabi_total_commands_processed {}\n\
             # HELP chabi_keys Number of keys by data type\n\
             # TYPE chabi_keys gauge\n\
             chabi_keys{{type=\"string\"}} {}\n\
             chabi_keys{{type=\"list\"}} {}\n\
             chabi_keys{{type=\"set\"}} {}\n\
             chabi_keys{{type=\"hash\"}} {}\n\
             chabi_keys{{type=\"zset\"}} {}\n\
             # HELP chabi_expiring_keys Number of keys with TTL set\n\
             # TYPE chabi_expiring_keys gauge\n\
             chabi_expiring_keys {}\n\
             # HELP chabi_pubsub_channels Number of active pubsub channels\n\
             # TYPE chabi_pubsub_channels gauge\n\
             chabi_pubsub_channels {}\n",
            connected,
            total_conns,
            total_cmds,
            string_count,
            list_count,
            set_count,
            hash_count,
            sorted_set_count,
            expiration_count,
            pubsub_channels,
        )
    }

    /// Consistent snapshot of every non-empty database.
    pub async fn build_all_snapshots(&self) -> Vec<(usize, Snapshot)> {
        let _guard = self.keyspace.read().await;
        build_all_snapshots(&self.databases).await
    }

    pub async fn load_snapshot_from_dir(&self, dir: &str) -> Result<()> {
        let db_path = Self::db_file_path(dir);
        if tokio::fs::metadata(&db_path).await.is_err() {
            tracing::info!("snapshot database not found: {}", db_path.display());
            return Ok(());
        }

        let all_snapshots = tokio::task::spawn_blocking({
            let db_path = db_path.clone();
            move || -> std::result::Result<Vec<(usize, Snapshot)>, BoxedError> {
                let db = Database::open(db_path)?;
                let rtxn = db.begin_read()?;
                let mut results = Vec::new();
                for db_idx in 0..NUM_DBS {
                    let snapshot = read_snapshot_for_db(&rtxn, db_idx)?;
                    if !snapshot_is_empty(&snapshot) {
                        results.push((db_idx, snapshot));
                    }
                }
                Ok(results)
            }
        })
        .await
        .map_err(|e| -> BoxedError { Box::new(e) })??;

        for (db_idx, snapshot) in &all_snapshots {
            tracing::info!(
                "loaded snapshot for db{} from {}/chabi.kdb (strings={}, lists={}, sets={}, hashes={}, sorted_sets={}, hll={}, expirations={})",
                db_idx,
                dir,
                snapshot.strings.len(),
                snapshot.lists.len(),
                snapshot.sets.len(),
                snapshot.hashes.len(),
                snapshot.sorted_sets.len(),
                snapshot.hll.len(),
                snapshot.expirations_epoch_ms.len(),
            );
        }

        let _guard = self.keyspace.write().await;
        for (db_idx, snapshot) in all_snapshots {
            self.databases[db_idx].restore_from_snapshot(snapshot).await;
        }
        Ok(())
    }

    async fn persist_snapshot_to_dir(dir: &str, snapshots: Vec<(usize, Snapshot)>) -> Result<()> {
        let dir = dir.to_string();
        tokio::task::spawn_blocking(move || -> Result<()> {
            std::fs::create_dir_all(&dir)?;
            let final_db_path = Self::db_file_path(&dir);
            let tmp_db_path = final_db_path.with_extension("kdb.tmp");

            if tmp_db_path.exists() {
                let _ = std::fs::remove_file(&tmp_db_path);
            }

            {
                let db = Database::create(&tmp_db_path)?;
                let write_txn = db.begin_write()?;
                for (db_idx, snapshot) in &snapshots {
                    write_snapshot_for_db(&write_txn, *db_idx, snapshot)?;
                }
                write_txn.commit()?;
            }

            #[cfg(target_family = "windows")]
            let _ = std::fs::remove_file(&final_db_path);
            match std::fs::rename(&tmp_db_path, &final_db_path) {
                Ok(_) => {}
                Err(e) => {
                    std::fs::copy(&tmp_db_path, &final_db_path)
                        .map(|_| std::fs::remove_file(&tmp_db_path).ok())
                        .map_err(|copy_err| {
                            let msg = format!(
                                "snapshot rename/copy error: {} (rename_err: {})",
                                copy_err, e
                            );
                            std::io::Error::other(msg)
                        })?;
                }
            }
            Ok(())
        })
        .await
        .map_err(|e| -> Box<dyn std::error::Error + Send + Sync> { Box::new(e) })??;
        Ok(())
    }

    async fn ensure_snapshot_dir(&self) -> String {
        if let Some(dir) = self.snapshot_dir.read().await.clone() {
            return dir;
        }
        let tmp = std::env::temp_dir();
        let ts = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis();
        let dir = tmp.join(format!("chabi-{}", ts));
        let dir_str = dir.to_string_lossy().to_string();
        if let Err(e) = tokio::fs::create_dir_all(&dir).await {
            tracing::error!(
                "Failed to create temp snapshot directory {}: {}",
                dir.display(),
                e
            );
        } else {
            let mut g = self.snapshot_dir.write().await;
            *g = Some(dir_str.clone());
        }
        self.snapshot_dir
            .read()
            .await
            .clone()
            .unwrap_or_else(|| "".to_string())
    }

    async fn handle_connection(&self, stream: TcpStream) -> Result<()> {
        let _ = stream.set_nodelay(true);
        self.total_connections_served
            .fetch_add(1, Ordering::Relaxed);
        self.connected_clients.fetch_add(1, Ordering::Relaxed);

        let id = NEXT_CONN_ID.fetch_add(1, Ordering::Relaxed);
        let (tx, mut rx) = mpsc::channel(PUBSUB_QUEUE_LEN);
        let mut conn = Conn {
            id,
            db: 0,
            authenticated: self.requirepass.is_none(),
            multi: None,
            multi_failed: false,
            watched: Vec::new(),
            dirty: Arc::new(AtomicBool::new(false)),
            channels: HashSet::new(),
            patterns: HashSet::new(),
            subscriber: Subscriber {
                conn_id: id,
                sender: tx,
                overflowed: Arc::new(AtomicBool::new(false)),
            },
        };

        let (mut sink, mut frames) = Framed::new(stream, RespParser::new()).split();

        loop {
            if conn.subscriber.overflowed.load(Ordering::Relaxed) {
                tracing::warn!("closing client {}: pubsub output queue is full", id);
                break;
            }
            tokio::select! {
                frame = frames.next() => match frame {
                    Some(Ok(RespValue::Array(Some(items)))) => {
                        if items.is_empty() {
                            continue;
                        }
                        let (replies, close) = self.dispatch(&mut conn, items).await;
                        if !write_replies(&mut sink, replies).await || close {
                            break;
                        }
                    }
                    Some(Ok(_)) => {
                        let reply = err("ERR invalid request format");
                        if !write_replies(&mut sink, vec![reply]).await {
                            break;
                        }
                    }
                    Some(Err(e)) => {
                        tracing::debug!("protocol error from client {}: {}", id, e);
                        let reply = err(format!("ERR Protocol error: {}", e));
                        let _ = write_replies(&mut sink, vec![reply]).await;
                        break;
                    }
                    None => break,
                },
                Some(msg) = rx.recv() => {
                    if !write_replies(&mut sink, vec![msg.into_resp()]).await {
                        break;
                    }
                }
            }
        }

        self.connected_clients.fetch_sub(1, Ordering::Relaxed);
        self.pubsub.write().unwrap().remove_connection(id);
        self.watches.lock().unwrap().remove(id, &conn.watched);
        Ok(())
    }

    /// Runs one client command. Returns the replies and whether to close the connection.
    async fn dispatch(&self, conn: &mut Conn, mut items: Vec<RespValue>) -> (Vec<RespValue>, bool) {
        let name = match &items[0] {
            RespValue::BulkString(Some(bytes)) => String::from_utf8_lossy(bytes).to_uppercase(),
            _ => return (vec![err("ERR invalid command name")], false),
        };
        let args = items.split_off(1);
        self.total_commands_processed
            .fetch_add(1, Ordering::Relaxed);

        if !conn.authenticated && !matches!(name.as_str(), "AUTH" | "HELLO" | "QUIT" | "RESET") {
            return (vec![err("NOAUTH Authentication required.")], false);
        }

        if conn.subscriptions() > 0
            && !matches!(
                name.as_str(),
                "SUBSCRIBE"
                    | "UNSUBSCRIBE"
                    | "PSUBSCRIBE"
                    | "PUNSUBSCRIBE"
                    | "PING"
                    | "QUIT"
                    | "RESET"
            )
        {
            return (
                vec![err(format!(
                    "ERR Can't execute '{}': only (P)SUBSCRIBE / (P)UNSUBSCRIBE / PING / QUIT / RESET are allowed in this context",
                    name.to_lowercase()
                ))],
                false,
            );
        }

        if let Some(queue) = conn.multi.as_mut() {
            if !matches!(
                name.as_str(),
                "MULTI" | "EXEC" | "DISCARD" | "WATCH" | "QUIT" | "RESET"
            ) {
                if !self.is_known(&name) {
                    conn.multi_failed = true;
                    return (vec![unknown_command(&name)], false);
                }
                queue.push((name, args));
                return (vec![RespValue::SimpleString("QUEUED".to_string())], false);
            }
        }

        let reply = match name.as_str() {
            "QUIT" => return (vec![ok()], true),
            "RESET" => {
                self.reset(conn);
                RespValue::SimpleString("RESET".to_string())
            }
            "AUTH" => self.auth(conn, &args),
            "SELECT" => select(conn, &args),
            "MULTI" => {
                if conn.multi.is_some() {
                    err("ERR MULTI calls can not be nested")
                } else {
                    conn.multi = Some(Vec::new());
                    conn.multi_failed = false;
                    ok()
                }
            }
            "EXEC" => self.exec(conn).await,
            "DISCARD" => {
                if conn.multi.take().is_some() {
                    conn.multi_failed = false;
                    self.unwatch(conn);
                    ok()
                } else {
                    err("ERR DISCARD without MULTI")
                }
            }
            "WATCH" => {
                if conn.multi.is_some() {
                    err("ERR WATCH inside MULTI is not allowed")
                } else if args.is_empty() {
                    wrong_args("watch")
                } else {
                    let mut watches = self.watches.lock().unwrap();
                    for key in args.iter().filter_map(arg_bytes) {
                        watches.add(conn.db, key.clone(), conn.id, &conn.dirty);
                        conn.watched.push((conn.db, key));
                    }
                    ok()
                }
            }
            "UNWATCH" => {
                self.unwatch(conn);
                ok()
            }
            "SUBSCRIBE" | "PSUBSCRIBE" => return (self.subscribe(conn, &name, &args), false),
            "UNSUBSCRIBE" | "PUNSUBSCRIBE" => return (self.unsubscribe(conn, &name, &args), false),
            _ => self.run_command(conn.db, &name, args).await,
        };
        (vec![reply], false)
    }

    fn is_known(&self, name: &str) -> bool {
        self.registries[0].contains_key(name)
            || matches!(name, "SELECT" | "FLUSHALL" | "SAVE" | "UNWATCH")
    }

    fn auth(&self, conn: &mut Conn, args: &[RespValue]) -> RespValue {
        let (user, password) = match args {
            [password] => (None, password),
            [user, password] => (arg_bytes(user), password),
            _ => return wrong_args("auth"),
        };
        let Some(expected) = &self.requirepass else {
            return err("ERR AUTH <password> called without any password configured for the default user. Are you sure your configuration is correct?");
        };
        let user_ok = user.is_none_or(|u| u == b"default");
        match arg_bytes(password) {
            Some(p) if user_ok && constant_time_eq(&p, expected) => {
                conn.authenticated = true;
                ok()
            }
            _ => err("WRONGPASS invalid username-password pair or user is disabled."),
        }
    }

    fn unwatch(&self, conn: &mut Conn) {
        if !conn.watched.is_empty() {
            self.watches.lock().unwrap().remove(conn.id, &conn.watched);
            conn.watched.clear();
        }
        conn.dirty.store(false, Ordering::Relaxed);
    }

    fn reset(&self, conn: &mut Conn) {
        conn.multi = None;
        conn.multi_failed = false;
        self.unwatch(conn);
        conn.db = 0;
        self.pubsub.write().unwrap().remove_connection(conn.id);
        conn.channels.clear();
        conn.patterns.clear();
        conn.authenticated = self.requirepass.is_none();
    }

    fn subscribe(&self, conn: &mut Conn, name: &str, args: &[RespValue]) -> Vec<RespValue> {
        if args.is_empty() {
            return vec![wrong_args(name)];
        }
        let pattern = name == "PSUBSCRIBE";
        let kind = name.to_lowercase();
        let mut replies = Vec::with_capacity(args.len());
        for target in args.iter().filter_map(arg_bytes) {
            {
                let mut registry = self.pubsub.write().unwrap();
                if pattern {
                    registry.psubscribe(&target, &conn.subscriber);
                } else {
                    registry.subscribe(&target, &conn.subscriber);
                }
            }
            if pattern {
                conn.patterns.insert(target.clone());
            } else {
                conn.channels.insert(target.clone());
            }
            replies.push(subscription_reply(
                &kind,
                Some(target),
                conn.subscriptions(),
            ));
        }
        replies
    }

    fn unsubscribe(&self, conn: &mut Conn, name: &str, args: &[RespValue]) -> Vec<RespValue> {
        let pattern = name == "PUNSUBSCRIBE";
        let kind = name.to_lowercase();
        let targets: Vec<Vec<u8>> = if args.is_empty() {
            let current = if pattern {
                &conn.patterns
            } else {
                &conn.channels
            };
            current.iter().cloned().collect()
        } else {
            args.iter().filter_map(arg_bytes).collect()
        };
        if targets.is_empty() {
            return vec![subscription_reply(&kind, None, conn.subscriptions())];
        }
        let mut replies = Vec::with_capacity(targets.len());
        for target in targets {
            {
                let mut registry = self.pubsub.write().unwrap();
                if pattern {
                    registry.punsubscribe(&target, conn.id);
                } else {
                    registry.unsubscribe(&target, conn.id);
                }
            }
            if pattern {
                conn.patterns.remove(&target);
            } else {
                conn.channels.remove(&target);
            }
            replies.push(subscription_reply(
                &kind,
                Some(target),
                conn.subscriptions(),
            ));
        }
        replies
    }

    async fn exec(&self, conn: &mut Conn) -> RespValue {
        let Some(queued) = conn.multi.take() else {
            return err("ERR EXEC without MULTI");
        };
        if std::mem::take(&mut conn.multi_failed) {
            self.unwatch(conn);
            return err("EXECABORT Transaction discarded because of previous errors.");
        }

        let _guard = self.keyspace.write().await;
        let dirty = conn.dirty.load(Ordering::Relaxed);
        self.unwatch(conn);
        if dirty {
            return RespValue::Array(None);
        }

        let mut results = Vec::with_capacity(queued.len());
        for (name, args) in queued {
            let reply = match name.as_str() {
                "SELECT" => select(conn, &args),
                "FLUSHALL" => {
                    self.flush_all_unlocked().await;
                    ok()
                }
                "SAVE" => self.save(false).await,
                "BGSAVE" => self.bgsave(),
                "UNWATCH" => ok(),
                _ => {
                    self.run_unlocked(conn.db, &name, args, &command_spec(&name))
                        .await
                }
            };
            results.push(reply);
        }
        RespValue::Array(Some(results))
    }

    async fn run_command(&self, db: usize, name: &str, args: Vec<RespValue>) -> RespValue {
        match name {
            "FLUSHALL" => {
                let _guard = self.keyspace.write().await;
                self.flush_all_unlocked().await;
                ok()
            }
            "SAVE" => self.save(true).await,
            "BGSAVE" => self.bgsave(),
            _ => {
                let spec = command_spec(name);
                if spec.write {
                    let _guard = self.keyspace.write().await;
                    self.run_unlocked(db, name, args, &spec).await
                } else {
                    let _guard = self.keyspace.read().await;
                    self.run_unlocked(db, name, args, &spec).await
                }
            }
        }
    }

    /// Executes a registry command. The caller holds the keyspace lock.
    async fn run_unlocked(
        &self,
        db: usize,
        name: &str,
        args: Vec<RespValue>,
        spec: &CommandSpec,
    ) -> RespValue {
        let Some(handler) = self.registries[db].get(name) else {
            return unknown_command(name);
        };
        let store = &self.databases[db];

        let keys = spec.keys.keys(&args);
        let expired = store.expire_many(&keys).await;
        if !expired.is_empty() {
            let watches = self.watches.lock().unwrap();
            for key in &expired {
                watches.touch(db, key);
            }
        }

        if let Some(ty) = spec.ty {
            for key in spec.checked.keys(&args) {
                if matches!(store.key_type(&key).await, Some(actual) if actual != ty) {
                    return err(WRONGTYPE);
                }
            }
        }

        let dest = spec.dest.and_then(|i| args.get(i)).and_then(arg_bytes);
        let reply = match handler.execute(args).await {
            Ok(reply) => reply,
            Err(e) => err(format!("ERR {}", e)),
        };

        if spec.write && !matches!(reply, RespValue::Error(_)) {
            if let (Some(dest), Some(ty)) = (&dest, spec.ty) {
                store.remove_except(dest, ty).await;
                store.expirations.write().await.remove(dest);
            }
            let watches = self.watches.lock().unwrap();
            if name == "FLUSHDB" {
                watches.touch_db(Some(db));
            } else {
                for key in &keys {
                    watches.touch(db, key);
                }
            }
        }
        reply
    }

    async fn flush_all_unlocked(&self) {
        for db in &self.databases {
            db.flush().await;
        }
        self.watches.lock().unwrap().touch_db(None);
    }

    async fn save(&self, lock: bool) -> RespValue {
        let snapshots = if lock {
            self.build_all_snapshots().await
        } else {
            build_all_snapshots(&self.databases).await
        };
        let dir = self.ensure_snapshot_dir().await;
        match Self::persist_snapshot_to_dir(&dir, snapshots).await {
            Ok(_) => ok(),
            Err(e) => err(format!("ERR snapshot failed: {}", e)),
        }
    }

    fn bgsave(&self) -> RespValue {
        let server = self.clone();
        tokio::spawn(async move {
            if let RespValue::Error(e) = server.save(true).await {
                tracing::error!("background save failed: {}", e);
            }
        });
        RespValue::SimpleString("Background saving started".to_string())
    }

    pub async fn run_server(&self, addr: SocketAddr) -> Result<()> {
        let listener = TcpListener::bind(addr).await?;
        tracing::info!("Redis server listening on {}", addr);

        loop {
            let (socket, addr) = listener.accept().await?;
            tracing::debug!("New connection from {}", addr);
            let server = self.clone();
            tokio::spawn(async move {
                if let Err(e) = server.handle_connection(socket).await {
                    tracing::error!("Error handling connection from {}: {}", addr, e);
                }
            });
        }
    }
}

impl Default for RedisServer {
    fn default() -> Self {
        Self::new()
    }
}

/// Build snapshots for all non-empty databases.
async fn build_all_snapshots(databases: &[DataStore]) -> Vec<(usize, Snapshot)> {
    let mut snapshots = Vec::new();
    for (i, db) in databases.iter().enumerate() {
        let snapshot = db.build_snapshot().await;
        if !snapshot_is_empty(&snapshot) {
            snapshots.push((i, snapshot));
        }
    }
    snapshots
}

fn snapshot_is_empty(s: &Snapshot) -> bool {
    s.strings.is_empty()
        && s.lists.is_empty()
        && s.sets.is_empty()
        && s.hashes.is_empty()
        && s.sorted_sets.is_empty()
        && s.hll.is_empty()
        && s.expirations_epoch_ms.is_empty()
}

/// Table name in the current (byte-keyed) format.
fn table_name(db_idx: usize, base: &str) -> String {
    if db_idx == 0 {
        format!("v2_{}", base)
    } else {
        format!("v2_db{}_{}", db_idx, base)
    }
}

/// Table name used by older versions, which keyed tables by UTF-8 strings.
fn legacy_table_name(db_idx: usize, base: &str) -> String {
    if db_idx == 0 {
        base.to_string()
    } else {
        format!("db{}_{}", db_idx, base)
    }
}

fn encode<T: serde::Serialize>(value: &T) -> Result<Vec<u8>> {
    Ok(bincode::serde::encode_to_vec(
        value,
        bincode::config::standard(),
    )?)
}

fn decode<T: DeserializeOwned>(bytes: &[u8]) -> Result<T> {
    Ok(bincode::serde::decode_from_slice(bytes, bincode::config::standard())?.0)
}

fn write_table<'a>(
    write_txn: &redb::WriteTransaction,
    name: &str,
    rows: impl Iterator<Item = (&'a [u8], Vec<u8>)>,
) -> Result<()> {
    let tdef: TableDefinition<&[u8], &[u8]> = TableDefinition::new(name);
    let mut table = write_txn.open_table(tdef)?;
    for (k, v) in rows {
        table.insert(k, v.as_slice())?;
    }
    Ok(())
}

/// Write a single DB's snapshot into the given redb write transaction.
fn write_snapshot_for_db(
    write_txn: &redb::WriteTransaction,
    db_idx: usize,
    snapshot: &Snapshot,
) -> Result<()> {
    write_table(
        write_txn,
        &table_name(db_idx, "strings"),
        snapshot
            .strings
            .iter()
            .map(|(k, v)| (k.as_slice(), v.clone())),
    )?;
    write_table(
        write_txn,
        &table_name(db_idx, "hll"),
        snapshot.hll.iter().map(|(k, v)| (k.as_slice(), v.clone())),
    )?;

    let mut encoded = Vec::new();
    for (k, v) in &snapshot.lists {
        encoded.push((k.as_slice(), encode(v)?));
    }
    write_table(write_txn, &table_name(db_idx, "lists"), encoded.into_iter())?;

    let mut encoded = Vec::new();
    for (k, v) in &snapshot.sets {
        encoded.push((k.as_slice(), encode(v)?));
    }
    write_table(write_txn, &table_name(db_idx, "sets"), encoded.into_iter())?;

    let mut encoded = Vec::new();
    for (k, v) in &snapshot.hashes {
        encoded.push((k.as_slice(), encode(v)?));
    }
    write_table(
        write_txn,
        &table_name(db_idx, "hashes"),
        encoded.into_iter(),
    )?;

    let mut encoded = Vec::new();
    for (k, v) in &snapshot.sorted_sets {
        encoded.push((k.as_slice(), encode(v)?));
    }
    write_table(
        write_txn,
        &table_name(db_idx, "sorted_sets"),
        encoded.into_iter(),
    )?;

    let tname = table_name(db_idx, "expirations_ms");
    let tdef: TableDefinition<&[u8], u64> = TableDefinition::new(&tname);
    let mut table = write_txn.open_table(tdef)?;
    for (k, ts) in &snapshot.expirations_epoch_ms {
        table.insert(k.as_slice(), *ts)?;
    }
    Ok(())
}

type Rows<V> = Option<Vec<(Vec<u8>, V)>>;

fn read_rows(rtxn: &ReadTransaction, name: &str, legacy: bool) -> Result<Rows<Vec<u8>>> {
    let mut rows = Vec::new();
    if legacy {
        let tdef: TableDefinition<&str, &[u8]> = TableDefinition::new(name);
        let table = match rtxn.open_table(tdef) {
            Ok(t) => t,
            Err(TableError::TableDoesNotExist(_)) => return Ok(None),
            Err(e) => return Err(e.into()),
        };
        for item in table.iter()? {
            let (k, v) = item?;
            rows.push((k.value().as_bytes().to_vec(), v.value().to_vec()));
        }
    } else {
        let tdef: TableDefinition<&[u8], &[u8]> = TableDefinition::new(name);
        let table = match rtxn.open_table(tdef) {
            Ok(t) => t,
            Err(TableError::TableDoesNotExist(_)) => return Ok(None),
            Err(e) => return Err(e.into()),
        };
        for item in table.iter()? {
            let (k, v) = item?;
            rows.push((k.value().to_vec(), v.value().to_vec()));
        }
    }
    Ok(Some(rows))
}

fn read_expirations(rtxn: &ReadTransaction, db_idx: usize, legacy: bool) -> Result<Rows<u64>> {
    let mut rows = Vec::new();
    if legacy {
        let tname = legacy_table_name(db_idx, "expirations");
        let tdef: TableDefinition<&str, u64> = TableDefinition::new(&tname);
        let table = match rtxn.open_table(tdef) {
            Ok(t) => t,
            Err(TableError::TableDoesNotExist(_)) => return Ok(None),
            Err(e) => return Err(e.into()),
        };
        for item in table.iter()? {
            let (k, v) = item?;
            rows.push((
                k.value().as_bytes().to_vec(),
                v.value().saturating_mul(1000),
            ));
        }
    } else {
        let tname = table_name(db_idx, "expirations_ms");
        let tdef: TableDefinition<&[u8], u64> = TableDefinition::new(&tname);
        let table = match rtxn.open_table(tdef) {
            Ok(t) => t,
            Err(TableError::TableDoesNotExist(_)) => return Ok(None),
            Err(e) => return Err(e.into()),
        };
        for item in table.iter()? {
            let (k, v) = item?;
            rows.push((k.value().to_vec(), v.value()));
        }
    }
    Ok(Some(rows))
}

fn read_format(rtxn: &ReadTransaction, db_idx: usize, legacy: bool) -> Result<Option<Snapshot>> {
    let name = |base: &str| {
        if legacy {
            legacy_table_name(db_idx, base)
        } else {
            table_name(db_idx, base)
        }
    };
    let mut snapshot = Snapshot::default();
    let mut found = false;

    if let Some(rows) = read_rows(rtxn, &name("strings"), legacy)? {
        found = true;
        snapshot.strings = rows.into_iter().collect();
    }
    if let Some(rows) = read_rows(rtxn, &name("hll"), legacy)? {
        found = true;
        snapshot.hll = rows.into_iter().collect();
    }
    if let Some(rows) = read_rows(rtxn, &name("lists"), legacy)? {
        found = true;
        for (k, v) in rows {
            snapshot.lists.insert(k, decode(&v)?);
        }
    }
    if let Some(rows) = read_rows(rtxn, &name("sets"), legacy)? {
        found = true;
        for (k, v) in rows {
            snapshot.sets.insert(k, decode(&v)?);
        }
    }
    if let Some(rows) = read_rows(rtxn, &name("hashes"), legacy)? {
        found = true;
        for (k, v) in rows {
            snapshot.hashes.insert(k, decode(&v)?);
        }
    }
    if let Some(rows) = read_rows(rtxn, &name("sorted_sets"), legacy)? {
        found = true;
        for (k, v) in rows {
            snapshot.sorted_sets.insert(k, decode::<SortedSet>(&v)?);
        }
    }
    if let Some(rows) = read_expirations(rtxn, db_idx, legacy)? {
        found = true;
        snapshot.expirations_epoch_ms = rows.into_iter().collect();
    }
    Ok(found.then_some(snapshot))
}

/// Read a single DB's snapshot, falling back to the older string-keyed tables.
fn read_snapshot_for_db(rtxn: &ReadTransaction, db_idx: usize) -> Result<Snapshot> {
    if let Some(snapshot) = read_format(rtxn, db_idx, false)? {
        return Ok(snapshot);
    }
    Ok(read_format(rtxn, db_idx, true)?.unwrap_or_default())
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    /// Start a test server on a random port, returns the server and the bound address.
    async fn start_test_server() -> (Arc<RedisServer>, SocketAddr) {
        let server = Arc::new(RedisServer::new());
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let server_clone = Arc::clone(&server);
        tokio::spawn(async move {
            while let Ok((socket, _)) = listener.accept().await {
                let srv = server_clone.clone();
                tokio::spawn(async move {
                    let _ = srv.handle_connection(socket).await;
                });
            }
        });

        // Give server a moment to be ready
        tokio::time::sleep(Duration::from_millis(20)).await;
        (server, addr)
    }

    /// Build RESP array from string parts
    fn build_command(parts: &[&str]) -> Vec<u8> {
        let mut cmd = format!("*{}\r\n", parts.len());
        for p in parts {
            cmd.push_str(&format!("${}\r\n{}\r\n", p.len(), p));
        }
        cmd.into_bytes()
    }

    /// Send a RESP command and read the response using async IO.
    async fn send_command(stream: &mut TcpStream, parts: &[&str]) -> String {
        let cmd = build_command(parts);
        stream.write_all(&cmd).await.unwrap();
        stream.flush().await.unwrap();

        let mut buf = vec![0u8; 4096];
        let n = tokio::time::timeout(Duration::from_secs(5), stream.read(&mut buf))
            .await
            .unwrap_or(Ok(0))
            .unwrap_or(0);
        String::from_utf8_lossy(&buf[..n]).to_string()
    }

    /// Connect to a test server.
    async fn connect(addr: SocketAddr) -> TcpStream {
        TcpStream::connect(addr).await.unwrap()
    }

    #[tokio::test]
    async fn test_ping_pong() {
        let (_server, addr) = start_test_server().await;
        let mut stream = connect(addr).await;
        let resp = send_command(&mut stream, &["PING"]).await;
        assert!(resp.contains("PONG"));
    }

    #[tokio::test]
    async fn test_set_get() {
        let (_server, addr) = start_test_server().await;
        let mut stream = connect(addr).await;
        let resp = send_command(&mut stream, &["SET", "mykey", "myvalue"]).await;
        assert!(resp.contains("OK"));

        let resp = send_command(&mut stream, &["GET", "mykey"]).await;
        assert!(resp.contains("myvalue"));
    }

    #[tokio::test]
    async fn test_unknown_command() {
        let (_server, addr) = start_test_server().await;
        let mut stream = connect(addr).await;
        let resp = send_command(&mut stream, &["FOOBAR"]).await;
        assert!(resp.contains("ERR"));
    }

    #[tokio::test]
    async fn test_multi_exec() {
        let (_server, addr) = start_test_server().await;
        let mut stream = connect(addr).await;
        let resp = send_command(&mut stream, &["MULTI"]).await;
        assert!(resp.contains("OK"));

        let resp = send_command(&mut stream, &["SET", "txkey", "txval"]).await;
        assert!(resp.contains("QUEUED"));

        let resp = send_command(&mut stream, &["GET", "txkey"]).await;
        assert!(resp.contains("QUEUED"));

        let resp = send_command(&mut stream, &["EXEC"]).await;
        assert!(resp.contains("OK"));
        assert!(resp.contains("txval"));
    }

    #[tokio::test]
    async fn test_multi_nested_error() {
        let (_server, addr) = start_test_server().await;
        let mut stream = connect(addr).await;
        let _ = send_command(&mut stream, &["MULTI"]).await;
        let resp = send_command(&mut stream, &["MULTI"]).await;
        assert!(resp.contains("ERR"));
    }

    #[tokio::test]
    async fn test_exec_without_multi() {
        let (_server, addr) = start_test_server().await;
        let mut stream = connect(addr).await;
        let resp = send_command(&mut stream, &["EXEC"]).await;
        assert!(resp.contains("ERR"));
    }

    #[tokio::test]
    async fn test_discard() {
        let (_server, addr) = start_test_server().await;
        let mut stream = connect(addr).await;
        let _ = send_command(&mut stream, &["MULTI"]).await;
        let resp = send_command(&mut stream, &["SET", "k", "v"]).await;
        assert!(resp.contains("QUEUED"));
        let resp = send_command(&mut stream, &["DISCARD"]).await;
        assert!(resp.contains("OK"));
    }

    #[tokio::test]
    async fn test_discard_without_multi() {
        let (_server, addr) = start_test_server().await;
        let mut stream = connect(addr).await;
        let resp = send_command(&mut stream, &["DISCARD"]).await;
        assert!(resp.contains("ERR"));
    }

    #[tokio::test]
    async fn test_watch_unwatch() {
        let (_server, addr) = start_test_server().await;
        let mut stream = connect(addr).await;
        let resp = send_command(&mut stream, &["WATCH", "mykey"]).await;
        assert!(resp.contains("OK"));

        let resp = send_command(&mut stream, &["UNWATCH"]).await;
        assert!(resp.contains("OK"));
    }

    #[tokio::test]
    async fn test_watch_inside_multi() {
        let (_server, addr) = start_test_server().await;
        let mut stream = connect(addr).await;
        let _ = send_command(&mut stream, &["MULTI"]).await;
        let resp = send_command(&mut stream, &["WATCH", "mykey"]).await;
        assert!(resp.contains("ERR"));
    }

    #[tokio::test]
    async fn test_quit() {
        let (_server, addr) = start_test_server().await;
        let mut stream = connect(addr).await;
        let resp = send_command(&mut stream, &["QUIT"]).await;
        assert!(resp.contains("OK"));
    }

    #[tokio::test]
    async fn test_save_command() {
        let (_server, addr) = start_test_server().await;
        let mut stream = connect(addr).await;
        let resp = send_command(&mut stream, &["SAVE"]).await;
        assert!(resp.contains("OK"));
    }

    #[tokio::test]
    async fn test_subscribe_publish() {
        let (_server, addr) = start_test_server().await;

        // Subscriber connection
        let mut sub_stream = connect(addr).await;
        let resp = send_command(&mut sub_stream, &["SUBSCRIBE", "chan1"]).await;
        assert!(resp.contains("subscribe"));

        // Publisher connection
        let mut pub_stream = connect(addr).await;
        let resp = send_command(&mut pub_stream, &["PUBLISH", "chan1", "hello"]).await;
        assert!(resp.contains(":1"));

        // Read message on subscriber
        let mut buf = vec![0u8; 4096];
        let n = tokio::time::timeout(Duration::from_secs(2), sub_stream.read(&mut buf))
            .await
            .unwrap_or(Ok(0))
            .unwrap_or(0);
        if n > 0 {
            let msg = String::from_utf8_lossy(&buf[..n]);
            assert!(msg.contains("message") || msg.contains("hello"));
        }
    }

    #[tokio::test]
    async fn test_unsubscribe() {
        let (_server, addr) = start_test_server().await;
        let mut stream = connect(addr).await;
        let _ = send_command(&mut stream, &["SUBSCRIBE", "chan1"]).await;
        let resp = send_command(&mut stream, &["UNSUBSCRIBE", "chan1"]).await;
        assert!(resp.contains("unsubscribe"));
    }

    #[tokio::test]
    async fn test_psubscribe_punsubscribe() {
        let (_server, addr) = start_test_server().await;
        let mut stream = connect(addr).await;
        let resp = send_command(&mut stream, &["PSUBSCRIBE", "chan*"]).await;
        assert!(resp.contains("psubscribe"));

        let resp = send_command(&mut stream, &["PUNSUBSCRIBE", "chan*"]).await;
        assert!(resp.contains("punsubscribe"));
    }

    #[tokio::test]
    async fn test_prometheus_metrics() {
        let server = RedisServer::new();
        let metrics = server.prometheus_metrics().await;
        assert!(metrics.contains("chabi_connected_clients"));
        assert!(metrics.contains("chabi_total_connections_served"));
        assert!(metrics.contains("chabi_total_commands_processed"));
        assert!(metrics.contains("chabi_keys"));
        assert!(metrics.contains("chabi_expiring_keys"));
        assert!(metrics.contains("chabi_pubsub_channels"));
    }

    #[tokio::test]
    async fn test_command_registry_completeness() {
        let server = RedisServer::new();
        let registry = &server.registries[0];
        for cmd in &[
            "PING",
            "SET",
            "GET",
            "DEL",
            "EXISTS",
            "LPUSH",
            "RPUSH",
            "SADD",
            "HSET",
            "HGET",
            "ZADD",
            "INFO",
            "DBSIZE",
            "FLUSHDB",
            "SUBSCRIBE",
            "PUBLISH",
        ] {
            assert!(
                registry.contains_key(*cmd),
                "Command {} not found in registry",
                cmd
            );
        }
    }

    #[tokio::test]
    async fn test_snapshot_persist_and_load() {
        let dir = tempfile::tempdir().unwrap();
        let dir_path = dir.path().to_str().unwrap().to_string();

        let server = RedisServer::new();
        server.databases[0]
            .strings
            .write()
            .await
            .insert("k1".into(), "v1".into());
        server.databases[0]
            .lists
            .write()
            .await
            .insert("l1".into(), vec!["a".into(), "b".into()].into());
        server.databases[0].sets.write().await.insert(
            "s1".into(),
            std::collections::HashSet::from([b"x".to_vec()]),
        );

        let snapshots = server.build_all_snapshots().await;
        RedisServer::persist_snapshot_to_dir(&dir_path, snapshots)
            .await
            .unwrap();

        let server2 = RedisServer::new();
        server2.load_snapshot_from_dir(&dir_path).await.unwrap();

        assert_eq!(
            server2.databases[0]
                .strings
                .read()
                .await
                .get(b"k1".as_slice())
                .unwrap(),
            b"v1"
        );
        assert_eq!(
            server2.databases[0]
                .lists
                .read()
                .await
                .get(b"l1".as_slice())
                .unwrap(),
            &vec![b"a".to_vec(), b"b".to_vec()]
        );
        assert!(server2.databases[0]
            .sets
            .read()
            .await
            .get(b"s1".as_slice())
            .unwrap()
            .contains(b"x".as_slice()));
    }

    #[tokio::test]
    async fn test_load_snapshot_missing_file() {
        let dir = tempfile::tempdir().unwrap();
        let dir_path = dir.path().to_str().unwrap().to_string();

        let server = RedisServer::new();
        server.load_snapshot_from_dir(&dir_path).await.unwrap();
    }

    #[tokio::test]
    async fn test_set_snapshot_dir() {
        let server = RedisServer::new();
        server.set_snapshot_dir("/tmp/test-snap".to_string()).await;
        let dir = server.snapshot_dir.read().await;
        assert_eq!(dir.as_deref(), Some("/tmp/test-snap"));
    }

    #[tokio::test]
    async fn test_ensure_snapshot_dir_with_config() {
        let server = RedisServer::new();
        server
            .set_snapshot_dir("/tmp/configured-dir".to_string())
            .await;
        let dir = server.ensure_snapshot_dir().await;
        assert_eq!(dir, "/tmp/configured-dir");
    }

    #[tokio::test]
    async fn test_ensure_snapshot_dir_without_config() {
        let server = RedisServer::new();
        let dir = server.ensure_snapshot_dir().await;
        assert!(!dir.is_empty());
        assert!(dir.contains("chabi-"));
    }

    #[tokio::test]
    async fn test_clone_shares_state() {
        let server = RedisServer::new();
        server.databases[0]
            .strings
            .write()
            .await
            .insert("k".into(), "v".into());
        let cloned = server.clone();
        assert_eq!(
            cloned.databases[0]
                .strings
                .read()
                .await
                .get(b"k".as_slice())
                .unwrap(),
            b"v"
        );
    }

    #[tokio::test]
    async fn test_build_snapshot() {
        let server = RedisServer::new();
        server.databases[0]
            .strings
            .write()
            .await
            .insert("foo".into(), "bar".into());
        let snaps = server.build_all_snapshots().await;
        assert_eq!(snaps.len(), 1);
        assert_eq!(snaps[0].0, 0);
        assert_eq!(snaps[0].1.strings.get(b"foo".as_slice()).unwrap(), b"bar");
    }

    #[tokio::test]
    async fn test_invalid_request_format() {
        let (_server, addr) = start_test_server().await;
        let mut stream = connect(addr).await;

        // Send a simple string instead of an array
        stream.write_all(b"+PING\r\n").await.unwrap();
        stream.flush().await.unwrap();

        let mut buf = vec![0u8; 4096];
        let n = tokio::time::timeout(Duration::from_secs(2), stream.read(&mut buf))
            .await
            .unwrap_or(Ok(0))
            .unwrap_or(0);
        if n > 0 {
            let resp = String::from_utf8_lossy(&buf[..n]);
            assert!(resp.contains("ERR"));
        }
    }

    #[tokio::test]
    async fn test_echo_command_via_tcp() {
        let (_server, addr) = start_test_server().await;
        let mut stream = connect(addr).await;
        let resp = send_command(&mut stream, &["ECHO", "hello"]).await;
        assert!(resp.contains("hello"));
    }

    #[tokio::test]
    async fn test_info_command_via_tcp() {
        let (_server, addr) = start_test_server().await;
        let mut stream = connect(addr).await;
        let resp = send_command(&mut stream, &["INFO"]).await;
        assert!(resp.contains("redis_version"));
    }

    #[tokio::test]
    async fn test_dbsize_command_via_tcp() {
        let (_server, addr) = start_test_server().await;
        let mut stream = connect(addr).await;
        let resp = send_command(&mut stream, &["DBSIZE"]).await;
        assert!(resp.contains(":"));
    }

    #[tokio::test]
    async fn test_snapshot_with_hashes_and_sorted_sets() {
        let dir = tempfile::tempdir().unwrap();
        let dir_path = dir.path().to_str().unwrap().to_string();

        let server = RedisServer::new();
        server.databases[0].hashes.write().await.insert(
            "h1".into(),
            HashMap::from([(b"field1".to_vec(), b"val1".to_vec())]),
        );
        let mut zset = SortedSet::new();
        zset.insert(b"member1".to_vec(), 1.0);
        server.databases[0]
            .sorted_sets
            .write()
            .await
            .insert("z1".into(), zset);

        let snapshots = server.build_all_snapshots().await;
        RedisServer::persist_snapshot_to_dir(&dir_path, snapshots)
            .await
            .unwrap();

        let server2 = RedisServer::new();
        server2.load_snapshot_from_dir(&dir_path).await.unwrap();

        assert_eq!(
            server2.databases[0]
                .hashes
                .read()
                .await
                .get(b"h1".as_slice())
                .unwrap()
                .get(b"field1".as_slice())
                .unwrap(),
            b"val1"
        );
        assert!(server2.databases[0]
            .sorted_sets
            .read()
            .await
            .contains_key(b"z1".as_slice()));
    }

    #[tokio::test]
    async fn test_snapshot_with_expirations() {
        let dir = tempfile::tempdir().unwrap();
        let dir_path = dir.path().to_str().unwrap().to_string();

        let server = RedisServer::new();
        server.databases[0]
            .strings
            .write()
            .await
            .insert("k1".into(), "v1".into());
        server.databases[0].expirations.write().await.insert(
            "k1".into(),
            std::time::Instant::now() + Duration::from_secs(3600),
        );

        let snapshots = server.build_all_snapshots().await;
        RedisServer::persist_snapshot_to_dir(&dir_path, snapshots)
            .await
            .unwrap();

        let server2 = RedisServer::new();
        server2.load_snapshot_from_dir(&dir_path).await.unwrap();

        assert!(server2.databases[0]
            .expirations
            .read()
            .await
            .contains_key(b"k1".as_slice()));
    }

    #[tokio::test]
    async fn test_unsubscribe_all_channels() {
        let (_server, addr) = start_test_server().await;
        let mut stream = connect(addr).await;
        // Subscribe to one channel only to simplify
        let resp = send_command(&mut stream, &["SUBSCRIBE", "c1"]).await;
        assert!(resp.contains("subscribe"));
        let resp = send_command(&mut stream, &["UNSUBSCRIBE"]).await;
        assert!(resp.contains("unsubscribe"));
    }

    #[tokio::test]
    async fn test_punsubscribe_all() {
        let (_server, addr) = start_test_server().await;
        let mut stream = connect(addr).await;
        // Subscribe to one pattern only to simplify
        let resp = send_command(&mut stream, &["PSUBSCRIBE", "c*"]).await;
        assert!(resp.contains("psubscribe"));
        let resp = send_command(&mut stream, &["PUNSUBSCRIBE"]).await;
        assert!(resp.contains("punsubscribe"));
    }

    // --- Multi-database tests ---

    #[tokio::test]
    async fn test_select_db_isolation() {
        let (_server, addr) = start_test_server().await;
        let mut stream = connect(addr).await;

        // SET in DB 0
        let resp = send_command(&mut stream, &["SET", "foo", "bar"]).await;
        assert!(resp.contains("OK"));

        // SELECT 1
        let resp = send_command(&mut stream, &["SELECT", "1"]).await;
        assert!(resp.contains("OK"));

        // GET in DB 1 returns nil
        let resp = send_command(&mut stream, &["GET", "foo"]).await;
        assert!(resp.contains("$-1"), "Expected nil but got: {}", resp);

        // SET in DB 1
        let resp = send_command(&mut stream, &["SET", "foo", "baz"]).await;
        assert!(resp.contains("OK"));

        // SELECT 0, GET returns original
        let resp = send_command(&mut stream, &["SELECT", "0"]).await;
        assert!(resp.contains("OK"));
        let resp = send_command(&mut stream, &["GET", "foo"]).await;
        assert!(resp.contains("bar"), "Expected 'bar' but got: {}", resp);
    }

    #[tokio::test]
    async fn test_flushdb_current_only() {
        let (_server, addr) = start_test_server().await;
        let mut stream = connect(addr).await;

        // SET in DB 0
        let resp = send_command(&mut stream, &["SET", "key0", "val0"]).await;
        assert!(resp.contains("OK"));

        // SELECT 1, SET in DB 1
        let resp = send_command(&mut stream, &["SELECT", "1"]).await;
        assert!(resp.contains("OK"));
        let resp = send_command(&mut stream, &["SET", "key1", "val1"]).await;
        assert!(resp.contains("OK"));

        // FLUSHDB only clears DB 1
        let resp = send_command(&mut stream, &["FLUSHDB"]).await;
        assert!(resp.contains("OK"));
        let resp = send_command(&mut stream, &["GET", "key1"]).await;
        assert!(resp.contains("$-1"), "Expected nil but got: {}", resp);

        // DB 0 still has its key
        let resp = send_command(&mut stream, &["SELECT", "0"]).await;
        assert!(resp.contains("OK"));
        let resp = send_command(&mut stream, &["GET", "key0"]).await;
        assert!(resp.contains("val0"), "Expected 'val0' but got: {}", resp);
    }

    #[tokio::test]
    async fn test_flushall_clears_all() {
        let (_server, addr) = start_test_server().await;
        let mut stream = connect(addr).await;

        // SET in DB 0
        let resp = send_command(&mut stream, &["SET", "key0", "val0"]).await;
        assert!(resp.contains("OK"));

        // SELECT 1, SET in DB 1
        let resp = send_command(&mut stream, &["SELECT", "1"]).await;
        assert!(resp.contains("OK"));
        let resp = send_command(&mut stream, &["SET", "key1", "val1"]).await;
        assert!(resp.contains("OK"));

        // FLUSHALL clears everything
        let resp = send_command(&mut stream, &["FLUSHALL"]).await;
        assert!(resp.contains("OK"));

        // DB 1 empty
        let resp = send_command(&mut stream, &["GET", "key1"]).await;
        assert!(resp.contains("$-1"), "Expected nil but got: {}", resp);

        // DB 0 also empty
        let resp = send_command(&mut stream, &["SELECT", "0"]).await;
        assert!(resp.contains("OK"));
        let resp = send_command(&mut stream, &["GET", "key0"]).await;
        assert!(resp.contains("$-1"), "Expected nil but got: {}", resp);
    }

    #[tokio::test]
    async fn test_dbsize_per_db() {
        let (_server, addr) = start_test_server().await;
        let mut stream = connect(addr).await;

        // SET two keys in DB 0
        let _ = send_command(&mut stream, &["SET", "a", "1"]).await;
        let _ = send_command(&mut stream, &["SET", "b", "2"]).await;
        let resp = send_command(&mut stream, &["DBSIZE"]).await;
        assert!(resp.contains(":2"), "Expected :2 but got: {}", resp);

        // SELECT 1, DBSIZE should be 0
        let _ = send_command(&mut stream, &["SELECT", "1"]).await;
        let resp = send_command(&mut stream, &["DBSIZE"]).await;
        assert!(resp.contains(":0"), "Expected :0 but got: {}", resp);
    }

    #[tokio::test]
    async fn test_select_out_of_range() {
        let (_server, addr) = start_test_server().await;
        let mut stream = connect(addr).await;
        let resp = send_command(&mut stream, &["SELECT", "16"]).await;
        assert!(resp.contains("ERR"), "Expected ERR but got: {}", resp);
        assert!(
            resp.contains("out of range"),
            "Expected 'out of range' but got: {}",
            resp
        );
    }

    #[tokio::test]
    async fn test_multi_db_snapshot_persist_and_load() {
        let dir = tempfile::tempdir().unwrap();
        let dir_path = dir.path().to_str().unwrap().to_string();

        let server = RedisServer::new();
        // Put data in DB 0
        server.databases[0]
            .strings
            .write()
            .await
            .insert("k0".into(), "v0".into());
        // Put data in DB 3
        server.databases[3]
            .strings
            .write()
            .await
            .insert("k3".into(), "v3".into());

        let snapshots = server.build_all_snapshots().await;
        assert_eq!(snapshots.len(), 2);
        RedisServer::persist_snapshot_to_dir(&dir_path, snapshots)
            .await
            .unwrap();

        let server2 = RedisServer::new();
        server2.load_snapshot_from_dir(&dir_path).await.unwrap();

        assert_eq!(
            server2.databases[0]
                .strings
                .read()
                .await
                .get(b"k0".as_slice())
                .unwrap(),
            b"v0"
        );
        assert_eq!(
            server2.databases[3]
                .strings
                .read()
                .await
                .get(b"k3".as_slice())
                .unwrap(),
            b"v3"
        );
        // DB 1 should be empty
        assert!(server2.databases[1].strings.read().await.is_empty());
    }

    type Client = Framed<TcpStream, RespParser>;

    async fn start_server(server: RedisServer) -> (Arc<RedisServer>, SocketAddr) {
        let server = Arc::new(server);
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let srv = Arc::clone(&server);
        tokio::spawn(async move {
            while let Ok((socket, _)) = listener.accept().await {
                let srv = srv.clone();
                tokio::spawn(async move {
                    let _ = srv.handle_connection(socket).await;
                });
            }
        });
        (server, addr)
    }

    async fn client(addr: SocketAddr) -> Client {
        Framed::new(TcpStream::connect(addr).await.unwrap(), RespParser::new())
    }

    async fn recv(c: &mut Client) -> RespValue {
        tokio::time::timeout(Duration::from_secs(5), c.next())
            .await
            .expect("timed out waiting for reply")
            .expect("connection closed")
            .unwrap()
    }

    async fn call(c: &mut Client, parts: &[&[u8]]) -> RespValue {
        let cmd = parts
            .iter()
            .map(|p| RespValue::BulkString(Some(p.to_vec())))
            .collect();
        c.send(RespValue::Array(Some(cmd))).await.unwrap();
        recv(c).await
    }

    fn bulk(b: &[u8]) -> RespValue {
        RespValue::BulkString(Some(b.to_vec()))
    }

    fn simple(s: &str) -> RespValue {
        RespValue::SimpleString(s.to_string())
    }

    fn is_err(v: &RespValue, prefix: &str) -> bool {
        matches!(v, RespValue::Error(e) if e.starts_with(prefix))
    }

    #[tokio::test]
    async fn test_huge_multibulk_header_does_not_crash() {
        let (_server, addr) = start_server(RedisServer::new()).await;

        let mut raw = TcpStream::connect(addr).await.unwrap();
        raw.write_all(b"*4294967295\r\n").await.unwrap();
        let mut out = Vec::new();
        tokio::time::timeout(Duration::from_secs(5), raw.read_to_end(&mut out))
            .await
            .unwrap()
            .unwrap();
        assert!(String::from_utf8_lossy(&out).starts_with("-ERR Protocol error"));

        let mut pending = TcpStream::connect(addr).await.unwrap();
        pending
            .write_all(b"*2147483647\r\n$4\r\nPING\r\n")
            .await
            .unwrap();

        let mut c = client(addr).await;
        assert_eq!(call(&mut c, &[b"PING"]).await, simple("PONG"));
    }

    #[tokio::test]
    async fn test_binary_values_round_trip() {
        let (_server, addr) = start_server(RedisServer::new()).await;
        let mut c = client(addr).await;
        let value: &[u8] = b"\xff\xfe\x00\r\n";
        assert_eq!(
            call(&mut c, &[b"SET", b"\xffkey", value]).await,
            simple("OK")
        );
        assert_eq!(call(&mut c, &[b"GET", b"\xffkey"]).await, bulk(value));
        assert_eq!(
            call(&mut c, &[b"STRLEN", b"\xffkey"]).await,
            RespValue::Integer(5)
        );
        assert_eq!(
            call(&mut c, &[b"KEYS", b"*"]).await,
            RespValue::Array(Some(vec![bulk(b"\xffkey")]))
        );
    }

    #[tokio::test]
    async fn test_expired_keys_are_not_returned() {
        let (server, addr) = start_server(RedisServer::new()).await;
        let mut c = client(addr).await;
        call(&mut c, &[b"SET", b"e", b"v", b"PX", b"50"]).await;
        call(&mut c, &[b"HSET", b"h", b"f", b"v"]).await;
        call(&mut c, &[b"PEXPIRE", b"h", b"50"]).await;
        call(&mut c, &[b"SET", b"idle", b"v", b"PX", b"50"]).await;
        tokio::time::sleep(Duration::from_millis(120)).await;

        assert_eq!(
            call(&mut c, &[b"GET", b"e"]).await,
            RespValue::BulkString(None)
        );
        assert_eq!(
            call(&mut c, &[b"EXISTS", b"h"]).await,
            RespValue::Integer(0)
        );
        assert_eq!(
            call(&mut c, &[b"HGET", b"h", b"f"]).await,
            RespValue::BulkString(None)
        );

        assert_eq!(server.expire_cycle().await, 1);
        assert_eq!(call(&mut c, &[b"DBSIZE"]).await, RespValue::Integer(0));
    }

    #[tokio::test]
    async fn test_wrongtype_and_single_type_per_key() {
        let (_server, addr) = start_server(RedisServer::new()).await;
        let mut c = client(addr).await;

        call(&mut c, &[b"SET", b"k", b"str"]).await;
        assert!(is_err(
            &call(&mut c, &[b"LPUSH", b"k", b"a"]).await,
            "WRONGTYPE"
        ));
        assert_eq!(call(&mut c, &[b"GET", b"k"]).await, bulk(b"str"));

        call(&mut c, &[b"LPUSH", b"l", b"a"]).await;
        assert!(is_err(&call(&mut c, &[b"GET", b"l"]).await, "WRONGTYPE"));
        assert!(is_err(
            &call(&mut c, &[b"SADD", b"l", b"m"]).await,
            "WRONGTYPE"
        ));
        assert!(is_err(
            &call(&mut c, &[b"HGET", b"l", b"f"]).await,
            "WRONGTYPE"
        ));
        assert!(is_err(
            &call(&mut c, &[b"ZSCORE", b"l", b"m"]).await,
            "WRONGTYPE"
        ));

        assert_eq!(call(&mut c, &[b"SET", b"l", b"x"]).await, simple("OK"));
        assert_eq!(call(&mut c, &[b"TYPE", b"l"]).await, simple("string"));
        assert!(is_err(&call(&mut c, &[b"LLEN", b"l"]).await, "WRONGTYPE"));

        call(&mut c, &[b"LPUSH", b"dest", b"a"]).await;
        call(&mut c, &[b"SADD", b"s1", b"m"]).await;
        assert_eq!(
            call(&mut c, &[b"SINTERSTORE", b"dest", b"s1"]).await,
            RespValue::Integer(1)
        );
        assert_eq!(call(&mut c, &[b"TYPE", b"dest"]).await, simple("set"));
        assert_eq!(
            call(&mut c, &[b"MGET", b"k", b"dest"]).await,
            RespValue::Array(Some(vec![bulk(b"str"), RespValue::BulkString(None)]))
        );
    }

    #[tokio::test]
    async fn test_select_inside_multi_applies_to_later_commands() {
        let (_server, addr) = start_server(RedisServer::new()).await;
        let mut c = client(addr).await;
        call(&mut c, &[b"MULTI"]).await;
        call(&mut c, &[b"SELECT", b"1"]).await;
        call(&mut c, &[b"SET", b"m1", b"x"]).await;
        assert_eq!(
            call(&mut c, &[b"EXEC"]).await,
            RespValue::Array(Some(vec![simple("OK"), simple("OK")]))
        );
        assert_eq!(call(&mut c, &[b"GET", b"m1"]).await, bulk(b"x"));
        call(&mut c, &[b"SELECT", b"0"]).await;
        assert_eq!(
            call(&mut c, &[b"GET", b"m1"]).await,
            RespValue::BulkString(None)
        );
    }

    #[tokio::test]
    async fn test_incr_overflow_is_an_error() {
        let (_server, addr) = start_server(RedisServer::new()).await;
        let mut c = client(addr).await;
        call(&mut c, &[b"SET", b"n", b"9223372036854775807"]).await;
        assert!(is_err(&call(&mut c, &[b"INCR", b"n"]).await, "ERR"));
        assert_eq!(
            call(&mut c, &[b"GET", b"n"]).await,
            bulk(b"9223372036854775807")
        );
        call(&mut c, &[b"HSET", b"h", b"f", b"-9223372036854775808"]).await;
        assert!(is_err(
            &call(&mut c, &[b"HINCRBY", b"h", b"f", b"-1"]).await,
            "ERR"
        ));
    }

    #[tokio::test]
    async fn test_psubscribe_receives_messages() {
        let (_server, addr) = start_server(RedisServer::new()).await;
        let mut sub = client(addr).await;
        let mut publisher = client(addr).await;

        call(&mut sub, &[b"PSUBSCRIBE", b"ch*"]).await;
        call(&mut sub, &[b"SUBSCRIBE", b"chx"]).await;
        assert_eq!(
            call(&mut publisher, &[b"PUBLISH", b"chx", b"\xffhi"]).await,
            RespValue::Integer(2)
        );
        assert_eq!(
            recv(&mut sub).await,
            RespValue::Array(Some(vec![bulk(b"message"), bulk(b"chx"), bulk(b"\xffhi")]))
        );
        assert_eq!(
            recv(&mut sub).await,
            RespValue::Array(Some(vec![
                bulk(b"pmessage"),
                bulk(b"ch*"),
                bulk(b"chx"),
                bulk(b"\xffhi")
            ]))
        );
        assert_eq!(
            call(&mut publisher, &[b"PUBSUB", b"NUMPAT"]).await,
            RespValue::Integer(1)
        );

        assert!(is_err(
            &call(&mut sub, &[b"GET", b"k"]).await,
            "ERR Can't execute"
        ));

        call(&mut sub, &[b"PUNSUBSCRIBE"]).await;
        assert_eq!(
            call(&mut publisher, &[b"PUBLISH", b"chy", b"x"]).await,
            RespValue::Integer(0)
        );
    }

    #[tokio::test]
    async fn test_bitmaps_survive_restart() {
        let dir = tempfile::tempdir().unwrap();
        let dir_path = dir.path().to_str().unwrap().to_string();
        let (server, addr) = start_server(RedisServer::new()).await;
        let mut c = client(addr).await;
        call(&mut c, &[b"SETBIT", b"bm", b"3", b"1"]).await;
        call(&mut c, &[b"SET", b"t", b"v", b"PX", b"60000"]).await;
        assert_eq!(call(&mut c, &[b"GET", b"bm"]).await, bulk(b"\x10"));

        let snapshots = server.build_all_snapshots().await;
        RedisServer::persist_snapshot_to_dir(&dir_path, snapshots)
            .await
            .unwrap();

        let restarted = RedisServer::new();
        restarted.load_snapshot_from_dir(&dir_path).await.unwrap();
        let (_server2, addr2) = start_server(restarted).await;
        let mut c2 = client(addr2).await;
        assert_eq!(
            call(&mut c2, &[b"GETBIT", b"bm", b"3"]).await,
            RespValue::Integer(1)
        );
        match call(&mut c2, &[b"PTTL", b"t"]).await {
            RespValue::Integer(ms) => assert!(ms > 59_000 && ms <= 60_000, "pttl {}", ms),
            other => panic!("unexpected {:?}", other),
        }
    }

    #[tokio::test]
    async fn test_watch_aborts_exec_when_key_changes() {
        let (_server, addr) = start_server(RedisServer::new()).await;
        let mut a = client(addr).await;
        let mut b = client(addr).await;

        call(&mut a, &[b"SET", b"k", b"1"]).await;
        call(&mut a, &[b"WATCH", b"k"]).await;
        call(&mut b, &[b"SET", b"k", b"2"]).await;
        call(&mut a, &[b"MULTI"]).await;
        call(&mut a, &[b"SET", b"k", b"3"]).await;
        assert_eq!(call(&mut a, &[b"EXEC"]).await, RespValue::Array(None));
        assert_eq!(call(&mut a, &[b"GET", b"k"]).await, bulk(b"2"));

        call(&mut a, &[b"WATCH", b"k"]).await;
        call(&mut b, &[b"SET", b"other", b"x"]).await;
        call(&mut a, &[b"MULTI"]).await;
        call(&mut a, &[b"SET", b"k", b"3"]).await;
        assert_eq!(
            call(&mut a, &[b"EXEC"]).await,
            RespValue::Array(Some(vec![simple("OK")]))
        );

        call(&mut a, &[b"WATCH", b"k"]).await;
        call(&mut b, &[b"FLUSHALL"]).await;
        call(&mut a, &[b"MULTI"]).await;
        call(&mut a, &[b"SET", b"k", b"4"]).await;
        assert_eq!(call(&mut a, &[b"EXEC"]).await, RespValue::Array(None));
    }

    #[tokio::test]
    async fn test_exec_aborts_after_queue_error() {
        let (_server, addr) = start_server(RedisServer::new()).await;
        let mut c = client(addr).await;
        call(&mut c, &[b"MULTI"]).await;
        assert!(is_err(
            &call(&mut c, &[b"NOSUCHCMD"]).await,
            "ERR unknown command"
        ));
        assert_eq!(call(&mut c, &[b"SET", b"a", b"1"]).await, simple("QUEUED"));
        assert!(is_err(&call(&mut c, &[b"EXEC"]).await, "EXECABORT"));
        assert_eq!(
            call(&mut c, &[b"GET", b"a"]).await,
            RespValue::BulkString(None)
        );
    }

    #[tokio::test]
    async fn test_exec_is_atomic() {
        let (_server, addr) = start_server(RedisServer::new()).await;
        let mut tasks = Vec::new();
        for _ in 0..16 {
            tasks.push(tokio::spawn(async move {
                let mut c = client(addr).await;
                for _ in 0..25 {
                    call(&mut c, &[b"MULTI"]).await;
                    call(&mut c, &[b"INCR", b"counter"]).await;
                    call(&mut c, &[b"INCR", b"counter"]).await;
                    match call(&mut c, &[b"EXEC"]).await {
                        RespValue::Array(Some(r)) => match (&r[0], &r[1]) {
                            (RespValue::Integer(x), RespValue::Integer(y)) => {
                                assert_eq!(*y, x + 1, "transaction interleaved")
                            }
                            other => panic!("unexpected {:?}", other),
                        },
                        other => panic!("unexpected {:?}", other),
                    }
                }
            }));
        }
        for t in tasks {
            t.await.unwrap();
        }
        let mut c = client(addr).await;
        assert_eq!(call(&mut c, &[b"GET", b"counter"]).await, bulk(b"800"));
    }

    #[tokio::test]
    async fn test_errors_do_not_close_connection() {
        let (_server, addr) = start_server(RedisServer::new()).await;
        let mut c = client(addr).await;
        call(&mut c, &[b"SET", b"k", b"v"]).await;
        assert!(is_err(&call(&mut c, &[b"INCR", b"k"]).await, "ERR"));
        assert!(is_err(
            &call(&mut c, &[b"LPUSH", b"k", b"x"]).await,
            "WRONGTYPE"
        ));
        assert!(is_err(
            &call(&mut c, &[b"EXPIRE", b"k", b"9223372036854775807"]).await,
            "ERR"
        ));
        assert!(is_err(
            &call(&mut c, &[b"SETRANGE", b"k", b"-1", b"x"]).await,
            "ERR"
        ));
        assert_eq!(call(&mut c, &[b"PING"]).await, simple("PONG"));
    }

    #[tokio::test]
    async fn test_requirepass() {
        let server = RedisServer::new().with_requirepass(Some("hunter2".to_string()));
        let (_server, addr) = start_server(server).await;
        let mut c = client(addr).await;
        assert!(is_err(&call(&mut c, &[b"GET", b"k"]).await, "NOAUTH"));
        assert!(is_err(
            &call(&mut c, &[b"AUTH", b"nope"]).await,
            "WRONGPASS"
        ));
        assert!(is_err(
            &call(&mut c, &[b"AUTH", b"admin", b"hunter2"]).await,
            "WRONGPASS"
        ));
        assert_eq!(call(&mut c, &[b"AUTH", b"hunter2"]).await, simple("OK"));
        assert_eq!(call(&mut c, &[b"PING"]).await, simple("PONG"));
        assert_eq!(call(&mut c, &[b"RESET"]).await, simple("RESET"));
        assert!(is_err(&call(&mut c, &[b"PING"]).await, "NOAUTH"));
        assert_eq!(
            call(&mut c, &[b"AUTH", b"default", b"hunter2"]).await,
            simple("OK")
        );

        let (_open, addr) = start_server(RedisServer::new()).await;
        let mut c = client(addr).await;
        assert!(is_err(&call(&mut c, &[b"AUTH", b"x"]).await, "ERR AUTH"));
        assert_eq!(call(&mut c, &[b"PING"]).await, simple("PONG"));
    }
}
