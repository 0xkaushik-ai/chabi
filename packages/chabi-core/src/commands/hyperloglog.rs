use crate::commands::{arg_bytes, CommandHandler};
use crate::resp::RespValue;
use crate::storage::DataStore;
use crate::Result;
use async_trait::async_trait;

// Simple HyperLogLog stub using HashSet for exact counting
// A production implementation would use the HLL algorithm with 16384 registers

#[derive(Clone)]
pub struct PfAddCommand {
    store: DataStore,
}

impl PfAddCommand {
    pub fn new(store: DataStore) -> Self {
        PfAddCommand { store }
    }
}

#[async_trait]
impl CommandHandler for PfAddCommand {
    async fn execute(&self, args: Vec<RespValue>) -> Result<RespValue> {
        if args.is_empty() {
            return Ok(RespValue::Error(
                "ERR wrong number of arguments for 'pfadd' command".to_string(),
            ));
        }
        let key = match arg_bytes(&args[0]) {
            Some(k) => k,
            None => return Ok(RespValue::Error("ERR invalid key".to_string())),
        };

        let mut store = self.store.hll.write().await;
        let hll = store.entry(key).or_insert_with(Vec::new);

        let mut changed = false;
        for arg in args.iter().skip(1) {
            if let Some(elem) = arg_bytes(arg) {
                // Simple approach: store hashed elements
                let hash = simple_hash(&elem);
                let hash_bytes = hash.to_le_bytes();
                if !hll.windows(8).any(|w| w == hash_bytes) {
                    hll.extend_from_slice(&hash_bytes);
                    changed = true;
                }
            }
        }

        Ok(RespValue::Integer(if changed { 1 } else { 0 }))
    }
}

#[derive(Clone)]
pub struct PfCountCommand {
    store: DataStore,
}

impl PfCountCommand {
    pub fn new(store: DataStore) -> Self {
        PfCountCommand { store }
    }
}

#[async_trait]
impl CommandHandler for PfCountCommand {
    async fn execute(&self, args: Vec<RespValue>) -> Result<RespValue> {
        if args.is_empty() {
            return Ok(RespValue::Error(
                "ERR wrong number of arguments for 'pfcount' command".to_string(),
            ));
        }

        let store = self.store.hll.read().await;
        let mut total = 0i64;
        for arg in &args {
            let key = match arg_bytes(arg) {
                Some(k) => k,
                None => continue,
            };
            if let Some(hll) = store.get(&key) {
                total += (hll.len() / 8) as i64;
            }
        }
        Ok(RespValue::Integer(total))
    }
}

#[derive(Clone)]
pub struct PfMergeCommand {
    store: DataStore,
}

impl PfMergeCommand {
    pub fn new(store: DataStore) -> Self {
        PfMergeCommand { store }
    }
}

#[async_trait]
impl CommandHandler for PfMergeCommand {
    async fn execute(&self, args: Vec<RespValue>) -> Result<RespValue> {
        if args.len() < 2 {
            return Ok(RespValue::Error(
                "ERR wrong number of arguments for 'pfmerge' command".to_string(),
            ));
        }
        let dest = match arg_bytes(&args[0]) {
            Some(k) => k,
            None => return Ok(RespValue::Error("ERR invalid key".to_string())),
        };

        let mut store = self.store.hll.write().await;
        let mut merged: Vec<u8> = store.get(&dest).cloned().unwrap_or_default();

        for arg in args.iter().skip(1) {
            let key = match arg_bytes(arg) {
                Some(k) => k,
                None => continue,
            };
            if let Some(hll) = store.get(&key) {
                for chunk in hll.chunks(8) {
                    if chunk.len() == 8 && !merged.windows(8).any(|w| w == chunk) {
                        merged.extend_from_slice(chunk);
                    }
                }
            }
        }

        store.insert(dest, merged);
        Ok(RespValue::SimpleString("OK".to_string()))
    }
}

fn simple_hash(data: &[u8]) -> u64 {
    let mut h: u64 = 0xcbf29ce484222325;
    for &b in data {
        h ^= b as u64;
        h = h.wrapping_mul(0x100000001b3);
    }
    h
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::commands::CommandHandler;

    fn bulk(s: &str) -> RespValue {
        RespValue::BulkString(Some(s.as_bytes().to_vec()))
    }

    #[tokio::test]
    async fn test_pfadd_pfcount() {
        let store = DataStore::new();
        let pfadd = PfAddCommand::new(store.clone());
        let pfcount = PfCountCommand::new(store.clone());
        // PFADD key a b c -> 1 (changed)
        let r = pfadd
            .execute(vec![bulk("hll"), bulk("a"), bulk("b"), bulk("c")])
            .await
            .unwrap();
        assert_eq!(r, RespValue::Integer(1));
        // PFCOUNT key -> 3
        let r = pfcount.execute(vec![bulk("hll")]).await.unwrap();
        assert_eq!(r, RespValue::Integer(3));
        // PFADD key a -> 0 (no change, already exists)
        let r = pfadd.execute(vec![bulk("hll"), bulk("a")]).await.unwrap();
        assert_eq!(r, RespValue::Integer(0));
        // PFCOUNT still 3
        let r = pfcount.execute(vec![bulk("hll")]).await.unwrap();
        assert_eq!(r, RespValue::Integer(3));
    }

    #[tokio::test]
    async fn test_pfadd_new_element() {
        let store = DataStore::new();
        let pfadd = PfAddCommand::new(store.clone());
        let pfcount = PfCountCommand::new(store.clone());
        pfadd.execute(vec![bulk("hll"), bulk("x")]).await.unwrap();
        pfadd.execute(vec![bulk("hll"), bulk("y")]).await.unwrap();
        let r = pfcount.execute(vec![bulk("hll")]).await.unwrap();
        assert_eq!(r, RespValue::Integer(2));
    }

    #[tokio::test]
    async fn test_pfmerge() {
        let store = DataStore::new();
        let pfadd = PfAddCommand::new(store.clone());
        let pfmerge = PfMergeCommand::new(store.clone());
        let pfcount = PfCountCommand::new(store.clone());
        // Create two HLLs
        pfadd
            .execute(vec![bulk("hll1"), bulk("a"), bulk("b")])
            .await
            .unwrap();
        pfadd
            .execute(vec![bulk("hll2"), bulk("b"), bulk("c")])
            .await
            .unwrap();
        // PFMERGE dest hll1 hll2
        let r = pfmerge
            .execute(vec![bulk("dest"), bulk("hll1"), bulk("hll2")])
            .await
            .unwrap();
        assert_eq!(r, RespValue::SimpleString("OK".to_string()));
        // PFCOUNT dest -> 3 (a, b, c)
        let r = pfcount.execute(vec![bulk("dest")]).await.unwrap();
        assert_eq!(r, RespValue::Integer(3));
    }

    #[tokio::test]
    async fn test_pfcount_empty() {
        let store = DataStore::new();
        let pfcount = PfCountCommand::new(store);
        let r = pfcount.execute(vec![bulk("nokey")]).await.unwrap();
        assert_eq!(r, RespValue::Integer(0));
    }

    #[tokio::test]
    async fn test_pfadd_binary_elements() {
        let store = DataStore::new();
        let pfadd = PfAddCommand::new(store.clone());
        let pfcount = PfCountCommand::new(store.clone());
        let key = RespValue::BulkString(Some(b"\xffhll".to_vec()));
        // Invalid UTF-8 elements must not collapse into the same value
        let r = pfadd
            .execute(vec![
                key.clone(),
                RespValue::BulkString(Some(vec![0xff])),
                RespValue::BulkString(Some(vec![0xfe])),
            ])
            .await
            .unwrap();
        assert_eq!(r, RespValue::Integer(1));
        let r = pfcount.execute(vec![key]).await.unwrap();
        assert_eq!(r, RespValue::Integer(2));
        assert!(store.hll.read().await.contains_key(b"\xffhll".as_slice()));
    }
}
