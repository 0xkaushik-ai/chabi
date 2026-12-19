use crate::commands::{arg_bytes, arg_str, glob_match, CommandHandler};
use crate::resp::RespValue;
use crate::Result;
use async_trait::async_trait;
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, RwLock};
use tokio::sync::mpsc::error::TrySendError;
use tokio::sync::mpsc::Sender;

#[derive(Debug, Clone, PartialEq)]
pub enum PubSubMessage {
    Message {
        channel: Vec<u8>,
        payload: Vec<u8>,
    },
    PMessage {
        pattern: Vec<u8>,
        channel: Vec<u8>,
        payload: Vec<u8>,
    },
}

impl PubSubMessage {
    pub fn into_resp(self) -> RespValue {
        let bulk = |b: Vec<u8>| RespValue::BulkString(Some(b));
        match self {
            PubSubMessage::Message { channel, payload } => RespValue::Array(Some(vec![
                bulk(b"message".to_vec()),
                bulk(channel),
                bulk(payload),
            ])),
            PubSubMessage::PMessage {
                pattern,
                channel,
                payload,
            } => RespValue::Array(Some(vec![
                bulk(b"pmessage".to_vec()),
                bulk(pattern),
                bulk(channel),
                bulk(payload),
            ])),
        }
    }
}

/// A connection's handle for receiving published messages. `overflowed` is set when the
/// connection can't keep up, and the connection is expected to close itself.
#[derive(Clone)]
pub struct Subscriber {
    pub conn_id: usize,
    pub sender: Sender<PubSubMessage>,
    pub overflowed: Arc<AtomicBool>,
}

impl Subscriber {
    fn deliver(&self, msg: PubSubMessage) -> bool {
        match self.sender.try_send(msg) {
            Ok(()) => true,
            Err(TrySendError::Full(_)) => {
                self.overflowed.store(true, Ordering::Relaxed);
                false
            }
            Err(TrySendError::Closed(_)) => false,
        }
    }
}

#[derive(Default)]
pub struct PubSubRegistry {
    channels: HashMap<Vec<u8>, Vec<Subscriber>>,
    patterns: HashMap<Vec<u8>, Vec<Subscriber>>,
}

pub type SharedPubSub = Arc<RwLock<PubSubRegistry>>;

fn add(map: &mut HashMap<Vec<u8>, Vec<Subscriber>>, name: &[u8], sub: &Subscriber) -> bool {
    let subs = map.entry(name.to_vec()).or_default();
    if subs.iter().any(|s| s.conn_id == sub.conn_id) {
        return false;
    }
    subs.push(sub.clone());
    true
}

fn remove(map: &mut HashMap<Vec<u8>, Vec<Subscriber>>, name: &[u8], conn_id: usize) -> bool {
    let Some(subs) = map.get_mut(name) else {
        return false;
    };
    let before = subs.len();
    subs.retain(|s| s.conn_id != conn_id);
    let removed = subs.len() != before;
    if subs.is_empty() {
        map.remove(name);
    }
    removed
}

impl PubSubRegistry {
    pub fn subscribe(&mut self, channel: &[u8], sub: &Subscriber) -> bool {
        add(&mut self.channels, channel, sub)
    }

    pub fn unsubscribe(&mut self, channel: &[u8], conn_id: usize) -> bool {
        remove(&mut self.channels, channel, conn_id)
    }

    pub fn psubscribe(&mut self, pattern: &[u8], sub: &Subscriber) -> bool {
        add(&mut self.patterns, pattern, sub)
    }

    pub fn punsubscribe(&mut self, pattern: &[u8], conn_id: usize) -> bool {
        remove(&mut self.patterns, pattern, conn_id)
    }

    pub fn remove_connection(&mut self, conn_id: usize) {
        for map in [&mut self.channels, &mut self.patterns] {
            map.retain(|_, subs| {
                subs.retain(|s| s.conn_id != conn_id);
                !subs.is_empty()
            });
        }
    }

    /// Delivers to channel and pattern subscribers; returns how many received it.
    pub fn publish(&self, channel: &[u8], payload: &[u8]) -> usize {
        let mut receivers = 0;
        if let Some(subs) = self.channels.get(channel) {
            for sub in subs {
                let msg = PubSubMessage::Message {
                    channel: channel.to_vec(),
                    payload: payload.to_vec(),
                };
                if sub.deliver(msg) {
                    receivers += 1;
                }
            }
        }
        for (pattern, subs) in &self.patterns {
            if !glob_match(pattern, channel) {
                continue;
            }
            for sub in subs {
                let msg = PubSubMessage::PMessage {
                    pattern: pattern.clone(),
                    channel: channel.to_vec(),
                    payload: payload.to_vec(),
                };
                if sub.deliver(msg) {
                    receivers += 1;
                }
            }
        }
        receivers
    }

    pub fn channel_names(&self, pattern: Option<&[u8]>) -> Vec<Vec<u8>> {
        self.channels
            .keys()
            .filter(|c| pattern.is_none_or(|p| glob_match(p, c)))
            .cloned()
            .collect()
    }

    pub fn num_subscribers(&self, channel: &[u8]) -> usize {
        self.channels.get(channel).map_or(0, Vec::len)
    }

    pub fn num_patterns(&self) -> usize {
        self.patterns.len()
    }

    pub fn num_channels(&self) -> usize {
        self.channels.len()
    }
}

#[derive(Clone)]
pub struct PublishCommand {
    registry: SharedPubSub,
}

impl PublishCommand {
    pub fn new(registry: SharedPubSub) -> Self {
        PublishCommand { registry }
    }
}

#[async_trait]
impl CommandHandler for PublishCommand {
    async fn execute(&self, args: Vec<RespValue>) -> Result<RespValue> {
        if args.len() != 2 {
            return Ok(RespValue::Error(
                "ERR wrong number of arguments for 'publish' command".to_string(),
            ));
        }
        let Some(channel) = arg_bytes(&args[0]) else {
            return Ok(RespValue::Error("ERR invalid channel name".to_string()));
        };
        let Some(message) = arg_bytes(&args[1]) else {
            return Ok(RespValue::Error("ERR invalid message".to_string()));
        };
        let receivers = self.registry.read().unwrap().publish(&channel, &message);
        Ok(RespValue::Integer(receivers as i64))
    }
}

/// SUBSCRIBE/UNSUBSCRIBE are handled by the connection loop; these only run inside MULTI.
#[derive(Clone)]
pub struct SubscribeCommand;

impl SubscribeCommand {
    pub fn new(_registry: SharedPubSub) -> Self {
        SubscribeCommand
    }
}

#[async_trait]
impl CommandHandler for SubscribeCommand {
    async fn execute(&self, args: Vec<RespValue>) -> Result<RespValue> {
        if args.is_empty() {
            return Ok(RespValue::Error(
                "ERR wrong number of arguments for 'subscribe' command".to_string(),
            ));
        }
        let responses = args
            .iter()
            .filter_map(arg_bytes)
            .map(|channel| {
                RespValue::Array(Some(vec![
                    RespValue::BulkString(Some(b"subscribe".to_vec())),
                    RespValue::BulkString(Some(channel)),
                    RespValue::Integer(1),
                ]))
            })
            .collect();
        Ok(RespValue::Array(Some(responses)))
    }
}

#[derive(Clone)]
pub struct UnsubscribeCommand;

impl UnsubscribeCommand {
    pub fn new(_registry: SharedPubSub) -> Self {
        UnsubscribeCommand
    }
}

#[async_trait]
impl CommandHandler for UnsubscribeCommand {
    async fn execute(&self, args: Vec<RespValue>) -> Result<RespValue> {
        let mut responses: Vec<RespValue> = args
            .iter()
            .filter_map(arg_bytes)
            .map(|channel| {
                RespValue::Array(Some(vec![
                    RespValue::BulkString(Some(b"unsubscribe".to_vec())),
                    RespValue::BulkString(Some(channel)),
                    RespValue::Integer(0),
                ]))
            })
            .collect();
        if responses.is_empty() {
            responses.push(RespValue::Array(Some(vec![
                RespValue::BulkString(Some(b"unsubscribe".to_vec())),
                RespValue::BulkString(None),
                RespValue::Integer(0),
            ])));
        }
        Ok(RespValue::Array(Some(responses)))
    }
}

#[derive(Clone)]
pub struct PubSubCommand {
    registry: SharedPubSub,
}

impl PubSubCommand {
    pub fn new(registry: SharedPubSub) -> Self {
        PubSubCommand { registry }
    }
}

#[async_trait]
impl CommandHandler for PubSubCommand {
    async fn execute(&self, args: Vec<RespValue>) -> Result<RespValue> {
        if args.is_empty() {
            return Ok(RespValue::Error(
                "ERR wrong number of arguments for 'pubsub' command".to_string(),
            ));
        }
        let Some(subcommand) = arg_str(&args[0]) else {
            return Ok(RespValue::Error("ERR invalid subcommand".to_string()));
        };
        let registry = self.registry.read().unwrap();
        match subcommand.to_lowercase().as_str() {
            "channels" => {
                let pattern = args.get(1).and_then(arg_bytes);
                let names = registry
                    .channel_names(pattern.as_deref())
                    .into_iter()
                    .map(|c| RespValue::BulkString(Some(c)))
                    .collect();
                Ok(RespValue::Array(Some(names)))
            }
            "numsub" => {
                let mut response = Vec::new();
                for channel in args.iter().skip(1).filter_map(arg_bytes) {
                    let count = registry.num_subscribers(&channel) as i64;
                    response.push(RespValue::BulkString(Some(channel)));
                    response.push(RespValue::Integer(count));
                }
                Ok(RespValue::Array(Some(response)))
            }
            "numpat" => Ok(RespValue::Integer(registry.num_patterns() as i64)),
            _ => Ok(RespValue::Error(
                "ERR Unknown PUBSUB subcommand".to_string(),
            )),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::sync::mpsc;

    fn registry() -> SharedPubSub {
        Arc::new(RwLock::new(PubSubRegistry::default()))
    }

    fn bulk(s: &str) -> RespValue {
        RespValue::BulkString(Some(s.as_bytes().to_vec()))
    }

    fn subscriber(conn_id: usize, cap: usize) -> (Subscriber, mpsc::Receiver<PubSubMessage>) {
        let (tx, rx) = mpsc::channel(cap);
        (
            Subscriber {
                conn_id,
                sender: tx,
                overflowed: Arc::new(AtomicBool::new(false)),
            },
            rx,
        )
    }

    #[tokio::test]
    async fn test_publish_no_subscribers() {
        let cmd = PublishCommand::new(registry());
        let r = cmd
            .execute(vec![bulk("chan1"), bulk("hello")])
            .await
            .unwrap();
        assert_eq!(r, RespValue::Integer(0));
    }

    #[tokio::test]
    async fn test_publish_with_subscriber() {
        let reg = registry();
        let (sub, mut rx) = subscriber(1, 10);
        assert!(reg.write().unwrap().subscribe(b"chan1", &sub));
        let cmd = PublishCommand::new(reg);
        let r = cmd
            .execute(vec![bulk("chan1"), bulk("hello")])
            .await
            .unwrap();
        assert_eq!(r, RespValue::Integer(1));
        assert_eq!(
            rx.recv().await.unwrap(),
            PubSubMessage::Message {
                channel: b"chan1".to_vec(),
                payload: b"hello".to_vec()
            }
        );
    }

    #[tokio::test]
    async fn test_publish_to_pattern_subscriber() {
        let reg = registry();
        let (sub, mut rx) = subscriber(1, 10);
        reg.write().unwrap().psubscribe(b"news.*", &sub);
        let cmd = PublishCommand::new(reg.clone());
        let r = cmd
            .execute(vec![bulk("news.tech"), bulk("hi")])
            .await
            .unwrap();
        assert_eq!(r, RespValue::Integer(1));
        assert_eq!(
            rx.recv().await.unwrap(),
            PubSubMessage::PMessage {
                pattern: b"news.*".to_vec(),
                channel: b"news.tech".to_vec(),
                payload: b"hi".to_vec()
            }
        );
        let r = cmd
            .execute(vec![bulk("weather"), bulk("hi")])
            .await
            .unwrap();
        assert_eq!(r, RespValue::Integer(0));
    }

    #[tokio::test]
    async fn test_publish_channel_and_pattern_both_count() {
        let reg = registry();
        let (sub, mut rx) = subscriber(1, 10);
        reg.write().unwrap().subscribe(b"a.b", &sub);
        reg.write().unwrap().psubscribe(b"a.*", &sub);
        assert_eq!(reg.read().unwrap().publish(b"a.b", b"x"), 2);
        assert!(matches!(
            rx.recv().await.unwrap(),
            PubSubMessage::Message { .. }
        ));
        assert!(matches!(
            rx.recv().await.unwrap(),
            PubSubMessage::PMessage { .. }
        ));
    }

    #[tokio::test]
    async fn test_publish_is_binary_safe() {
        let reg = registry();
        let (sub, mut rx) = subscriber(1, 10);
        reg.write().unwrap().subscribe(b"\xff", &sub);
        assert_eq!(reg.read().unwrap().publish(b"\xff", b"\x00\xfe"), 1);
        assert_eq!(
            rx.recv().await.unwrap(),
            PubSubMessage::Message {
                channel: vec![0xff],
                payload: vec![0x00, 0xfe]
            }
        );
    }

    #[tokio::test]
    async fn test_slow_subscriber_is_flagged_not_blocking() {
        let reg = registry();
        let (sub, _rx) = subscriber(1, 1);
        reg.write().unwrap().subscribe(b"c", &sub);
        assert_eq!(reg.read().unwrap().publish(b"c", b"1"), 1);
        assert_eq!(reg.read().unwrap().publish(b"c", b"2"), 0);
        assert!(sub.overflowed.load(Ordering::Relaxed));
    }

    #[tokio::test]
    async fn test_closed_subscriber_not_counted() {
        let reg = registry();
        let (sub, rx) = subscriber(1, 10);
        reg.write().unwrap().subscribe(b"c", &sub);
        drop(rx);
        assert_eq!(reg.read().unwrap().publish(b"c", b"1"), 0);
    }

    #[test]
    fn test_registry_subscribe_unsubscribe() {
        let mut reg = PubSubRegistry::default();
        let (a, _ra) = subscriber(1, 1);
        let (b, _rb) = subscriber(2, 1);
        assert!(reg.subscribe(b"c", &a));
        assert!(!reg.subscribe(b"c", &a));
        assert!(reg.subscribe(b"c", &b));
        assert!(reg.psubscribe(b"p*", &a));
        assert_eq!(reg.num_subscribers(b"c"), 2);
        assert_eq!(reg.num_patterns(), 1);
        assert!(reg.unsubscribe(b"c", 1));
        assert!(!reg.unsubscribe(b"c", 1));
        assert_eq!(reg.num_subscribers(b"c"), 1);
        reg.remove_connection(1);
        reg.remove_connection(2);
        assert_eq!(reg.num_channels(), 0);
        assert_eq!(reg.num_patterns(), 0);
    }

    #[tokio::test]
    async fn test_publish_wrong_args() {
        let cmd = PublishCommand::new(registry());
        let r = cmd.execute(vec![bulk("chan1")]).await.unwrap();
        assert!(matches!(r, RespValue::Error(_)));
        let r = cmd.execute(vec![]).await.unwrap();
        assert!(matches!(r, RespValue::Error(_)));
    }

    #[tokio::test]
    async fn test_publish_invalid_channel() {
        let cmd = PublishCommand::new(registry());
        let r = cmd
            .execute(vec![RespValue::Integer(1), bulk("msg")])
            .await
            .unwrap();
        assert!(matches!(r, RespValue::Error(_)));
    }

    #[tokio::test]
    async fn test_publish_invalid_message() {
        let cmd = PublishCommand::new(registry());
        let r = cmd
            .execute(vec![bulk("chan1"), RespValue::Integer(1)])
            .await
            .unwrap();
        assert!(matches!(r, RespValue::Error(_)));
    }

    #[tokio::test]
    async fn test_subscribe_command() {
        let cmd = SubscribeCommand::new(registry());
        let r = cmd
            .execute(vec![bulk("chan1"), bulk("chan2")])
            .await
            .unwrap();
        match r {
            RespValue::Array(Some(arr)) => assert_eq!(arr.len(), 2),
            _ => panic!("Expected Array"),
        }
    }

    #[tokio::test]
    async fn test_subscribe_no_args() {
        let cmd = SubscribeCommand::new(registry());
        let r = cmd.execute(vec![]).await.unwrap();
        assert!(matches!(r, RespValue::Error(_)));
    }

    #[tokio::test]
    async fn test_unsubscribe_command() {
        let cmd = UnsubscribeCommand::new(registry());
        let r = cmd.execute(vec![bulk("chan1")]).await.unwrap();
        match r {
            RespValue::Array(Some(arr)) => assert_eq!(arr.len(), 1),
            _ => panic!("Expected Array"),
        }
        let r = cmd.execute(vec![]).await.unwrap();
        match r {
            RespValue::Array(Some(arr)) => assert_eq!(arr.len(), 1),
            _ => panic!("Expected Array"),
        }
    }

    #[tokio::test]
    async fn test_pubsub_channels_numsub_numpat() {
        let reg = registry();
        let (a, _ra) = subscriber(1, 1);
        reg.write().unwrap().subscribe(b"news", &a);
        reg.write().unwrap().subscribe(b"sport", &a);
        reg.write().unwrap().psubscribe(b"x*", &a);
        let cmd = PubSubCommand::new(reg);

        match cmd.execute(vec![bulk("channels")]).await.unwrap() {
            RespValue::Array(Some(arr)) => assert_eq!(arr.len(), 2),
            other => panic!("unexpected {:?}", other),
        }
        match cmd
            .execute(vec![bulk("CHANNELS"), bulk("n*")])
            .await
            .unwrap()
        {
            RespValue::Array(Some(arr)) => assert_eq!(arr, vec![bulk("news")]),
            other => panic!("unexpected {:?}", other),
        }
        assert_eq!(
            cmd.execute(vec![bulk("numsub"), bulk("news"), bulk("none")])
                .await
                .unwrap(),
            RespValue::Array(Some(vec![
                bulk("news"),
                RespValue::Integer(1),
                bulk("none"),
                RespValue::Integer(0)
            ]))
        );
        assert_eq!(
            cmd.execute(vec![bulk("numpat")]).await.unwrap(),
            RespValue::Integer(1)
        );
    }

    #[tokio::test]
    async fn test_pubsub_errors() {
        let cmd = PubSubCommand::new(registry());
        assert!(matches!(
            cmd.execute(vec![]).await.unwrap(),
            RespValue::Error(_)
        ));
        assert!(matches!(
            cmd.execute(vec![bulk("bogus")]).await.unwrap(),
            RespValue::Error(_)
        ));
        assert!(matches!(
            cmd.execute(vec![RespValue::Integer(1)]).await.unwrap(),
            RespValue::Error(_)
        ));
    }

    #[test]
    fn test_message_into_resp() {
        let m = PubSubMessage::PMessage {
            pattern: b"p*".to_vec(),
            channel: b"pc".to_vec(),
            payload: b"x".to_vec(),
        };
        assert_eq!(
            m.into_resp(),
            RespValue::Array(Some(vec![
                bulk("pmessage"),
                bulk("p*"),
                bulk("pc"),
                bulk("x")
            ]))
        );
    }
}
