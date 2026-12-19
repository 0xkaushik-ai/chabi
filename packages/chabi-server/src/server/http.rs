use chabi_core::storage::Snapshot;
use chabi_core::Result;
use serde_json::{json, Map, Value};
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Semaphore;

use super::redis::RedisServer;

const MAX_REQUEST_HEAD: usize = 8 * 1024;
const READ_TIMEOUT: Duration = Duration::from_secs(5);

#[derive(Clone)]
pub struct HttpServer {
    redis: Arc<RedisServer>,
    snapshot_token: Option<Arc<String>>,
    snapshot_permit: Arc<Semaphore>,
}

struct Request {
    method: String,
    path: String,
    authorization: Option<String>,
}

fn text(bytes: &[u8]) -> String {
    String::from_utf8_lossy(bytes).into_owned()
}

fn snapshot_json(snapshot: &Snapshot) -> Value {
    let strings: Map<String, Value> = snapshot
        .strings
        .iter()
        .map(|(k, v)| (text(k), Value::String(text(v))))
        .collect();
    let lists: Map<String, Value> = snapshot
        .lists
        .iter()
        .map(|(k, v)| (text(k), v.iter().map(|e| text(e)).collect()))
        .collect();
    let sets: Map<String, Value> = snapshot
        .sets
        .iter()
        .map(|(k, v)| (text(k), v.iter().map(|e| text(e)).collect()))
        .collect();
    let hashes: Map<String, Value> = snapshot
        .hashes
        .iter()
        .map(|(k, v)| {
            let fields: Map<String, Value> = v
                .iter()
                .map(|(f, val)| (text(f), Value::String(text(val))))
                .collect();
            (text(k), Value::Object(fields))
        })
        .collect();
    let sorted_sets: Map<String, Value> = snapshot
        .sorted_sets
        .iter()
        .map(|(k, z)| {
            let members: Vec<Value> = z
                .range_by_index(0, -1)
                .into_iter()
                .map(|(m, score)| json!([text(&m), score]))
                .collect();
            (text(k), Value::Array(members))
        })
        .collect();
    let hll: Map<String, Value> = snapshot
        .hll
        .iter()
        .map(|(k, v)| (text(k), json!(v.len())))
        .collect();
    let expirations: Map<String, Value> = snapshot
        .expirations_epoch_ms
        .iter()
        .map(|(k, v)| (text(k), json!(v)))
        .collect();
    json!({
        "strings": strings,
        "lists": lists,
        "sets": sets,
        "hashes": hashes,
        "sorted_sets": sorted_sets,
        "hll": hll,
        "expirations_epoch_ms": expirations,
    })
}

async fn read_request(stream: &mut TcpStream) -> Option<Request> {
    let mut buf = Vec::with_capacity(1024);
    let mut chunk = [0u8; 1024];
    let head_end = loop {
        if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
            break pos;
        }
        if buf.len() > MAX_REQUEST_HEAD {
            return None;
        }
        let n = tokio::time::timeout(READ_TIMEOUT, stream.read(&mut chunk))
            .await
            .ok()?
            .ok()?;
        if n == 0 {
            return None;
        }
        buf.extend_from_slice(&chunk[..n]);
    };

    let head = String::from_utf8_lossy(&buf[..head_end]);
    let mut lines = head.split("\r\n");
    let mut parts = lines.next()?.split_whitespace();
    let method = parts.next()?.to_string();
    let path = parts.next()?.to_string();
    let authorization = lines.find_map(|line| {
        let (name, value) = line.split_once(':')?;
        name.trim()
            .eq_ignore_ascii_case("authorization")
            .then(|| value.trim().to_string())
    });
    Some(Request {
        method,
        path,
        authorization,
    })
}

async fn respond(
    stream: &mut TcpStream,
    status: &str,
    content_type: &str,
    body: &[u8],
) -> Result<()> {
    let headers = format!(
        "HTTP/1.1 {}\r\nContent-Type: {}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        status,
        content_type,
        body.len()
    );
    stream.write_all(headers.as_bytes()).await?;
    stream.write_all(body).await?;
    stream.flush().await?;
    Ok(())
}

async fn respond_json(stream: &mut TcpStream, status: &str, body: Value) -> Result<()> {
    respond(
        stream,
        status,
        "application/json",
        body.to_string().as_bytes(),
    )
    .await
}

fn token_matches(header: Option<&str>, token: &str) -> bool {
    let Some(given) = header.and_then(|h| h.strip_prefix("Bearer ")) else {
        return false;
    };
    let (a, b) = (given.trim().as_bytes(), token.as_bytes());
    a.len() == b.len() && a.iter().zip(b).fold(0u8, |acc, (x, y)| acc | (x ^ y)) == 0
}

impl HttpServer {
    pub fn new(redis: Arc<RedisServer>) -> Self {
        HttpServer {
            redis,
            snapshot_token: None,
            snapshot_permit: Arc::new(Semaphore::new(1)),
        }
    }

    /// Enables GET /snapshot for requests carrying `Authorization: Bearer <token>`.
    pub fn with_snapshot_token(mut self, token: Option<String>) -> Self {
        self.snapshot_token = token.filter(|t| !t.is_empty()).map(Arc::new);
        self
    }

    async fn handle_connection(&self, mut stream: TcpStream) -> Result<()> {
        let Some(request) = read_request(&mut stream).await else {
            return respond_json(
                &mut stream,
                "400 Bad Request",
                json!({"error": "bad request"}),
            )
            .await;
        };

        match (request.method.as_str(), request.path.as_str()) {
            ("GET", "/metrics") => {
                let body = self.redis.prometheus_metrics().await;
                respond(
                    &mut stream,
                    "200 OK",
                    "text/plain; version=0.0.4; charset=utf-8",
                    body.as_bytes(),
                )
                .await
            }
            ("GET", "/snapshot") => self.snapshot(&mut stream, &request).await,
            ("GET", "/") | ("GET", "/health") => {
                respond_json(&mut stream, "200 OK", json!({"status": "ok"})).await
            }
            _ => respond_json(&mut stream, "404 Not Found", json!({"error": "not found"})).await,
        }
    }

    async fn snapshot(&self, stream: &mut TcpStream, request: &Request) -> Result<()> {
        let Some(token) = &self.snapshot_token else {
            return respond_json(
                stream,
                "404 Not Found",
                json!({"error": "snapshot endpoint is disabled"}),
            )
            .await;
        };
        if !token_matches(request.authorization.as_deref(), token) {
            return respond_json(stream, "401 Unauthorized", json!({"error": "unauthorized"}))
                .await;
        }
        let Ok(_permit) = self.snapshot_permit.try_acquire() else {
            return respond_json(
                stream,
                "429 Too Many Requests",
                json!({"error": "a snapshot is already in progress"}),
            )
            .await;
        };

        let snapshots = self.redis.build_all_snapshots().await;
        let mut dbs: Map<String, Value> = snapshots
            .iter()
            .map(|(idx, snap)| (idx.to_string(), snapshot_json(snap)))
            .collect();
        dbs.entry("0")
            .or_insert_with(|| snapshot_json(&Snapshot::default()));
        respond_json(stream, "200 OK", Value::Object(dbs)).await
    }

    pub async fn run_server(&self, addr: SocketAddr) -> Result<()> {
        let listener = TcpListener::bind(addr).await?;
        tracing::info!("HTTP server listening on {}", addr);

        loop {
            let (socket, addr) = listener.accept().await?;
            tracing::debug!("New HTTP connection from {}", addr);

            let server = self.clone();
            tokio::spawn(async move {
                if let Err(e) = server.handle_connection(socket).await {
                    tracing::debug!("Error handling HTTP connection from {}: {}", addr, e);
                }
            });
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    async fn start_http_server() -> SocketAddr {
        start_http_server_with(None).await
    }

    async fn start_http_server_with(token: Option<&str>) -> SocketAddr {
        let redis = Arc::new(RedisServer::new());
        let http_server = HttpServer::new(redis).with_snapshot_token(token.map(String::from));
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        tokio::spawn(async move {
            while let Ok((socket, _)) = listener.accept().await {
                let srv = http_server.clone();
                tokio::spawn(async move {
                    let _ = srv.handle_connection(socket).await;
                });
            }
        });

        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        addr
    }

    async fn send_http(addr: SocketAddr, request: &str) -> String {
        let mut stream = TcpStream::connect(addr).await.unwrap();
        stream.write_all(request.as_bytes()).await.unwrap();
        stream.flush().await.unwrap();

        // The HTTP handler reads, writes response, then the function returns and
        // the connection is dropped. Read until EOF to get the full response.
        let mut result = Vec::new();
        let _ = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            stream.read_to_end(&mut result),
        )
        .await;
        String::from_utf8_lossy(&result).to_string()
    }

    #[tokio::test]
    async fn test_metrics_endpoint() {
        let addr = start_http_server().await;
        let resp = send_http(addr, "GET /metrics HTTP/1.1\r\nHost: localhost\r\n\r\n").await;
        assert!(resp.contains("200 OK"));
        assert!(resp.contains("chabi_connected_clients"));
    }

    #[tokio::test]
    async fn test_snapshot_endpoint() {
        let addr = start_http_server_with(Some("s3cret")).await;
        let resp = send_http(
            addr,
            "GET /snapshot HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer s3cret\r\n\r\n",
        )
        .await;
        assert!(resp.contains("200 OK"));
        assert!(resp.contains("application/json"));
        assert!(resp.contains("expirations_epoch_ms"));
    }

    #[tokio::test]
    async fn test_snapshot_endpoint_disabled_without_token() {
        let addr = start_http_server().await;
        let resp = send_http(addr, "GET /snapshot HTTP/1.1\r\nHost: localhost\r\n\r\n").await;
        assert!(resp.contains("404 Not Found"));
    }

    #[tokio::test]
    async fn test_snapshot_endpoint_rejects_bad_token() {
        let addr = start_http_server_with(Some("s3cret")).await;
        let resp = send_http(addr, "GET /snapshot HTTP/1.1\r\nHost: localhost\r\n\r\n").await;
        assert!(resp.contains("401 Unauthorized"));
        let resp = send_http(
            addr,
            "GET /snapshot HTTP/1.1\r\nAuthorization: Bearer wrong\r\n\r\n",
        )
        .await;
        assert!(resp.contains("401 Unauthorized"));
    }

    #[tokio::test]
    async fn test_request_split_across_packets() {
        let addr = start_http_server().await;
        let mut stream = TcpStream::connect(addr).await.unwrap();
        stream.write_all(b"GET /metr").await.unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        stream.write_all(b"ics HTTP/1.1\r\n\r\n").await.unwrap();
        let mut result = Vec::new();
        stream.read_to_end(&mut result).await.unwrap();
        let resp = String::from_utf8_lossy(&result);
        assert!(resp.contains("200 OK"));
        assert!(resp.contains("chabi_connected_clients"));
    }

    #[tokio::test]
    async fn test_oversized_request_rejected() {
        let addr = start_http_server().await;
        let big = format!("GET / HTTP/1.1\r\nX-Pad: {}\r\n\r\n", "a".repeat(20_000));
        let resp = send_http(addr, &big).await;
        assert!(resp.contains("400 Bad Request"));
    }

    #[tokio::test]
    async fn test_unknown_path() {
        let addr = start_http_server().await;
        let resp = send_http(addr, "GET /nope HTTP/1.1\r\n\r\n").await;
        assert!(resp.contains("404 Not Found"));
    }

    #[test]
    fn test_token_matches() {
        assert!(token_matches(Some("Bearer abc"), "abc"));
        assert!(!token_matches(Some("Bearer abd"), "abc"));
        assert!(!token_matches(Some("abc"), "abc"));
        assert!(!token_matches(None, "abc"));
    }

    #[tokio::test]
    async fn test_default_endpoint() {
        let addr = start_http_server().await;
        let resp = send_http(addr, "GET / HTTP/1.1\r\nHost: localhost\r\n\r\n").await;
        assert!(resp.contains("200 OK"));
        assert!(resp.contains("status") && resp.contains("ok"));
    }

    #[tokio::test]
    async fn test_clone() {
        let redis = Arc::new(RedisServer::new());
        let server = HttpServer::new(redis);
        let cloned = server.clone();
        assert!(Arc::ptr_eq(&server.redis, &cloned.redis));
    }
}
