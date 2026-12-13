//! Minimal mock pCloud JSON API server for integration tests.
//!
//! Each accepted connection is read as a single HTTP/1.1 request
//! (headers + Content-Length body), routed through the provided handler,
//! and answered with `Connection: close`.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

#[derive(Debug, Clone)]
#[allow(dead_code)] // fields used by different test binaries
pub struct MockRequest {
    pub method: String,
    pub path: String,
    /// Path without the query string.
    pub endpoint: String,
    pub query: HashMap<String, String>,
    pub headers: HashMap<String, String>,
    pub body: Vec<u8>,
}

impl MockRequest {
    #[allow(dead_code)]
    pub fn q(&self, key: &str) -> Option<&str> {
        self.query.get(key).map(|s| s.as_str())
    }
}

pub type Handler = Arc<dyn Fn(&MockRequest) -> MockResponse + Send + Sync>;

#[derive(Debug, Clone)]
pub struct MockResponse {
    pub status: u16,
    pub content_type: String,
    pub body: Vec<u8>,
}

impl MockResponse {
    pub fn json(status: u16, body: &str) -> Self {
        Self {
            status,
            content_type: "application/json".into(),
            body: body.as_bytes().to_vec(),
        }
    }
    pub fn json_value(status: u16, v: &serde_json::Value) -> Self {
        Self::json(status, &v.to_string())
    }
    pub fn ok_json(v: &serde_json::Value) -> Self {
        // pCloud envelopes always carry "result"; inject it when the test
        // fixture only supplies the payload fields.
        let mut v = v.clone();
        if let Some(obj) = v.as_object_mut() {
            obj.entry("result").or_insert(serde_json::json!(0));
        }
        Self::json_value(200, &v)
    }
}

pub struct MockServer {
    pub addr: String,
    pub requests: Arc<Mutex<Vec<MockRequest>>>,
    _task: tokio::task::JoinHandle<()>,
}

impl MockServer {
    /// Spawn a mock server on 127.0.0.1:0. `handler` sees every request.
    pub async fn spawn(handler: Handler) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let requests = Arc::new(Mutex::new(Vec::new()));
        let reqs = requests.clone();
        let task = tokio::spawn(async move {
            loop {
                let (mut sock, _) = match listener.accept().await {
                    Ok(x) => x,
                    Err(_) => break,
                };
                let handler = handler.clone();
                let reqs = reqs.clone();
                tokio::spawn(async move {
                    let mut buf = Vec::with_capacity(8192);
                    let mut tmp = [0u8; 16384];
                    // Read until headers complete.
                    let header_end = loop {
                        if let Some(p) = find(&buf, b"\r\n\r\n") {
                            break p + 4;
                        }
                        match sock.read(&mut tmp).await {
                            Ok(0) | Err(_) => return,
                            Ok(n) => buf.extend_from_slice(&tmp[..n]),
                        }
                    };
                    let head = String::from_utf8_lossy(&buf[..header_end]).to_string();
                    let mut lines = head.lines();
                    let request_line = lines.next().unwrap_or("");
                    let mut parts = request_line.split_whitespace();
                    let method = parts.next().unwrap_or("").to_string();
                    let target = parts.next().unwrap_or("").to_string();

                    let mut headers = HashMap::new();
                    let mut content_length = 0usize;
                    for l in lines {
                        if let Some((k, v)) = l.split_once(':') {
                            let k = k.trim().to_ascii_lowercase();
                            let v = v.trim().to_string();
                            if k == "content-length" {
                                content_length = v.parse().unwrap_or(0);
                            }
                            headers.insert(k, v);
                        }
                    }
                    // Slurp the body.
                    while buf.len() < header_end + content_length {
                        match sock.read(&mut tmp).await {
                            Ok(0) | Err(_) => return,
                            Ok(n) => buf.extend_from_slice(&tmp[..n]),
                        }
                    }
                    let body = buf[header_end..header_end + content_length].to_vec();

                    let (path, query_str) = match target.split_once('?') {
                        Some((p, q)) => (p.to_string(), q.to_string()),
                        None => (target.clone(), String::new()),
                    };
                    let mut query = HashMap::new();
                    for pair in query_str.split('&') {
                        if pair.is_empty() {
                            continue;
                        }
                        let (k, v) = pair.split_once('=').unwrap_or((pair, ""));
                        query.insert(
                            url_decode(k),
                            url_decode(v),
                        );
                    }
                    let req = MockRequest {
                        method,
                        path: target,
                        endpoint: path,
                        query,
                        headers,
                        body,
                    };
                    let resp = handler(&req);
                    reqs.lock().unwrap().push(req);
                    let out = format!(
                        "HTTP/1.1 {} {}\r\nContent-Type: {}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                        resp.status,
                        reason(resp.status),
                        resp.content_type,
                        resp.body.len()
                    );
                    let _ = sock.write_all(out.as_bytes()).await;
                    let _ = sock.write_all(&resp.body).await;
                    let _ = sock.shutdown().await;
                });
            }
        });
        Self { addr, requests, _task: task }
    }

    /// Requests seen so far (cloned).
    pub fn seen(&self) -> Vec<MockRequest> {
        self.requests.lock().unwrap().clone()
    }
}

fn reason(code: u16) -> &'static str {
    match code {
        200 => "OK",
        400 => "Bad Request",
        401 => "Unauthorized",
        404 => "Not Found",
        500 => "Internal Server Error",
        _ => "OK",
    }
}

fn find(hay: &[u8], needle: &[u8]) -> Option<usize> {
    hay.windows(needle.len()).position(|w| w == needle)
}

fn url_decode(s: &str) -> String {
    let bytes = s.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'%' if i + 2 < bytes.len() => {
                let h = (bytes[i + 1] as char).to_digit(16);
                let l = (bytes[i + 2] as char).to_digit(16);
                if let (Some(h), Some(l)) = (h, l) {
                    out.push((h * 16 + l) as u8);
                    i += 3;
                    continue;
                }
                out.push(bytes[i]);
                i += 1;
            }
            b'+' => {
                out.push(b' ');
                i += 1;
            }
            b => {
                out.push(b);
                i += 1;
            }
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}
