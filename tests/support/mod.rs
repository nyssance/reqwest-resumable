//! A scripted HTTP/1.1 server on a loopback port, and scratch directories.

#![allow(dead_code)]

use std::collections::VecDeque;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

/// What the server does with one request.
pub enum Reply {
    /// A static file server: honours `Range` and `If-Range`. `cut` closes the connection after that
    /// many body bytes, `stall` goes silent after that many instead.
    File { cut: Option<usize>, stall: Option<usize> },
    /// A server without range support: always the whole file.
    Whole,
    /// A bare status with extra header lines.
    Status(u16, &'static str),
    /// `206` with this `Content-Range`, whatever was asked.
    Ranged(&'static str),
}

pub const FILE: Reply = Reply::File { cut: None, stall: None };
/// One attempt that brings nothing: with `give_up_after(1)` it ends the call, as a quit would.
pub const UNAVAILABLE: Reply = Reply::Status(503, "");

pub fn cut(at: usize) -> Reply {
    Reply::File { cut: Some(at), stall: None }
}

pub fn stall(at: usize) -> Reply {
    Reply::File { cut: None, stall: Some(at) }
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct Seen {
    pub range: Option<String>,
    pub if_range: Option<String>,
}

pub struct Published {
    pub body: Vec<u8>,
    pub etag: Option<&'static str>,
    pub last_modified: Option<&'static str>,
    /// Some servers answer `206` whatever `If-Range` says.
    pub ignores_if_range: bool,
}

pub struct Server {
    pub url: reqwest::Url,
    pub published: Arc<Mutex<Published>>,
    seen: Arc<Mutex<Vec<Seen>>>,
    requests: Arc<Mutex<Vec<String>>>,
}

impl Server {
    pub async fn start(body: &[u8], script: Vec<Reply>) -> Self {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/app.tar.gz", listener.local_addr().unwrap()).parse().unwrap();
        let published = Arc::new(Mutex::new(Published {
            body: body.to_vec(),
            etag: Some("\"v1\""),
            last_modified: None,
            ignores_if_range: false,
        }));
        let seen = Arc::new(Mutex::new(Vec::new()));
        let requests = Arc::new(Mutex::new(Vec::new()));
        let script = Arc::new(Mutex::new(VecDeque::from(script)));
        tokio::spawn({
            let (published, seen, requests) = (published.clone(), seen.clone(), requests.clone());
            async move {
                loop {
                    let (socket, _) = listener.accept().await.unwrap();
                    let reply = script.lock().unwrap().pop_front().unwrap_or(FILE);
                    tokio::spawn(serve(socket, reply, published.clone(), seen.clone(), requests.clone()));
                }
            }
        });
        Self { url, published, seen, requests }
    }

    /// An address where nothing listens.
    pub async fn unreachable() -> reqwest::Url {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/app.tar.gz", listener.local_addr().unwrap()).parse().unwrap();
        drop(listener);
        url
    }

    pub fn seen(&self) -> Vec<Seen> {
        self.seen.lock().unwrap().clone()
    }

    /// The raw request heads, lowercased.
    pub fn requests(&self) -> Vec<String> {
        self.requests.lock().unwrap().clone()
    }

    pub fn replace(&self, body: &[u8], etag: Option<&'static str>) {
        let mut published = self.published.lock().unwrap();
        published.body = body.to_vec();
        published.etag = etag;
    }
}

async fn serve(
    mut socket: tokio::net::TcpStream, reply: Reply, published: Arc<Mutex<Published>>, seen: Arc<Mutex<Vec<Seen>>>,
    requests: Arc<Mutex<Vec<String>>>,
) {
    let mut request = Vec::new();
    let mut buffer = [0u8; 1024];
    while !request.windows(4).any(|window| window == b"\r\n\r\n") {
        match socket.read(&mut buffer).await {
            Ok(0) | Err(_) => return,
            Ok(read) => request.extend_from_slice(&buffer[..read]),
        }
    }
    let request = String::from_utf8_lossy(&request).into_owned();
    requests.lock().unwrap().push(request.to_lowercase());
    let header = |name: &str| {
        request.lines().find_map(|line| {
            let (key, value) = line.split_once(':')?;
            key.eq_ignore_ascii_case(name).then(|| value.trim().to_owned())
        })
    };
    let asked = Seen { range: header("range"), if_range: header("if-range") };
    seen.lock().unwrap().push(asked.clone());

    let (body, etag, last_modified, ignores_if_range) = {
        let published = published.lock().unwrap();
        (published.body.clone(), published.etag, published.last_modified, published.ignores_if_range)
    };
    let mut validators = String::new();
    if let Some(etag) = etag {
        validators.push_str(&format!("ETag: {etag}\r\n"));
    }
    if let Some(date) = last_modified {
        validators.push_str(&format!("Last-Modified: {date}\r\n"));
    }
    let start = asked
        .range
        .as_deref()
        .and_then(|range| range.strip_prefix("bytes=")?.strip_suffix('-')?.parse::<usize>().ok())
        .filter(|_| {
            ignores_if_range || asked.if_range.as_deref().is_none_or(|sent| Some(sent) == etag.or(last_modified))
        });
    let head = |status: &str, extra: &str, length: usize| {
        format!("HTTP/1.1 {status}\r\n{validators}{extra}Content-Length: {length}\r\nConnection: close\r\n\r\n")
    };
    let (head, payload, cut, stall) = match reply {
        Reply::Status(code, extra) => (head(&format!("{code} Scripted"), extra, 0), Vec::new(), None, None),
        Reply::Whole => (head("200 OK", "", body.len()), body, None, None),
        Reply::Ranged(range) => {
            let extra = format!("Content-Range: {range}\r\n");
            (head("206 Partial Content", &extra, body.len()), body, None, None)
        }
        Reply::File { cut, stall } => match start {
            Some(start) if start >= body.len() => {
                let extra = format!("Content-Range: bytes */{}\r\n", body.len());
                (head("416 Range Not Satisfiable", &extra, 0), Vec::new(), None, None)
            }
            Some(start) => {
                let extra = format!("Content-Range: bytes {start}-{}/{}\r\n", body.len() - 1, body.len());
                (head("206 Partial Content", &extra, body.len() - start), body[start..].to_vec(), cut, stall)
            }
            None => (head("200 OK", "", body.len()), body, cut, stall),
        },
    };
    let sent = cut.or(stall).unwrap_or(payload.len()).min(payload.len());
    let _ = socket.write_all(head.as_bytes()).await;
    let _ = socket.write_all(&payload[..sent]).await;
    let _ = socket.flush().await;
    if stall.is_some() {
        tokio::time::sleep(Duration::from_secs(30)).await;
    }
    let _ = socket.shutdown().await;
}

/// A unique scratch directory removed on drop.
pub struct TempDir(PathBuf);

impl TempDir {
    pub fn new() -> Self {
        static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let id = NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!("reqwest-resumable-{}-{id}", std::process::id()));
        let _ = std::fs::remove_dir_all(&path);
        std::fs::create_dir_all(&path).unwrap();
        Self(path)
    }

    pub fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// Deterministic, non-repeating-looking bytes.
pub fn content(length: usize) -> Vec<u8> {
    (0..length).map(|index| (index * 31 % 251) as u8).collect()
}

/// The part and its record, as an earlier call would have left them. The record is the
/// documented on-disk format: `{"key", "validator", "total"}`.
pub fn leave(target: &Path, bytes: &[u8], key: &str, validator: Option<&str>, total: Option<u64>) {
    let [part, record] = reqwest_resumable::partial_files(target);
    std::fs::write(part, bytes).unwrap();
    let record_json = serde_json::json!({ "key": key, "validator": validator, "total": total });
    std::fs::write(record, record_json.to_string()).unwrap();
}

pub fn part(target: &Path) -> Vec<u8> {
    std::fs::read(&reqwest_resumable::partial_files(target)[0]).unwrap()
}

pub fn no_partials(target: &Path) -> bool {
    reqwest_resumable::partial_files(target).iter().all(|path| !path.exists())
}
