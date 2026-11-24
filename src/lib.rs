//! Resumable downloads to a file, with [`reqwest`].
//!
//! A download is written to `<target>.part`. Beside it, `<target>.part.json` records what the bytes
//! belong to: the caller's [`key`](Download::key) for the content, the `ETag` or `Last-Modified`
//! the server sent, and the length it announced. When the transfer is interrupted (by the network,
//! by a connection that goes silent, by a crash or by the process exiting) the next call continues
//! from the bytes on disk with `Range` and `If-Range`, in the same process or a later one. Only a
//! complete file that passes the caller's [`verify`](Download::verify) is moved to the target.
//!
//! Resuming is an optimisation, never a reason to trust bytes. Every doubt makes the download start
//! from zero: bytes recorded under another key, a server that ignores the range or answers another
//! one, another length, or another validator. The validator is compared on the answer too, because
//! some servers answer `206` whatever `If-Range` says. A file assembled from several responses that
//! fails verification is fetched once more in one piece.
//!
//! There is no deadline for the whole download. A connection that stays silent for
//! [`stall_timeout`](Download::stall_timeout) is dropped and the transfer continues, with
//! exponential backoff, for as long as attempts bring new bytes. The transfer gives up only after
//! [`give_up_after`](Download::give_up_after) attempts in a row bring nothing, and then keeps what
//! arrived.
//!
//! ```no_run
//! # async fn run() -> Result<(), reqwest_resumable::Error> {
//! let client = reqwest::Client::new();
//! let url = "https://example.com/app.tar.gz".parse().unwrap();
//! reqwest_resumable::Download::new(url)
//!     .key("sha256:9f86d081884c7d65")
//!     .on_progress(|progress| println!("{} of {:?}", progress.downloaded, progress.total))
//!     .to(&client, "app.tar.gz")
//!     .await?;
//! # Ok(()) }
//! ```
//!
//! Two calls for the same target never write at once: the second returns [`Error::Busy`], in the
//! same process or another.

mod http;
mod transfer;

use reqwest::header::{HeaderMap, HeaderName, HeaderValue};
use reqwest::{Client, StatusCode, Url};
use std::fmt;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

/// How far a download has come.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Progress {
    /// The bytes on disk. They decrease when a download cannot be continued and starts over.
    pub downloaded: u64,
    /// The length, once the server announced it.
    pub total: Option<u64>,
}

/// A finished download.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Completed {
    /// The length of the file at the target.
    pub bytes: u64,
    /// The file was assembled from more than one response.
    pub resumed: bool,
}

/// Why a download did not finish.
#[derive(Debug)]
#[non_exhaustive]
pub enum Error {
    /// The transfer broke off. The bytes on disk are kept, and the next call continues from them.
    Interrupted { downloaded: u64, reason: String },
    /// The server refused the download; asking again will not change that by itself.
    Status(StatusCode),
    /// The complete file did not pass [`verify`](Download::verify) and was removed.
    Rejected(Box<dyn std::error::Error + Send + Sync>),
    /// Another download of the same target is running, in this process or another.
    Busy,
    /// The request could not be built, or following a redirect failed.
    Request(reqwest::Error),
    /// The file system failed.
    Io { path: PathBuf, source: io::Error },
}

impl Error {
    /// The download can succeed later without anything changing: a call after a while is worthwhile.
    pub fn is_transient(&self) -> bool {
        matches!(self, Self::Interrupted { .. } | Self::Busy)
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Interrupted { downloaded, reason } => {
                write!(f, "the download was interrupted at {downloaded} bytes: {reason}")
            }
            Self::Status(status) => write!(f, "the server refused the download: {status}"),
            Self::Rejected(reason) => write!(f, "the downloaded file did not verify: {reason}"),
            Self::Busy => f.write_str("another download of the same file is running"),
            Self::Request(error) => write!(f, "the request failed: {}", http::describe(error)),
            Self::Io { path, source } => write!(f, "cannot update {}: {source}", path.display()),
        }
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Rejected(reason) => Some(reason.as_ref()),
            Self::Request(error) => Some(error),
            Self::Io { source, .. } => Some(source),
            _ => None,
        }
    }
}

type ProgressHook = Arc<dyn Fn(Progress) + Send + Sync>;
type VerifyHook = Arc<dyn Fn(&mut std::fs::File) -> Result<(), Box<dyn std::error::Error + Send + Sync>> + Send + Sync>;

#[derive(Debug, Clone)]
pub(crate) struct Policy {
    pub stall: Duration,
    pub give_up_after: u32,
    pub backoff: Duration,
    pub backoff_limit: Duration,
}

/// One file to download. Configure it, then call [`to`](Self::to).
#[derive(Clone)]
pub struct Download {
    url: Url,
    headers: HeaderMap,
    key: String,
    policy: Policy,
    progress: Option<ProgressHook>,
    verify: Option<VerifyHook>,
}

impl fmt::Debug for Download {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Download").field("url", &self.url).field("key", &self.key).finish_non_exhaustive()
    }
}

impl Download {
    pub fn new(url: Url) -> Self {
        Self {
            url,
            headers: HeaderMap::new(),
            key: String::new(),
            policy: Policy {
                stall: Duration::from_secs(30),
                give_up_after: 5,
                backoff: Duration::from_secs(1),
                backoff_limit: Duration::from_secs(30),
            },
            progress: None,
            verify: None,
        }
    }

    /// What the content is expected to be, for example its hash or signature. Bytes on disk that
    /// were recorded under another key are never continued. Without a key, only the server's
    /// validator and length decide whether bytes on disk are continued.
    pub fn key(mut self, key: impl Into<String>) -> Self {
        self.key = key.into();
        self
    }

    /// A header for every request. `Range`, `If-Range` and `Accept-Encoding` are the download's own.
    pub fn header(mut self, name: HeaderName, value: HeaderValue) -> Self {
        self.headers.insert(name, value);
        self
    }

    /// Headers for every request, replacing earlier ones.
    pub fn headers(mut self, headers: HeaderMap) -> Self {
        self.headers = headers;
        self
    }

    /// Called as bytes reach the disk, and when a download starts over.
    pub fn on_progress(mut self, hook: impl Fn(Progress) + Send + Sync + 'static) -> Self {
        self.progress = Some(Arc::new(hook));
        self
    }

    /// Checks the complete file, read from its start, before it is moved to the target. It runs on
    /// a blocking thread. A file it rejects is removed, and fetched once more in one piece if it was
    /// assembled from several responses.
    pub fn verify(
        mut self,
        hook: impl Fn(&mut std::fs::File) -> Result<(), Box<dyn std::error::Error + Send + Sync>> + Send + Sync + 'static,
    ) -> Self {
        self.verify = Some(Arc::new(hook));
        self
    }

    /// The longest wait for response headers or for the next piece of the body (default 30 s).
    pub fn stall_timeout(mut self, timeout: Duration) -> Self {
        self.policy.stall = timeout;
        self
    }

    /// Consecutive attempts that bring no new byte before the download gives up with
    /// [`Error::Interrupted`] (default 5). An attempt that brings bytes resets the count.
    pub fn give_up_after(mut self, attempts: u32) -> Self {
        self.policy.give_up_after = attempts.max(1);
        self
    }

    /// The wait before the first retry, doubling up to `limit` (defaults 1 s and 30 s). A
    /// `Retry-After` from the server is honoured up to `limit`.
    pub fn backoff(mut self, initial: Duration, limit: Duration) -> Self {
        self.policy.backoff = initial;
        self.policy.backoff_limit = limit.max(initial);
        self
    }

    /// Downloads to `target`, continuing an earlier download of it.
    pub async fn to(self, client: &Client, target: impl AsRef<Path>) -> Result<Completed, Error> {
        transfer::run(self, client, target.as_ref()).await
    }
}

/// The unfinished download of `target` and its record.
pub fn partial_files(target: &Path) -> [PathBuf; 2] {
    let with = |suffix: &str| {
        let mut name = target.as_os_str().to_owned();
        name.push(suffix);
        PathBuf::from(name)
    };
    [with(PART_SUFFIX), with(RECORD_SUFFIX)]
}

/// Whether `path` is an unfinished download or its record.
pub fn is_partial_file(path: &Path) -> bool {
    path.file_name().and_then(|name| name.to_str()).is_some_and(|name| {
        (name.ends_with(PART_SUFFIX) && name.len() > PART_SUFFIX.len())
            || (name.ends_with(RECORD_SUFFIX) && name.len() > RECORD_SUFFIX.len())
    })
}

/// Forgets the unfinished download of `target`. A missing download is not an error.
pub fn discard(target: &Path) -> io::Result<()> {
    for path in partial_files(target) {
        match std::fs::remove_file(&path) {
            Err(error) if error.kind() != io::ErrorKind::NotFound => return Err(error),
            _ => {}
        }
    }
    Ok(())
}

const PART_SUFFIX: &str = ".part";
const RECORD_SUFFIX: &str = ".part.json";
