//! One download: the locked `.part` file, its record, and the requests that fill it.

use crate::http::{self, Range};
use crate::{Completed, Download, Error, Progress, VerifyHook};
use reqwest::header::{ACCEPT_ENCODING, HeaderMap, HeaderValue, IF_RANGE, RANGE};
use reqwest::{Client, StatusCode};
use serde::{Deserialize, Serialize};
use std::io::{self, Seek, SeekFrom};
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::io::{AsyncSeekExt, AsyncWriteExt};

type BoxError = Box<dyn std::error::Error + Send + Sync>;

/// What the bytes in `.part` belong to.
#[derive(Debug, Default, Serialize, Deserialize)]
struct Record {
    key: String,
    validator: Option<String>,
    total: Option<u64>,
}

enum Step {
    Complete,
    Retry { reason: String, wait: Option<Duration> },
}

fn retry(reason: impl Into<String>) -> Result<Step, Error> {
    Ok(Step::Retry { reason: reason.into(), wait: None })
}

fn io(path: &Path) -> impl FnOnce(io::Error) -> Error + '_ {
    move |source| Error::Io { path: path.to_owned(), source }
}

pub async fn run(download: Download, client: &Client, target: &Path) -> Result<Completed, Error> {
    let [part, record] = crate::partial_files(target);
    if let Some(parent) = target.parent().filter(|parent| !parent.as_os_str().is_empty()) {
        tokio::fs::create_dir_all(parent).await.map_err(io(parent))?;
    }
    let file = open_locked(&part)?;
    let mut transfer = Transfer {
        download: &download,
        client,
        part,
        record,
        file: Some(tokio::fs::File::from_std(file)),
        offset: 0,
        pieces: 0,
        saved: Record::default(),
    };
    match transfer.complete().await {
        Ok(()) => transfer.finish(target).await,
        Err(error) => {
            // Nothing worth continuing: no empty `.part` stays behind.
            if transfer.offset == 0 {
                transfer.abandon().await;
            }
            Err(error)
        }
    }
}

/// The `.part` file, held exclusively for the whole download.
fn open_locked(part: &Path) -> Result<std::fs::File, Error> {
    let file =
        std::fs::OpenOptions::new().read(true).write(true).create(true).truncate(false).open(part).map_err(io(part))?;
    match file.try_lock() {
        Ok(()) => Ok(file),
        Err(std::fs::TryLockError::WouldBlock) => Err(Error::Busy),
        Err(std::fs::TryLockError::Error(error)) if error.kind() == io::ErrorKind::Unsupported => {
            log::warn!("{} cannot be locked on this file system; downloading without a lock", part.display());
            Ok(file)
        }
        Err(std::fs::TryLockError::Error(error)) => Err(io(part)(error)),
    }
}

struct Transfer<'a> {
    download: &'a Download,
    client: &'a Client,
    part: PathBuf,
    record: PathBuf,
    /// Taken only while verification reads it on a blocking thread.
    file: Option<tokio::fs::File>,
    /// The bytes on disk.
    offset: u64,
    /// The responses, and the earlier call if any, those bytes came from.
    pieces: u32,
    saved: Record,
}

impl Transfer<'_> {
    fn file(&mut self) -> &mut tokio::fs::File {
        self.file.as_mut().expect("the part file is open")
    }

    /// Fills the part until it is complete and, with a check, verified.
    async fn complete(&mut self) -> Result<(), Error> {
        self.load().await?;
        let mut again = true;
        loop {
            self.fetch().await?;
            let Some(verify) = self.download.verify.clone() else { return Ok(()) };
            let Err(reason) = self.verify(verify).await? else { return Ok(()) };
            let assembled = self.pieces > 1;
            self.restart().await?;
            if !(assembled && again) {
                return Err(Error::Rejected(reason));
            }
            // Pieces fetched at different times may not have belonged together.
            log::warn!("{} did not verify ({reason}); fetching it once more in one piece", self.download.url);
            again = false;
        }
    }

    /// Removes the part and its record.
    async fn abandon(mut self) {
        // Closed first: Windows does not remove an open file.
        drop(self.file.take());
        for path in [&self.part, &self.record] {
            match tokio::fs::remove_file(path).await {
                Err(error) if error.kind() != io::ErrorKind::NotFound => {
                    log::warn!("cannot remove {}: {error}", path.display());
                }
                _ => {}
            }
        }
    }

    /// Adopts what an earlier call left, if it belongs to this content.
    async fn load(&mut self) -> Result<(), Error> {
        let saved = match tokio::fs::read(&self.record).await {
            Ok(bytes) => serde_json::from_slice::<Record>(&bytes).ok(),
            Err(_) => None,
        };
        let length = self.file().metadata().await.map_err(io(&self.part))?.len();
        match saved {
            Some(saved)
                if length > 0 && saved.key == self.download.key && saved.total.is_none_or(|total| length <= total) =>
            {
                self.offset = length;
                self.pieces = 1;
                self.saved = saved;
                Ok(())
            }
            _ => self.restart().await,
        }
    }

    /// Forgets everything on disk; the next request asks for the whole file.
    async fn restart(&mut self) -> Result<(), Error> {
        let part = self.part.clone();
        self.file().set_len(0).await.map_err(io(&part))?;
        match tokio::fs::remove_file(&self.record).await {
            Err(error) if error.kind() != io::ErrorKind::NotFound => return Err(io(&self.record)(error)),
            _ => {}
        }
        self.offset = 0;
        self.pieces = 0;
        self.saved = Record::default();
        Ok(())
    }

    /// The record is in place before the first byte it describes. It is written directly: a record
    /// torn by a crash does not parse, which only makes the next call start from zero.
    async fn save_record(&self) -> Result<(), Error> {
        let text = serde_json::to_vec(&self.saved).map_err(|error| io(&self.record)(io::Error::other(error)))?;
        tokio::fs::write(&self.record, text).await.map_err(io(&self.record))
    }

    fn report(&self) {
        if let Some(progress) = &self.download.progress {
            progress(Progress { downloaded: self.offset, total: self.saved.total });
        }
    }

    /// The response describes another version of the file than the bytes on disk came from.
    fn replaced(&self, headers: &HeaderMap) -> bool {
        matches!((&self.saved.validator, http::validator(headers)), (Some(saved), Some(current)) if *saved != current)
    }

    /// Attempts until the file is complete or attempts stop bringing bytes.
    async fn fetch(&mut self) -> Result<(), Error> {
        let policy = self.download.policy.clone();
        let mut fruitless = 0;
        loop {
            let before = self.offset;
            match self.attempt().await? {
                Step::Complete => return Ok(()),
                Step::Retry { reason, wait } => {
                    fruitless = if self.offset > before { 0 } else { fruitless + 1 };
                    if fruitless >= policy.give_up_after {
                        return Err(Error::Interrupted { downloaded: self.offset, reason });
                    }
                    let noise =
                        SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |elapsed| elapsed.subsec_nanos());
                    let pause = wait
                        .unwrap_or_else(|| http::backoff(policy.backoff, policy.backoff_limit, fruitless, noise))
                        .min(policy.backoff_limit);
                    log::info!(
                        "{} interrupted at {} bytes: {reason}; retrying in {pause:?}",
                        self.download.url,
                        self.offset
                    );
                    tokio::time::sleep(pause).await;
                }
            }
        }
    }

    /// One request: the file is complete, or there is a reason to try again, or an error that
    /// trying again cannot cure.
    async fn attempt(&mut self) -> Result<Step, Error> {
        if self.offset > 0 && self.saved.total == Some(self.offset) {
            return Ok(Step::Complete);
        }
        let mut headers = self.download.headers.clone();
        // Byte offsets must be offsets into the file itself, not into an encoding of it.
        headers.insert(ACCEPT_ENCODING, HeaderValue::from_static("identity"));
        headers.remove(RANGE);
        headers.remove(IF_RANGE);
        if self.offset > 0 {
            let range = HeaderValue::from_str(&format!("bytes={}-", self.offset)).expect("a range is ASCII");
            headers.insert(RANGE, range);
            if let Some(validator) = self.saved.validator.as_deref().and_then(|v| HeaderValue::from_str(v).ok()) {
                headers.insert(IF_RANGE, validator);
            }
        }
        let stall = self.download.policy.stall;
        let request = self.client.get(self.download.url.clone()).headers(headers);
        let mut response = match tokio::time::timeout(stall, request.send()).await {
            Err(_) => return retry(format!("the server did not answer within {stall:?}")),
            Ok(Err(error)) if error.is_builder() || error.is_redirect() => return Err(Error::Request(error)),
            Ok(Err(error)) => return retry(http::describe(&error)),
            Ok(Ok(response)) => response,
        };

        let status = response.status();
        let resuming = self.offset > 0;
        match status {
            StatusCode::PARTIAL_CONTENT | StatusCode::RANGE_NOT_SATISFIABLE
                if resuming && self.replaced(response.headers()) =>
            {
                self.restart().await?;
                return retry("the file changed on the server");
            }
            StatusCode::PARTIAL_CONTENT if resuming => match http::content_range(response.headers()) {
                Some(Range::Part { start, total })
                    if start == self.offset && http::consistent(self.saved.total, total, self.offset) =>
                {
                    if total.is_some() && self.saved.total != total {
                        self.saved.total = total;
                        self.save_record().await?;
                    }
                }
                _ => {
                    self.restart().await?;
                    return retry("the server answered with another range");
                }
            },
            StatusCode::OK => {
                // The whole file: a first request, a server without range support, or a file that
                // changed since the bytes on disk were fetched.
                self.restart().await?;
                self.saved = Record {
                    key: self.download.key.clone(),
                    validator: http::validator(response.headers()),
                    total: response.content_length(),
                };
                self.save_record().await?;
            }
            StatusCode::RANGE_NOT_SATISFIABLE if resuming => {
                if http::content_range(response.headers()) == Some(Range::Unsatisfied { total: self.offset }) {
                    return Ok(Step::Complete);
                }
                self.restart().await?;
                return retry("the bytes on disk are not a prefix of the file");
            }
            status if http::transient(status) => {
                let wait = http::retry_after(response.headers(), SystemTime::now());
                return Ok(Step::Retry { reason: format!("the server answered {status}"), wait });
            }
            status => return Err(Error::Status(status)),
        }

        let total = self.saved.total;
        self.report();
        let offset = self.offset;
        let part = self.part.clone();
        self.file().seek(SeekFrom::Start(offset)).await.map_err(io(&part))?;
        let mut writer =
            tokio::io::BufWriter::with_capacity(1 << 20, self.file.as_mut().expect("the part file is open"));
        let mut contributed = false;
        let interruption = loop {
            let chunk = match tokio::time::timeout(stall, response.chunk()).await {
                Err(_) => break Some(format!("no data arrived for {stall:?}")),
                Ok(Err(error)) => break Some(http::describe(&error)),
                Ok(Ok(None)) => break None,
                Ok(Ok(Some(chunk))) => chunk,
            };
            let length = chunk.len() as u64;
            if total.is_some_and(|total| self.offset + length > total) {
                drop(writer);
                self.restart().await?;
                return retry("the server sent more data than it announced");
            }
            writer.write_all(&chunk).await.map_err(io(&part))?;
            self.offset += length;
            if !contributed && length > 0 {
                contributed = true;
                self.pieces += 1;
            }
            if let Some(progress) = &self.download.progress {
                progress(Progress { downloaded: self.offset, total });
            }
        };
        // Whatever arrived is on disk before the next attempt or call measures the file.
        writer.flush().await.map_err(io(&part))?;
        drop(writer);
        match interruption {
            Some(reason) => retry(reason),
            None if total.is_some_and(|total| self.offset < total) => retry("the connection closed early"),
            None => Ok(Step::Complete),
        }
    }

    /// Hands the complete file to the caller's check, read from its start, on a blocking thread.
    async fn verify(&mut self, hook: VerifyHook) -> Result<Result<(), BoxError>, Error> {
        let file = self.file.take().expect("the part file is open").into_std().await;
        let part = self.part.clone();
        let outcome = tokio::task::spawn_blocking(move || {
            let mut file = file;
            let verdict = file.seek(SeekFrom::Start(0)).map(|_| hook(&mut file));
            (file, verdict)
        })
        .await;
        let (file, verdict) = outcome.map_err(|error| io(&part)(io::Error::other(error)))?;
        self.file = Some(tokio::fs::File::from_std(file));
        verdict.map_err(io(&part))
    }

    /// The complete file reaches the disk, then the target.
    async fn finish(mut self, target: &Path) -> Result<Completed, Error> {
        let file = self.file.take().expect("the part file is open");
        file.sync_all().await.map_err(io(&self.part))?;
        // Releases the lock: the part is about to be renamed, which Windows refuses on an open file.
        drop(file);
        tokio::fs::rename(&self.part, target).await.map_err(io(target))?;
        match tokio::fs::remove_file(&self.record).await {
            Err(error) if error.kind() != io::ErrorKind::NotFound => return Err(io(&self.record)(error)),
            _ => {}
        }
        Ok(Completed { bytes: self.offset, resumed: self.pieces > 1 })
    }
}
