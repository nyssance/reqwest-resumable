mod support;

use reqwest::header::{HeaderName, HeaderValue};
use reqwest_resumable::{Completed, Download, Error, Progress};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use support::*;

const KEY: &str = "sha256:expected";

fn client() -> reqwest::Client {
    // The TLS the live example brings in wants a provider before any client is built.
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    reqwest::Client::builder().no_proxy().build().unwrap()
}

/// Fast enough for tests: silence ends an attempt after 300 ms, three fruitless attempts end the call.
fn download(url: &reqwest::Url) -> Download {
    Download::new(url.clone())
        .key(KEY)
        .stall_timeout(Duration::from_millis(300))
        .give_up_after(3)
        .backoff(Duration::from_millis(1), Duration::from_millis(5))
}

struct Run {
    result: Result<Completed, Error>,
    progress: Vec<u64>,
}

async fn run(download: Download, target: &Path) -> Run {
    let progress = Arc::new(Mutex::new(Vec::new()));
    let sink = progress.clone();
    let result =
        download.on_progress(move |p: Progress| sink.lock().unwrap().push(p.downloaded)).to(&client(), target).await;
    let progress = progress.lock().unwrap().clone();
    Run { result, progress }
}

fn target(tmp: &TempDir) -> PathBuf {
    tmp.path().join("app.tar.gz")
}

fn completed(bytes: usize, resumed: bool) -> Completed {
    Completed { bytes: bytes as u64, resumed }
}

fn range(from: usize, if_range: Option<&str>) -> Seen {
    Seen { range: Some(format!("bytes={from}-")), if_range: if_range.map(str::to_owned) }
}

fn assert_ok(run: &Run, expected: Completed) {
    match &run.result {
        Ok(completed) => assert_eq!(*completed, expected),
        Err(error) => panic!("{error}"),
    }
}

// ── one call ──

#[tokio::test]
async fn an_undisturbed_download_arrives_in_one_piece_and_leaves_nothing_behind() {
    let tmp = TempDir::new();
    let body = content(200_000);
    let server = Server::start(&body, vec![]).await;
    let target = target(&tmp);
    let run = run(download(&server.url), &target).await;
    assert_ok(&run, completed(200_000, false));
    assert_eq!(std::fs::read(&target).unwrap(), body);
    assert!(no_partials(&target));
    assert_eq!(server.seen(), [Seen::default()]);
    assert_eq!(run.progress.first(), Some(&0));
    assert_eq!(run.progress.last(), Some(&200_000));
    assert!(run.progress.windows(2).all(|pair| pair[0] <= pair[1]));
}

#[tokio::test]
async fn a_dropped_connection_continues_from_the_bytes_on_disk() {
    let tmp = TempDir::new();
    let body = content(200_000);
    let server = Server::start(&body, vec![cut(70_000), cut(50_000)]).await;
    let target = target(&tmp);
    let run = run(download(&server.url), &target).await;
    assert_ok(&run, completed(200_000, true));
    assert_eq!(std::fs::read(&target).unwrap(), body);
    assert_eq!(server.seen(), [Seen::default(), range(70_000, Some("\"v1\"")), range(120_000, Some("\"v1\""))]);
    assert!(run.progress.windows(2).all(|pair| pair[0] <= pair[1]), "a continued download never moves backwards");
}

#[tokio::test]
async fn a_stalled_connection_is_abandoned_and_continued() {
    let tmp = TempDir::new();
    let body = content(100_000);
    let server = Server::start(&body, vec![stall(40_000)]).await;
    let target = target(&tmp);
    let run = run(download(&server.url), &target).await;
    assert_ok(&run, completed(100_000, true));
    assert_eq!(std::fs::read(&target).unwrap(), body);
    assert_eq!(server.seen()[1], range(40_000, Some("\"v1\"")));
}

#[tokio::test]
async fn the_target_directory_is_created_and_an_existing_target_replaced() {
    let tmp = TempDir::new();
    let body = content(10_000);
    let server = Server::start(&body, vec![]).await;
    let target = tmp.path().join("nested/dir/app.tar.gz");
    assert_ok(&run(download(&server.url), &target).await, completed(10_000, false));
    std::fs::write(&target, b"an older file").unwrap();
    assert_ok(&run(download(&server.url), &target).await, completed(10_000, false));
    assert_eq!(std::fs::read(&target).unwrap(), body);
}

#[tokio::test]
async fn requests_carry_the_callers_headers_and_ask_for_the_file_unencoded() {
    let tmp = TempDir::new();
    let server = Server::start(&content(1_000), vec![]).await;
    let target = target(&tmp);
    let download = download(&server.url)
        .header(HeaderName::from_static("x-client"), HeaderValue::from_static("test"))
        .header(reqwest::header::ACCEPT_ENCODING, HeaderValue::from_static("gzip"))
        .header(reqwest::header::RANGE, HeaderValue::from_static("bytes=500-"));
    assert_ok(&run(download, &target).await, completed(1_000, false));
    let request = &server.requests()[0];
    assert!(request.contains("x-client: test"), "{request}");
    assert!(request.contains("accept-encoding: identity"), "{request}");
    assert!(!request.contains("gzip") && !request.contains("range:"), "{request}");
}

// ── later calls ──

#[tokio::test]
async fn an_interrupted_download_keeps_its_bytes_and_a_later_call_continues() {
    let tmp = TempDir::new();
    let body = content(200_000);
    let server = Server::start(&body, vec![cut(90_000), UNAVAILABLE]).await;
    let target = target(&tmp);
    let first = run(download(&server.url).give_up_after(1), &target).await;
    match &first.result {
        Err(error @ Error::Interrupted { downloaded: 90_000, .. }) => assert!(error.is_transient()),
        other => panic!("{other:?}"),
    }
    assert_eq!(part(&target), body[..90_000]);
    assert!(!target.exists());

    let second = run(download(&server.url), &target).await;
    assert_ok(&second, completed(200_000, true));
    assert_eq!(std::fs::read(&target).unwrap(), body);
    assert_eq!(server.seen()[2], range(90_000, Some("\"v1\"")));
    assert_eq!(second.progress.first(), Some(&90_000), "progress starts from what the earlier call fetched");
}

#[tokio::test]
async fn bytes_recorded_for_other_content_are_never_continued() {
    let tmp = TempDir::new();
    let body = content(50_000);
    let server = Server::start(&body, vec![]).await;
    let target = target(&tmp);
    leave(&target, &body[..20_000], "sha256:another", Some("\"v1\""), Some(50_000));
    assert_ok(&run(download(&server.url), &target).await, completed(50_000, false));
    assert_eq!(std::fs::read(&target).unwrap(), body);
    assert_eq!(server.seen(), [Seen::default()]);
}

#[tokio::test]
async fn a_part_without_its_record_or_longer_than_announced_is_not_trusted() {
    let tmp = TempDir::new();
    let body = content(50_000);
    let server = Server::start(&body, vec![]).await;
    let target = target(&tmp);
    std::fs::write(&reqwest_resumable::partial_files(&target)[0], &body[..20_000]).unwrap();
    assert_ok(&run(download(&server.url), &target).await, completed(50_000, false));

    leave(&target, &content(60_000), KEY, Some("\"v1\""), Some(50_000));
    assert_ok(&run(download(&server.url), &target).await, completed(50_000, false));
    assert_eq!(std::fs::read(&target).unwrap(), body);
    assert!(server.seen().iter().all(|seen| seen.range.is_none()));
}

#[tokio::test]
async fn a_torn_record_only_costs_a_fresh_start() {
    let tmp = TempDir::new();
    let body = content(30_000);
    let server = Server::start(&body, vec![]).await;
    let target = target(&tmp);
    leave(&target, &body[..10_000], KEY, Some("\"v1\""), Some(30_000));
    std::fs::write(&reqwest_resumable::partial_files(&target)[1], b"{\"key\":\"sha").unwrap();
    assert_ok(&run(download(&server.url), &target).await, completed(30_000, false));
    assert_eq!(server.seen(), [Seen::default()]);
}

#[tokio::test]
async fn a_complete_part_asks_the_network_nothing_or_only_for_confirmation() {
    let tmp = TempDir::new();
    let body = content(10_000);
    let server = Server::start(&body, vec![]).await;
    let target = target(&tmp);
    leave(&target, &body, KEY, Some("\"v1\""), Some(10_000));
    assert_ok(&run(download(&server.url), &target).await, completed(10_000, false));
    assert!(server.seen().is_empty());

    // The length was never announced: the server confirms nothing is left.
    leave(&target, &body, KEY, Some("\"v1\""), None);
    assert_ok(&run(download(&server.url), &target).await, completed(10_000, false));
    assert_eq!(server.seen(), [range(10_000, Some("\"v1\""))]);
    assert_eq!(std::fs::read(&target).unwrap(), body);
}

// ── servers that cannot be trusted ──

#[tokio::test]
async fn a_server_without_range_support_starts_over() {
    let tmp = TempDir::new();
    let body = content(120_000);
    let server = Server::start(&body, vec![cut(30_000), Reply::Whole]).await;
    let target = target(&tmp);
    let run = run(download(&server.url), &target).await;
    assert_ok(&run, completed(120_000, false));
    assert_eq!(std::fs::read(&target).unwrap(), body);
    assert!(run.progress.windows(2).any(|pair| pair[0] > pair[1]), "progress reports the restart");
}

#[tokio::test]
async fn a_replaced_file_is_fetched_whole_instead_of_being_spliced() {
    let tmp = TempDir::new();
    let old = content(120_000);
    let new: Vec<u8> = old.iter().map(|byte| byte ^ 0xff).collect();
    let server = Server::start(&old, vec![cut(30_000), UNAVAILABLE]).await;
    let target = target(&tmp);
    assert!(run(download(&server.url).give_up_after(1), &target).await.result.is_err());
    server.replace(&new, Some("\"v2\""));
    assert_ok(&run(download(&server.url), &target).await, completed(120_000, false));
    assert_eq!(std::fs::read(&target).unwrap(), new);
    assert_eq!(server.seen()[2], range(30_000, Some("\"v1\"")));
}

#[tokio::test]
async fn a_replaced_file_is_noticed_even_when_the_server_ignores_if_range() {
    let tmp = TempDir::new();
    let old = content(120_000);
    let new: Vec<u8> = old.iter().map(|byte| byte ^ 0xff).collect();
    let server = Server::start(&new, vec![]).await;
    server.published.lock().unwrap().etag = Some("\"v2\"");
    server.published.lock().unwrap().ignores_if_range = true;
    let target = target(&tmp);
    leave(&target, &old[..30_000], KEY, Some("\"v1\""), Some(120_000));
    assert_ok(&run(download(&server.url), &target).await, completed(120_000, false));
    assert_eq!(std::fs::read(&target).unwrap(), new);
    assert_eq!(server.seen(), [range(30_000, Some("\"v1\"")), Seen::default()]);

    // The same server and the same file: the range is used.
    leave(&target, &new[..30_000], KEY, Some("\"v2\""), Some(120_000));
    assert_ok(&run(download(&server.url), &target).await, completed(120_000, true));
    assert_eq!(std::fs::read(&target).unwrap(), new);
}

#[tokio::test]
async fn the_modification_date_stands_in_for_a_weak_or_missing_entity_tag() {
    let tmp = TempDir::new();
    let body = content(80_000);
    let server = Server::start(&body, vec![cut(20_000), UNAVAILABLE]).await;
    {
        let mut published = server.published.lock().unwrap();
        published.etag = Some("W/\"weak\"");
        published.last_modified = Some("Mon, 23 Nov 2026 01:45:22 GMT");
    }
    let target = target(&tmp);
    assert!(run(download(&server.url).give_up_after(1), &target).await.result.is_err());
    assert_eq!(server.seen()[1].if_range.as_deref(), Some("Mon, 23 Nov 2026 01:45:22 GMT"));

    // No validator at all: the range is still asked for, and verification has the last word.
    let tmp = TempDir::new();
    let server = Server::start(&body, vec![cut(20_000)]).await;
    server.published.lock().unwrap().etag = None;
    let target = self::target(&tmp);
    assert_ok(&run(download(&server.url), &target).await, completed(80_000, true));
    assert_eq!(server.seen()[1], range(20_000, None));
    assert_eq!(std::fs::read(&target).unwrap(), body);
}

#[tokio::test]
async fn bytes_that_are_not_a_prefix_of_the_file_are_dropped() {
    let body = content(10_000);
    // Longer than the published file.
    let tmp = TempDir::new();
    let target = target(&tmp);
    let server = Server::start(&body, vec![]).await;
    leave(&target, &content(12_000), KEY, Some("\"v1\""), None);
    assert_ok(&run(download(&server.url), &target).await, completed(10_000, false));
    assert_eq!(std::fs::read(&target).unwrap(), body);

    // The server answers another range than the one asked for, another total, or nonsense.
    for answer in ["bytes 0-9999/10000", "bytes 4000-9999/20000", "nonsense"] {
        let server = Server::start(&body, vec![Reply::Ranged(answer)]).await;
        leave(&target, &body[..4_000], KEY, Some("\"v1\""), Some(10_000));
        assert_ok(&run(download(&server.url), &target).await, completed(10_000, false));
        assert_eq!(std::fs::read(&target).unwrap(), body, "{answer}");
    }
}

// ── retrying ──

#[tokio::test]
async fn a_busy_server_is_asked_again_and_a_refusal_is_final() {
    let tmp = TempDir::new();
    let body = content(10_000);
    let target = target(&tmp);
    let server = Server::start(&body, vec![Reply::Status(503, "Retry-After: 0\r\n"), Reply::Status(429, "")]).await;
    assert_ok(&run(download(&server.url), &target).await, completed(10_000, false));
    assert_eq!(server.seen().len(), 3);

    let server = Server::start(&body, vec![Reply::Status(404, "")]).await;
    std::fs::remove_file(&target).unwrap();
    leave(&target, &body[..4_000], KEY, Some("\"v1\""), Some(10_000));
    let run = run(download(&server.url), &target).await;
    match &run.result {
        Err(error @ Error::Status(status)) => {
            assert_eq!(status.as_u16(), 404);
            assert!(!error.is_transient());
        }
        other => panic!("{other:?}"),
    }
    assert_eq!(server.seen().len(), 1, "a refusal is not retried");
    assert_eq!(part(&target), body[..4_000], "the bytes outlive a refusal");
}

#[tokio::test]
async fn attempts_that_bring_nothing_end_the_call_but_progress_keeps_it_going() {
    let body = content(60_000);
    let tmp = TempDir::new();
    let target = target(&tmp);
    let server = Server::start(&body, (0..5).map(|_| Reply::Status(503, "")).collect()).await;
    let run_ = run(download(&server.url), &target).await;
    assert!(
        matches!(&run_.result, Err(Error::Interrupted { reason, .. }) if reason.contains("503")),
        "{:?}",
        run_.result
    );
    assert_eq!(server.seen().len(), 3);

    // Six interruptions, twice the patience, but every attempt brings bytes.
    let tmp = TempDir::new();
    let target = self::target(&tmp);
    let server = Server::start(&body, (0..6).map(|_| cut(10_000)).collect()).await;
    assert_ok(&run(download(&server.url), &target).await, completed(60_000, true));
    assert_eq!(std::fs::read(&target).unwrap(), body);
}

#[tokio::test]
async fn an_unreachable_server_interrupts_and_keeps_the_bytes() {
    let tmp = TempDir::new();
    let target = target(&tmp);
    leave(&target, b"kept", KEY, None, Some(100));
    let run = run(download(&Server::unreachable().await), &target).await;
    assert!(matches!(run.result, Err(Error::Interrupted { downloaded: 4, .. })), "{:?}", run.result);
    assert_eq!(part(&target), b"kept");
}

// ── verification ──

type Shown = Arc<Mutex<Vec<Vec<u8>>>>;

/// Rejects the first `rejections` files it is shown, and keeps what it was shown.
fn rejecting(download: Download, rejections: usize) -> (Download, Shown) {
    let shown = Shown::default();
    let sink = shown.clone();
    let download = download.verify(move |file| {
        let mut bytes = Vec::new();
        std::io::Read::read_to_end(file, &mut bytes)?;
        let mut shown = sink.lock().unwrap();
        shown.push(bytes);
        if shown.len() > rejections { Ok(()) } else { Err("bad signature".into()) }
    });
    (download, shown)
}

#[tokio::test]
async fn verification_reads_the_whole_file_before_it_reaches_the_target() {
    let tmp = TempDir::new();
    let body = content(50_000);
    let server = Server::start(&body, vec![cut(20_000)]).await;
    let target = target(&tmp);
    let (download, shown) = rejecting(download(&server.url), 0);
    assert_ok(&run(download, &target).await, completed(50_000, true));
    assert_eq!(*shown.lock().unwrap(), std::slice::from_ref(&body), "read from the start, after the last byte");
    assert_eq!(std::fs::read(&target).unwrap(), body);
}

#[tokio::test]
async fn a_file_rejected_in_one_piece_is_final_and_nothing_of_it_is_kept() {
    let tmp = TempDir::new();
    let body = content(50_000);
    let server = Server::start(&body, vec![]).await;
    let target = target(&tmp);
    let (download, shown) = rejecting(download(&server.url), 1);
    let run = run(download, &target).await;
    assert!(matches!(&run.result, Err(Error::Rejected(reason)) if reason.to_string() == "bad signature"));
    assert_eq!(shown.lock().unwrap().len(), 1);
    assert_eq!(server.seen().len(), 1, "it is not fetched again");
    assert!(!target.exists() && no_partials(&target));
}

#[tokio::test]
async fn a_rejected_file_made_of_pieces_is_fetched_once_more_in_one_piece() {
    let tmp = TempDir::new();
    let body = content(50_000);
    let target = target(&tmp);
    // The bytes an earlier call left are not the file's: the spliced file cannot verify.
    let server = Server::start(&body, vec![]).await;
    leave(&target, &[0u8; 20_000], KEY, Some("\"v1\""), Some(50_000));
    let (verified, shown) = rejecting(download(&server.url), 1);
    assert_ok(&run(verified, &target).await, completed(50_000, false));
    assert_eq!(std::fs::read(&target).unwrap(), body);
    assert_eq!(shown.lock().unwrap().len(), 2);
    assert_eq!(server.seen(), [range(20_000, Some("\"v1\"")), Seen::default()]);

    // Still rejected in one piece: no third fetch.
    let server = Server::start(&body, vec![]).await;
    std::fs::remove_file(&target).unwrap();
    leave(&target, &[0u8; 20_000], KEY, Some("\"v1\""), Some(50_000));
    let (verified, shown) = rejecting(download(&server.url), 2);
    assert!(matches!(run(verified, &target).await.result, Err(Error::Rejected(_))));
    assert_eq!(shown.lock().unwrap().len(), 2);
    assert_eq!(server.seen().len(), 2);
    assert!(!target.exists() && no_partials(&target));
}

// ── one writer ──

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_second_download_of_the_same_target_is_refused_while_the_first_runs() {
    let tmp = TempDir::new();
    let body = content(40_000);
    let server = Server::start(&body, vec![stall(10_000)]).await;
    let target = target(&tmp);
    let first = tokio::spawn({
        let (download, target) = (download(&server.url), target.clone());
        async move { run(download, &target).await.result }
    });
    while server.seen().is_empty() {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let second = run(download(&server.url), &target).await;
    assert!(matches!(&second.result, Err(error @ Error::Busy) if error.is_transient()), "{:?}", second.result);
    assert_eq!(first.await.unwrap().unwrap(), completed(40_000, true));
    assert_eq!(std::fs::read(&target).unwrap(), body);

    // Once the first is done, the target is free again.
    assert_ok(&run(download(&server.url), &target).await, completed(40_000, false));
}

// ── the files on disk ──

#[test]
fn partial_files_sit_beside_the_target_and_are_recognised() {
    let target = Path::new("/cache/app.tar.gz");
    let [part, record] = reqwest_resumable::partial_files(target);
    assert_eq!(part, Path::new("/cache/app.tar.gz.part"));
    assert_eq!(record, Path::new("/cache/app.tar.gz.part.json"));
    assert!(reqwest_resumable::is_partial_file(&part) && reqwest_resumable::is_partial_file(&record));
    for other in ["/cache/app.tar.gz", "/cache/.part", "/cache/.part.json", "/cache/app.partial"] {
        assert!(!reqwest_resumable::is_partial_file(Path::new(other)), "{other}");
    }
}

#[test]
fn discard_forgets_an_unfinished_download_and_tolerates_none() {
    let tmp = TempDir::new();
    let target = target(&tmp);
    reqwest_resumable::discard(&target).unwrap();
    leave(&target, b"bytes", KEY, None, None);
    std::fs::write(&target, b"finished").unwrap();
    reqwest_resumable::discard(&target).unwrap();
    assert!(no_partials(&target));
    assert_eq!(std::fs::read(&target).unwrap(), b"finished", "a finished file is not the download's to remove");
}
