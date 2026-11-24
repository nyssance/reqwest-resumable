# reqwest-resumable

Resumable downloads to a file with [`reqwest`](https://crates.io/crates/reqwest): a download that
breaks off continues from the bytes on disk, now or after a restart, and never splices a file that
changed on the server.

```rust
let client = reqwest::Client::new();
reqwest_resumable::Download::new("https://example.com/app.tar.gz".parse()?)
    .key("sha256:9f86d081884c7d65")
    .on_progress(|progress| println!("{} of {:?}", progress.downloaded, progress.total))
    .verify(|file| check_signature(file))
    .to(&client, "app.tar.gz")
    .await?;
```

## What it does

- **Streams to disk.** The file is written to `<target>.part`, never held in memory, and moved to the
  target only once it is complete and, with [`verify`], accepted.
- **Continues anywhere.** Interrupted by the network, a silent connection, a crash or the process
  exiting, the next call continues with `Range` and `If-Range`, in the same process or a later one.
- **No deadline for the whole file.** A connection silent for `stall_timeout` (30 s) is dropped and
  the transfer continues with exponential, jittered backoff for as long as attempts bring new bytes.
  It gives up only after `give_up_after` (5) attempts in a row bring nothing, and keeps what arrived.
- **Honours the server.** `5xx`, `408`, `425` and `429` are asked again, after `Retry-After` in
  either form; any other refusal is returned at once as `Error::Status`.
- **One writer.** The part is locked: a second download of the same target, in this process or
  another, returns `Error::Busy`.

## When it starts over

Resuming is an optimisation, never a reason to trust bytes. The download starts from zero when:

- the bytes on disk were recorded under another `key`, have no record, or are longer than announced;
- the server ignores `Range`, answers another range, or announces another length;
- the server's `ETag` or `Last-Modified` differs from the recorded one. This is checked on the answer
  as well, because some servers answer `206` whatever `If-Range` says;
- the bytes on disk are not a prefix of the file (`416` with another length).

A file assembled from several responses that `verify` rejects is fetched once more in one piece; one
rejected in one piece is removed and returned as `Error::Rejected`.

## On disk

| File | |
| --- | --- |
| `<target>.part` | the bytes so far |
| `<target>.part.json` | `{"key", "validator", "total"}`: what they belong to |

A torn or unreadable record only makes the next call start from zero. `partial_files(target)`,
`is_partial_file(path)` and `discard(target)` let an application find and clean up unfinished
downloads.

## TLS

The crate enables no `reqwest` features: TLS, proxies and redirects are whatever the `Client` you
pass is built with.

## License

Licensed under either of [Apache License, Version 2.0](LICENSE-APACHE) or [MIT license](LICENSE-MIT)
at your option.

[`verify`]: https://docs.rs/reqwest-resumable/latest/reqwest_resumable/struct.Download.html#method.verify
