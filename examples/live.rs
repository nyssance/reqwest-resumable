//! Downloads the last bytes of a real file to check resuming against a real server:
//! `cargo run --example live -- <url> <length> <tail bytes> <output>`.
//!
//! The part is prepared as if an earlier call had stopped `tail` bytes before the end, with the
//! server's current validator recorded, so only the tail travels.

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let [url, length, tail, output] = &args[..] else {
        return Err("usage: live <url> <length> <tail bytes> <output>".into());
    };
    let (length, tail): (u64, u64) = (length.parse()?, tail.parse()?);
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    let client = reqwest::Client::new();
    let head = client.head(url).send().await?;
    let validator = head.headers().get(reqwest::header::ETAG).map(|v| v.to_str().unwrap().to_owned());
    let target = std::path::Path::new(output);
    let [part, record] = reqwest_resumable::partial_files(target);
    std::fs::File::create(&part)?.set_len(length - tail)?;
    let record_json = serde_json::json!({ "key": "", "validator": validator, "total": length });
    std::fs::write(record, record_json.to_string())?;
    let started = std::time::Instant::now();
    let completed = reqwest_resumable::Download::new(url.parse()?).to(&client, target).await?;
    println!("{completed:?} in {:?}", started.elapsed());
    Ok(())
}
