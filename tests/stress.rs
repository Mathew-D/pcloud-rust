//! Stress tests: concurrency, throughput, and large payloads.
//! All network tests run against the in-process mock server — no external deps.

mod common;

use common::{Handler, MockResponse, MockServer};
use pcloudrs::api::Client;
use pcloudrs::db::Db;
use pcloudrs::sync::remote::upsert_metadata;
use pcloudrs::api::Metadata;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

static COUNTER: AtomicU64 = AtomicU64::new(0);

fn ok_handler() -> Handler {
    Arc::new(|req| {
        if req.endpoint == "/uploadfile" {
            return MockResponse::ok_json(&serde_json::json!({
                "metadata": [{
                    "fileid": 1, "name": "x", "isfolder": false,
                    "size": req.body.len() as u64
                }]
            }));
        }
        MockResponse::ok_json(&serde_json::json!({
            "diffid": 1, "entries": [], "metadata": {"contents": []},
            "userid": 1, "auth": "t"
        }))
    })
}

#[tokio::test]
async fn stress_concurrent_uploads() {
    const N: usize = 64;
    let srv = MockServer::spawn(ok_handler()).await;
    let c = Client::with_auth(&format!("http://{}", srv.addr), "tok").unwrap();
    let data = vec![0xABu8; 4096];
    let mut handles = Vec::new();
    for i in 0..N {
        let c = c.clone();
        let d = data.clone();
        handles.push(tokio::spawn(async move {
            c.upload_file(0, &format!("f{}.bin", i), d, None, None)
                .await
                .map(|m| m.size)
        }));
    }
    let mut ok = 0;
    for h in handles {
        if h.await.unwrap().is_ok() {
            ok += 1;
        }
    }
    assert_eq!(ok, N, "all {} uploads should succeed", N);
    assert_eq!(srv.seen().len(), N);
}

#[tokio::test]
async fn stress_mixed_concurrent_calls() {
    const N: usize = 40;
    let srv = MockServer::spawn(ok_handler()).await;
    let c = Client::new(&format!("http://{}", srv.addr)).unwrap();
    let mut handles = Vec::new();
    for i in 0..N {
        let c = c.clone();
        handles.push(tokio::spawn(async move {
            match i % 3 {
                0 => c.diff(1, 10, false).await.map(|_| ()),
                1 => c.list_folder(Some(0), false).await.map(|_| ()),
                _ => c.userinfo(None, None, None).await.map(|_| ()),
            }
        }));
    }
    for h in handles {
        h.await.unwrap().unwrap();
    }
    assert_eq!(srv.seen().len(), N);
}

#[tokio::test]
async fn stress_sequential_throughput() {
    let srv = MockServer::spawn(ok_handler()).await;
    let c = Client::new(&format!("http://{}", srv.addr)).unwrap();
    const N: usize = 300;
    let t = std::time::Instant::now();
    for _ in 0..N {
        c.diff(1, 1, false).await.unwrap();
    }
    let el = t.elapsed();
    eprintln!("{} sequential diff calls in {:?} ({:.0}/s)", N, el, N as f64 / el.as_secs_f64());
    assert_eq!(srv.seen().len(), N);
}

#[tokio::test]
async fn stress_large_upload_8mib() {
    let srv = MockServer::spawn(ok_handler()).await;
    let c = Client::with_auth(&format!("http://{}", srv.addr), "tok").unwrap();
    let data = vec![0xCDu8; 8 * 1024 * 1024];
    let t = std::time::Instant::now();
    let md = c.upload_file(0, "big.bin", data, None, None).await.unwrap();
    // Mock echoes total request body size (multipart framing included).
    let sent = srv.seen()[0].body.len() as u64;
    assert_eq!(md.size, Some(sent));
    assert!(sent > 8 * 1024 * 1024);
    eprintln!("8MiB upload in {:?}", t.elapsed());
}

#[tokio::test]
async fn stress_large_json_response() {
    // diff returning 5000 entries in one page.
    let entries: Vec<serde_json::Value> = (0..5000)
        .map(|i| {
            serde_json::json!({
                "diffid": i, "time": 1700000000 + i, "event": "new",
                "metadata": {
                    "fileid": 100000 + i, "parentfolderid": 0,
                    "name": format!("e{}.dat", i), "isfolder": false,
                    "size": i, "hash": i, "created": 1, "modified": 2
                }
            })
        })
        .collect();
    let body = serde_json::json!({"result": 0, "diffid": 9999, "entries": entries});
    let body_str = body.to_string();
    let srv = MockServer::spawn(Arc::new(move |_| {
        MockResponse::json(200, &body_str)
    }))
    .await;
    let c = Client::new(&format!("http://{}", srv.addr)).unwrap();
    let res = c.diff(0, 10000, false).await.unwrap();
    assert_eq!(res.entries.len(), 5000);
    assert_eq!(res.diffid, 9999);
}

#[test]
fn stress_concurrent_db_upserts() {
    // Db serializes via Mutex; hammer it from multiple threads.
    let dir = std::env::temp_dir().join(format!(
        "pcloudrs-stress-db-{}-{}",
        std::process::id(),
        COUNTER.fetch_add(1, Ordering::Relaxed)
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let db = Arc::new(Db::open(&dir.join("data.db")).unwrap());
    const THREADS: usize = 8;
    const PER_THREAD: u64 = 2500;
    let mut handles = Vec::new();
    for t in 0..THREADS {
        let db = db.clone();
        handles.push(std::thread::spawn(move || {
            for i in 0..PER_THREAD {
                let fid = (t as u64) * PER_THREAD + i + 1;
                upsert_metadata(
                    &db,
                    &Metadata {
                        fileid: Some(fid),
                        parentfolderid: Some(0),
                        name: Some(format!("t{}-{}.dat", t, i)),
                        isfolder: Some(false),
                        size: Some(i),
                        hash: Some(fid.wrapping_mul(0x9E3779B97F4A7C15)),
                        created: Some(1),
                        modified: Some(2),
                        ..Default::default()
                    },
                )
                .unwrap();
            }
        }));
    }
    for h in handles {
        h.join().unwrap();
    }
    let idx = pcloudrs::sync::remote::load_index(&db).unwrap();
    assert_eq!(idx.files.len(), (THREADS * PER_THREAD as usize));
}

#[test]
fn stress_setting_churn() {
    let db = Db::open(&std::env::temp_dir().join(format!(
        "pcloudrs-stress-set-{}-{}",
        std::process::id(),
        COUNTER.fetch_add(1, Ordering::Relaxed)
    )))
    .unwrap();
    let t = std::time::Instant::now();
    for i in 0..10_000u64 {
        db.set_setting_uint("k", i);
    }
    assert_eq!(db.get_setting_uint("k", 0), 9_999);
    eprintln!("10k setting writes in {:?}", t.elapsed());
}
