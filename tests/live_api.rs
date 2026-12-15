//! Live smoke tests against the real pCloud JSON API.
//!
//! Opt-in only — requires a valid auth token in ~/.pcloud/data.db
//! (created by a successful daemon login) or PCLOUD_AUTH env override.
//!
//! Run: cargo test --release --test live_api -- --ignored --nocapture

use pcloudrs::api::Client;

fn auth_token() -> String {
    if let Ok(t) = std::env::var("PCLOUD_AUTH") {
        if !t.is_empty() {
            return t;
        }
    }
    let db_path = pcloudrs::paths::db_path().expect("no db path");
    let db = pcloudrs::db::Db::open(&db_path).expect("open data.db");
    db.get_setting("auth")
        .ok()
        .flatten()
        .expect("no auth token in data.db — log in first")
}

fn client() -> Client {
    Client::with_auth("https://api.pcloud.com", &auth_token()).unwrap()
}

#[tokio::test]
#[ignore]
async fn live_check_auth() {
    let info = client().check_auth(&auth_token()).await.unwrap();
    println!("auth ok: userid={:?} email={:?}", info.userid, info.email);
    assert!(info.userid.is_some() || info.email.is_some());
}

#[tokio::test]
#[ignore]
async fn live_list_root() {
    let items = client().list_folder(Some(0), false).await.unwrap();
    println!("root contains {} entries", items.len());
    assert!(!items.is_empty());
    // Every entry must have a name and an id.
    for m in items.iter().take(20) {
        assert!(m.name.is_some(), "entry missing name: {:?}", m);
        assert!(m.object_id().is_some() || m.is_folder(), "entry missing id: {:?}", m);
    }
}

#[tokio::test]
#[ignore]
async fn live_upload_download_roundtrip() {
    let c = client();
    let name = format!("livetest-{}.txt", std::process::id());
    let payload = format!("live roundtrip {}", name);

    let md = c
        .upload_file(0, &name, payload.clone().into_bytes(), None, None)
        .await
        .expect("upload");
    let fid = md.file_id().expect("fileid");
    println!("uploaded {} as fileid {}", name, fid);

    // Metadata should be visible via stat.
    let st = c.stat_id(fid, false).await.expect("stat");
    assert_eq!(st.size, Some(payload.len() as u64));

    // Download link must resolve.
    let link = c.get_file_link(fid).await.expect("getfilelink");
    assert!(!link.hosts.is_empty());

    // Cleanup.
    c.delete_file(fid).await.expect("delete");
    println!("roundtrip ok, cleaned up");
}

#[tokio::test]
#[ignore]
async fn live_upload_session() {
    let c = client();
    let name = format!("livetest-session-{}.bin", std::process::id());
    // ~5 MiB split into uneven chunks to exercise offsets.
    let payload: Vec<u8> = (0..5 * 1024 * 1024 + 12345u32)
        .map(|i| (i % 251) as u8)
        .collect();

    let uploadid = c.create_upload().await.expect("upload_create");
    println!("uploadid = {}", uploadid);

    let split = 2 * 1024 * 1024 + 777;
    c.upload_write_chunk(uploadid, 0, &payload[..split])
        .await
        .expect("write chunk 1");
    c.upload_write_chunk(uploadid, split as u64, &payload[split..])
        .await
        .expect("write chunk 2");

    let info = c.get_upload_info(uploadid).await;
    println!("uploadinfo = {:?}", info);

    let md = c
        .upload_save(uploadid, 0, &name, None, None, false)
        .await
        .expect("upload_save");
    let fid = md.file_id().expect("fileid");
    println!("saved {} as fileid {} name={:?}", name, fid, md.name);

    let st = c.stat_id(fid, false).await.expect("stat");
    assert_eq!(st.size, Some(payload.len() as u64));

    c.delete_file(fid).await.expect("delete");
    println!("session upload ok, cleaned up");
}

#[tokio::test]
#[ignore]
async fn live_upload_session_conflict() {
    let c = client();
    let name = format!("livetest-conflict-{}.txt", std::process::id());

    // First file via normal upload.
    let md1 = c
        .upload_file(0, &name, b"original".to_vec(), None, None)
        .await
        .expect("upload 1");
    let fid1 = md1.file_id().expect("fileid");

    // Second upload of the same name via session — does it overwrite,
    // rename, or fail?
    let uploadid = c.create_upload().await.expect("upload_create");
    c.upload_write_chunk(uploadid, 0, b"replacement")
        .await
        .expect("write");
    let res = c
        .upload_save(uploadid, 0, &name, None, None, false)
        .await;
    match &res {
        Ok(md) => println!("conflict save ok: fileid={:?} name={:?}", md.file_id(), md.name),
        Err(e) => println!("conflict save err: {}", e),
    }

    // With renameifexists.
    let uploadid2 = c.create_upload().await.expect("upload_create 2");
    c.upload_write_chunk(uploadid2, 0, b"renamed copy")
        .await
        .expect("write 2");
    let res2 = c
        .upload_save(uploadid2, 0, &name, None, None, true)
        .await;
    match &res2 {
        Ok(md) => println!("renameifexists save ok: fileid={:?} name={:?}", md.file_id(), md.name),
        Err(e) => println!("renameifexists save err: {}", e),
    }

    // Cleanup whatever exists with this name.
    if let Ok(list) = c.list_folder(Some(0), false).await {
        for m in list {
            if m.name.as_deref() == Some(name.as_str()) {
                if let Some(fid) = m.file_id() {
                    let _ = c.delete_file(fid).await;
                }
            }
        }
    }
    let _ = fid1;
    println!("conflict test done");
}

#[tokio::test]
#[ignore]
async fn live_upload_session_overwrite() {
    let c = client();
    let name = format!("livetest-overwrite-{}.txt", std::process::id());

    // Original via session upload.
    let up1 = c.create_upload().await.unwrap();
    c.upload_write_chunk(up1, 0, b"original-content").await.unwrap();
    let md1 = c.upload_save(up1, 0, &name, None, None, false).await.unwrap();
    let fid1 = md1.file_id().unwrap();
    println!("first: fileid={} name={:?}", fid1, md1.name);

    // Same name again, no flags — overwrite or duplicate?
    let up2 = c.create_upload().await.unwrap();
    c.upload_write_chunk(up2, 0, b"REPLACED").await.unwrap();
    let md2 = c.upload_save(up2, 0, &name, None, None, false).await.unwrap();
    let fid2 = md2.file_id().unwrap();
    println!("second: fileid={} name={:?} (same fileid={}?)", fid2, md2.name, fid1 == fid2);

    // What does fid1 contain now?
    if fid1 != fid2 {
        let st = c.stat_id(fid1, false).await;
        println!("fid1 still exists: {:?}", st.map(|m| m.size));
    }
    // Download fid2's content to confirm replacement took.
    let link = c.get_file_link(fid2).await.unwrap();
    println!("fid2 link hosts={}", link.hosts.len());

    // Cleanup all with this name.
    if let Ok(list) = c.list_folder(Some(0), false).await {
        for m in list {
            if m.name.as_deref() == Some(name.as_str()) {
                if let Some(fid) = m.file_id() {
                    let _ = c.delete_file(fid).await;
                }
            }
        }
    }
    println!("overwrite test done");
}

#[tokio::test]
#[ignore]
async fn live_upload_info_probe() {
    let c = client();
    let up = c.create_upload().await.unwrap();
    for m in ["uploadinfo", "getuploadinfo", "upload_info"] {
        let r = c.call(m, &[("uploadid", up.to_string())]).await;
        println!("{} -> {:?}", m, r.map(|x| x.fields));
    }
    let _ = c.call_ok("upload_save", &[("uploadid", up.to_string()), ("name", "probe-delete-me".into()), ("folderid", "0".into())]).await;
}

#[tokio::test]
#[ignore]
async fn live_upload_session_throughput() {
    let c = client();
    let name = format!("livetest-tput-{}.bin", std::process::id());
    // 64 MiB through upload_write chunks sized by PCLOUD_CHUNK_MB
    // (default 4) — times the sequential path used by streaming uploads.
    let total = 64 * 1024 * 1024usize;
    let mib: usize = std::env::var("PCLOUD_CHUNK_MB")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(4);
    let chunk = vec![0xABu8; mib * 1024 * 1024];
    let uploadid = c.create_upload().await.expect("upload_create");
    let t0 = std::time::Instant::now();
    let mut off = 0u64;
    while (off as usize) < total {
        let n = std::cmp::min(chunk.len(), total - off as usize);
        c.upload_write_chunk(uploadid, off, &chunk[..n])
            .await
            .expect("write chunk");
        off += n as u64;
        println!("  {:.0}% {:.1} MiB/s", off as f64 / total as f64 * 100.0, off as f64 / t0.elapsed().as_secs_f64() / 1048576.0);
    }
    let dt = t0.elapsed().as_secs_f64();
    println!("session upload: {} MiB in {:.1}s = {:.2} MiB/s", total / 1048576, dt, total as f64 / dt / 1048576.0);
    c.upload_save(uploadid, 0, &name, None, None, false)
        .await
        .expect("save");
    // cleanup via stat+delete
    if let Ok(items) = c.list_folder(Some(0), false).await {
        for m in items {
            if m.name.as_deref() == Some(name.as_str()) {
                if let Some(fid) = m.file_id() {
                    let _ = c.delete_file(fid).await;
                }
            }
        }
    }
}

#[tokio::test]
#[ignore]
async fn live_upload_session_concurrent() {
    let c = client();
    let name = format!("livetest-conc-{}.bin", std::process::id());
    // 32 MiB as 8x4MiB chunks fired concurrently at distinct offsets —
    // probes whether the session API accepts out-of-order/pipelined
    // writes (which would let the driver overlap chunk uploads).
    let chunk = vec![0xCDu8; 4 * 1024 * 1024];
    let uploadid = c.create_upload().await.expect("upload_create");
    let t0 = std::time::Instant::now();
    // Each future borrows c and chunk immutably — join_all polls them
    // concurrently on the same client.
    let writes: Vec<_> = (0..8u64)
        .map(|i| {
            let off = i * chunk.len() as u64;
            c.upload_write_chunk(uploadid, off, &chunk)
        })
        .collect();
    let results = futures_util::future::join_all(writes).await;
    for (i, r) in results.iter().enumerate() {
        println!("chunk {} -> {:?}", i, r.as_ref().map(|_| "ok").map_err(|e| e.to_string()));
    }
    let dt = t0.elapsed().as_secs_f64();
    println!("8x4MiB concurrent: {:.1}s = {:.2} MiB/s", dt, 32.0 * 1048576.0 / dt / 1048576.0);
    match c.upload_save(uploadid, 0, &name, None, None, false).await {
        Ok(md) => {
            println!("saved fileid {:?} size {:?}", md.file_id(), md.size);
            if let Some(fid) = md.file_id() {
                let _ = c.delete_file(fid).await;
            }
        }
        Err(e) => println!("save failed: {e}"),
    }
}

#[tokio::test]
#[ignore]
async fn live_uploadfile_throughput() {
    let c = client();
    let name = format!("livetest-tput1-{}.bin", std::process::id());
    // 64 MiB temp file through the one-shot uploadfile endpoint.
    let tmp = std::env::temp_dir().join(format!("livetest-{}.bin", std::process::id()));
    {
        use std::io::Write;
        let mut f = std::fs::File::create(&tmp).unwrap();
        let chunk = vec![0xEFu8; 4 * 1024 * 1024];
        for _ in 0..16 {
            f.write_all(&chunk).unwrap();
        }
    }
    let t0 = std::time::Instant::now();
    let md = c
        .upload_file_path(0, &name, &tmp, None, None, false, None)
        .await
        .expect("uploadfile");
    let dt = t0.elapsed().as_secs_f64();
    println!(
        "uploadfile: 64 MiB in {:.1}s = {:.2} MiB/s",
        dt,
        64.0 / dt
    );
    if let Some(fid) = md.file_id() {
        let _ = c.delete_file(fid).await;
    }
    let _ = std::fs::remove_file(&tmp);
}

#[tokio::test]
#[ignore]
async fn live_diff_smoke() {
    let res = client().diff(u64::MAX, 5, false).await.unwrap();
    println!("diff: diffid={} entries={}", res.diffid, res.entries.len());
    assert!(res.diffid > 0);
}

#[tokio::test]
#[ignore]
async fn live_folder_create_delete() {
    let c = client();
    let name = format!("livetest-dir-{}", std::process::id());
    let md = c.create_folder(0, &name).await.expect("createfolder");
    let fid = md.folder_id().expect("folderid");
    println!("created folder {} ({})", name, fid);
    c.delete_folder(fid, true).await.expect("deletefolder");
    println!("folder lifecycle ok");
}
