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
