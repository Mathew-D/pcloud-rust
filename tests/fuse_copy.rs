//! Exercises file-manager staging against a mock API, without a pCloud account.

mod common;

use common::{MockResponse, MockServer};
use pcloudrs::api::Client;
use pcloudrs::db::Db;
use pcloudrs::fs::PcloudFs;
use pcloudrs::settings::{Config, Flags};
use pcloudrs::sync::engine::Engine;
use std::io::Write;
use std::ffi::CString;
use std::os::fd::IntoRawFd;
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::MetadataExt;
use std::path::PathBuf;
use std::sync::Arc;

struct TestDir(PathBuf);

impl Drop for TestDir {
    fn drop(&mut self) {
        if let Err(e) = std::fs::remove_dir_all(&self.0) {
            eprintln!("failed to remove test directory: {e}");
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires permission to mount a FUSE filesystem"]
async fn staged_copy_preserves_inode_and_publishes_file() {
    let server = MockServer::spawn(Arc::new(|req| {
        let metadata = match req.endpoint.as_str() {
            "/createfolder" if req.q("name") == Some("fail") => {
                return MockResponse::ok_json(&serde_json::json!({"result": 2000, "error": "denied"}));
            }
            "/createfolder" => serde_json::json!({
                "isfolder": true, "folderid": 42, "parentfolderid": 0,
                "name": req.q("name").unwrap(), "modified": 100
            }),
            "/uploadfile" => {
                let empty = req.q("filename") == Some("empty");
                serde_json::json!({
                    "isfolder": false, "fileid": if empty { 102 } else { 100 },
                    "parentfolderid": 42, "name": if empty { "empty" } else { "item" },
                    "size": if empty { 0 } else { 5 }, "modified": 100
                })
            }
            "/copyfile" => serde_json::json!({
                "isfolder": false, "fileid": 101, "parentfolderid": 0,
                "name": req.q("toname").unwrap(), "size": 5, "modified": 100
            }),
            "/deletefile" => return MockResponse::ok_json(&serde_json::json!({})),
            "/deletefolder" => return MockResponse::ok_json(&serde_json::json!({})),
            _ => panic!("unexpected API request: {}", req.endpoint),
        };
        if req.endpoint == "/uploadfile" {
            MockResponse::ok_json(&serde_json::json!({"metadata": [metadata], "fileids": [100]}))
        } else {
            MockResponse::ok_json(&serde_json::json!({"metadata": metadata}))
        }
    }))
    .await;

    let root = std::env::temp_dir().join(format!(
        "pcloudrs-fuse-copy-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir_all(root.join("mount")).unwrap();
    let _root_guard = TestDir(root.clone());
    std::env::set_var("HOME", &root);
    let db = Arc::new(Db::open_memory().unwrap());
    let engine = Arc::new(Engine::new(
        Config::default(),
        db.clone(),
        Arc::new(Flags::default()),
    ));
    *engine.client_slot().write().await =
        Some(Client::with_auth(&format!("http://{}", server.addr), "test").unwrap());
    let fs = PcloudFs::new(engine, db);
    let session = fuser::spawn_mount2(fs, root.join("mount"), &[]).expect("mount test FUSE filesystem");

    let mount = root.join("mount");
    tokio::task::spawn_blocking(move || {
        assert_eq!(
            std::fs::create_dir(mount.join("fail")).unwrap_err().raw_os_error(),
            Some(libc::EIO)
        );
        let stage = mount.join(".luciole-transfer-test");
        std::fs::create_dir(&stage).unwrap();
        let item = stage.join("item");
        let mut file = std::fs::File::create(&item).unwrap();
        file.write_all(b"hello").unwrap();
        let inode = file.metadata().unwrap().ino();
        let fd = file.into_raw_fd();
        assert_eq!(unsafe { libc::close(fd) }, 0, "close must report upload failures");
        assert_eq!(std::fs::metadata(&item).unwrap().ino(), inode);
        assert_eq!(std::fs::read_dir(&stage).unwrap().count(), 1);
        let target = mount.join("copied.txt");
        let from = CString::new(item.as_os_str().as_bytes()).unwrap();
        let to = CString::new(target.as_os_str().as_bytes()).unwrap();
        let result = unsafe {
            libc::renameat2(libc::AT_FDCWD, from.as_ptr(), libc::AT_FDCWD, to.as_ptr(), libc::RENAME_NOREPLACE)
        };
        assert_eq!(result, 0, "renameat2 failed: {}", std::io::Error::last_os_error());
        assert_eq!(std::fs::metadata(&target).unwrap().ino(), inode);
        assert_eq!(std::fs::read(&target).unwrap(), b"hello");
        assert_eq!(std::fs::read_dir(&mount).unwrap().count(), 2);
        let empty = stage.join("empty");
        let fd = std::fs::File::create(&empty).unwrap().into_raw_fd();
        assert_eq!(unsafe { libc::close(fd) }, 0);
        assert_eq!(std::fs::metadata(&empty).unwrap().len(), 0);
        std::fs::remove_file(empty).unwrap();
        std::fs::remove_dir(&stage).unwrap();
    })
    .await
    .unwrap();
    drop(session);
    let requests = server.seen();
    assert!(requests.iter().any(|r| r.endpoint == "/uploadfile" && r.q("folderid") == Some("42")));
    assert!(requests.iter().any(|r| r.endpoint == "/copyfile" && r.q("tofolderid") == Some("0") && r.q("noover") == Some("1")));
    assert!(requests.iter().any(|r| r.endpoint == "/deletefile"));
    assert!(requests.iter().any(|r| r.endpoint == "/deletefolder"));
}
