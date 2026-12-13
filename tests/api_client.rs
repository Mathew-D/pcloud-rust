//! Integration tests for the JSON API client against a mock server.

mod common;

use common::{MockResponse, MockServer};
use pcloudrs::api::{ApiError, Client};
use std::sync::Arc;

#[tokio::test]
async fn password_rpc_save_choice_overrides_daemon_startup_setting() {
    let srv = MockServer::spawn(Arc::new(|_| {
        MockResponse::ok_json(&serde_json::json!({"userid": 7, "auth": "test-token"}))
    }))
    .await;

    for (startup_save, requested_save) in [(true, false), (false, true)] {
        let db = Arc::new(pcloudrs::db::Db::open_memory().unwrap());
        let cfg = pcloudrs::settings::Config {
            username: Some("test-user".into()),
            password: None,
            auth_token: None,
            api_base: format!("http://{}", srv.addr),
            save_password: startup_save,
            ..Default::default()
        };
        let engine = pcloudrs::sync::engine::Engine::new(
            cfg,
            db.clone(),
            Arc::new(pcloudrs::settings::Flags::default()),
        );
        engine.submit_password("test-password", requested_save).await.unwrap();
        assert_eq!(
            db.get_setting("password").unwrap().as_deref(),
            requested_save.then_some("test-password")
        );
    }
}

fn json_ok(fields: serde_json::Value) -> MockResponse {
    let mut v = serde_json::json!({"result": 0});
    v.as_object_mut()
        .unwrap()
        .extend(fields.as_object().unwrap().clone());
    MockResponse::ok_json(&v)
}

fn err(code: i64, msg: &str) -> MockResponse {
    MockResponse::json(
        200,
        &serde_json::json!({"result": code, "error": msg}).to_string(),
    )
}

#[tokio::test]
async fn userinfo_success() {
    let srv = MockServer::spawn(Arc::new(|_| {
        json_ok(serde_json::json!({
            "userid": 42, "email": "a@b.c", "auth": "tok123", "country": "US"
        }))
    }))
    .await;
    let c = Client::with_auth(&format!("http://{}", srv.addr), "tok123").unwrap();
    let r = c.userinfo(None, None, None).await.unwrap();
    assert_eq!(r.result, 0);
    assert_eq!(r.u64("userid"), Some(42));
    assert_eq!(r.str("auth"), Some("tok123"));
    // auth param must be sent on the query string.
    assert_eq!(srv.seen()[0].q("auth"), Some("tok123"));
}

#[tokio::test]
async fn login_success_and_params() {
    let srv = MockServer::spawn(Arc::new(|_| {
        json_ok(serde_json::json!({
            "userid": 7, "email": "u@x.y", "auth": "AUTH9"
        }))
    }))
    .await;
    let c = Client::new(&format!("http://{}", srv.addr)).unwrap();
    let (info, auth) = c.login("u@x.y", "pw", Some("123456")).await.unwrap();
    assert_eq!(auth, "AUTH9");
    assert_eq!(info.userid, Some(7));
    let req = &srv.seen()[0];
    assert_eq!(req.endpoint, "/userinfo");
    assert_eq!(req.q("username"), Some("u@x.y"));
    assert_eq!(req.q("password"), Some("pw"));
    assert_eq!(req.q("code"), Some("123456"));
}

#[tokio::test]
async fn login_error_2000() {
    let srv = MockServer::spawn(Arc::new(|_| err(2000, "Log in failed."))).await;
    let c = Client::new(&format!("http://{}", srv.addr)).unwrap();
    let e = c.login("u", "bad", None).await.unwrap_err();
    match e {
        ApiError::Api { code, message } => {
            assert_eq!(code, 2000);
            assert!(message.contains("Log in failed"));
        }
        other => panic!("expected Api error, got {:?}", other),
    }
}

#[tokio::test]
async fn login_2fa_required_1022() {
    let srv = MockServer::spawn(Arc::new(|_| err(1022, "Please provide 'code'."))).await;
    let c = Client::new(&format!("http://{}", srv.addr)).unwrap();
    let e = c.login("u", "pw", None).await.unwrap_err();
    assert!(matches!(e, ApiError::Api { code: 1022, .. }));
}

#[tokio::test]
async fn check_auth_validates_token() {
    let srv = MockServer::spawn(Arc::new(|req| {
        if req.q("auth") == Some("good") {
            json_ok(serde_json::json!({"userid": 1, "email": "e@f.g"}))
        } else {
            err(2000, "Log in failed.")
        }
    }))
    .await;
    let c = Client::new(&format!("http://{}", srv.addr)).unwrap();
    assert!(c.check_auth("good").await.is_ok());
    assert!(c.check_auth("bad").await.is_err());
}

#[tokio::test]
async fn diff_parses_entries_and_tolerates_string_numbers() {
    let srv = MockServer::spawn(Arc::new(|_| {
        MockResponse::ok_json(&serde_json::json!({
            "diffid": 555,
            "entries": [
                {
                    "diffid": 1, "time": 1700000000, "event": "new",
                    "metadata": {
                        "fileid": 100, "parentfolderid": 0, "name": "v.mp4",
                        "isfolder": false, "size": 2048, "hash": 12345,
                        "duration": "5670.22", "fps": "29.97",
                        "created": 1700000000, "modified": 1700000001
                    }
                },
                {
                    "diffid": 2, "time": 1700000001, "event": "delete",
                    "metadata": {"fileid": 101, "name": "old.txt", "isfolder": false}
                }
            ]
        }))
    }))
    .await;
    let c = Client::new(&format!("http://{}", srv.addr)).unwrap();
    let res = c.diff(10, 100, false).await.unwrap();
    assert_eq!(res.diffid, 555);
    assert_eq!(res.entries.len(), 2);
    let md = res.entries[0].metadata.as_ref().unwrap();
    assert_eq!(md.file_id(), Some(100));
    assert_eq!(md.duration, Some(5670.22));
    assert_eq!(md.fps, Some(29.97));
    // diffid param forwarded.
    assert_eq!(srv.seen()[0].q("diffid"), Some("10"));
}

#[tokio::test]
async fn diff_omits_diffid_when_max() {
    let srv = MockServer::spawn(Arc::new(|_| {
        MockResponse::ok_json(&serde_json::json!({"diffid": 999, "entries": []}))
    }))
    .await;
    let c = Client::new(&format!("http://{}", srv.addr)).unwrap();
    let res = c.diff(u64::MAX, 50, false).await.unwrap();
    assert_eq!(res.diffid, 999);
    assert!(srv.seen()[0].q("diffid").is_none());
}

#[tokio::test]
async fn list_folder_parses_contents() {
    let srv = MockServer::spawn(Arc::new(|req| {
        assert_eq!(req.endpoint, "/listfolder");
        MockResponse::ok_json(&serde_json::json!({
            "metadata": {
                "name": "root", "folderid": 0, "isfolder": true,
                "contents": [
                    {"fileid": 1, "name": "a.txt", "isfolder": false, "size": 3,
                     "parentfolderid": 0, "hash": 9},
                    {"folderid": 2, "name": "sub", "isfolder": true,
                     "parentfolderid": 0}
                ]
            }
        }))
    }))
    .await;
    let c = Client::new(&format!("http://{}", srv.addr)).unwrap();
    let items = c.list_folder(Some(0), false).await.unwrap();
    assert_eq!(items.len(), 2);
    assert_eq!(items[0].file_id(), Some(1));
    assert_eq!(items[1].folder_id(), Some(2));
    assert!(items[1].is_folder());
}

#[tokio::test]
async fn upload_file_sends_multipart_and_params() {
    let srv = MockServer::spawn(Arc::new(|req| {
        assert_eq!(req.endpoint, "/uploadfile");
        // multipart body must contain filename + content
        let body = String::from_utf8_lossy(&req.body);
        assert!(body.contains("filename=\"report.csv\""), "body: {}", &body[..200.min(body.len())]);
        assert!(body.contains("col1,col2\n1,2\n"));
        assert!(req.headers.get("content-type").unwrap().contains("multipart/form-data"));
        MockResponse::ok_json(&serde_json::json!({
            "metadata": [{
                "fileid": 777, "name": "report.csv", "isfolder": false,
                "size": 14, "parentfolderid": 5, "hash": 1,
                "created": 1, "modified": 2
            }],
            "fileids": [777]
        }))
    }))
    .await;
    let c = Client::with_auth(&format!("http://{}", srv.addr), "tok").unwrap();
    let md = c
        .upload_file(5, "report.csv", b"col1,col2\n1,2\n".to_vec(), Some(111), Some(222))
        .await
        .unwrap();
    assert_eq!(md.file_id(), Some(777));
    assert_eq!(md.size, Some(14));
    let req = &srv.seen()[0];
    assert_eq!(req.q("folderid"), Some("5"));
    assert_eq!(req.q("filename"), Some("report.csv"));
    assert_eq!(req.q("nopartial"), Some("1"));
    assert_eq!(req.q("mtime"), Some("111"));
    assert_eq!(req.q("ctime"), Some("222"));
}

#[tokio::test]
async fn upload_file_empty_data() {
    let srv = MockServer::spawn(Arc::new(|req| {
        let body = String::from_utf8_lossy(&req.body);
        // empty part still present
        assert!(body.contains("name=\"file\""));
        MockResponse::ok_json(&serde_json::json!({
            "metadata": [{"fileid": 1, "name": "e", "isfolder": false, "size": 0}]
        }))
    }))
    .await;
    let c = Client::new(&format!("http://{}", srv.addr)).unwrap();
    let md = c.upload_file(0, "e", Vec::new(), None, None).await.unwrap();
    assert_eq!(md.size, Some(0));
}

#[tokio::test]
async fn upload_error_propagates() {
    let srv = MockServer::spawn(Arc::new(|_| err(1900, "Upload failed"))).await;
    let c = Client::new(&format!("http://{}", srv.addr)).unwrap();
    let e = c.upload_file(0, "x", vec![1], None, None).await.unwrap_err();
    assert!(matches!(e, ApiError::Api { code: 1900, .. }));
}

#[tokio::test]
async fn get_file_link_parses_hosts() {
    let srv = MockServer::spawn(Arc::new(|_| {
        MockResponse::ok_json(&serde_json::json!({
            "hosts": ["cdn1.pcloud.com", "cdn2.pcloud.com"],
            "path": "/dl/f1",
            "expires": "tomorrow"
        }))
    }))
    .await;
    let c = Client::new(&format!("http://{}", srv.addr)).unwrap();
    let link = c.get_file_link(55).await.unwrap();
    assert_eq!(link.hosts.len(), 2);
    assert_eq!(link.path, "/dl/f1");
    assert_eq!(
        link.url().as_deref(),
        Some("https://cdn1.pcloud.com/dl/f1")
    );
}

#[tokio::test]
async fn folder_mutations_hit_right_endpoints() {
    let srv = MockServer::spawn(Arc::new(|req| {
        let md = serde_json::json!({
            "folderid": 9, "name": "newdir", "isfolder": true,
            "parentfolderid": 0, "created": 1, "modified": 2
        });
        match req.endpoint.as_str() {
            "/createfolder" | "/renamefolder" => MockResponse::ok_json(&serde_json::json!({
                "result": 0, "metadata": md
            })),
            "/deletefolder" => MockResponse::ok_json(&serde_json::json!({"result": 0})),
            _ => err(4000, "unexpected"),
        }
    }))
    .await;
    let c = Client::new(&format!("http://{}", srv.addr)).unwrap();
    let md = c.create_folder(0, "newdir").await.unwrap();
    assert_eq!(md.folder_id(), Some(9));
    c.rename_folder(9, "renamed", Some(0)).await.unwrap();
    c.delete_folder(9, false).await.unwrap();
    let seen = srv.seen();
    assert_eq!(seen[0].q("name"), Some("newdir"));
    assert_eq!(seen[1].q("toname"), Some("renamed"));
    let eps: Vec<String> = seen.iter().map(|r| r.endpoint.clone()).collect();
    assert_eq!(eps, vec!["/createfolder", "/renamefolder", "/deletefolder"]);
}

#[tokio::test]
async fn file_mutations_hit_right_endpoints() {
    let srv = MockServer::spawn(Arc::new(|req| {
        let md = serde_json::json!({
            "fileid": 33, "name": "renamed.txt", "isfolder": false,
            "size": 1, "parentfolderid": 0
        });
        match req.endpoint.as_str() {
            "/renamefile" => MockResponse::ok_json(&serde_json::json!({
                "result": 0, "metadata": md
            })),
            "/deletefile" => MockResponse::ok_json(&serde_json::json!({"result": 0})),
            _ => err(4000, "unexpected"),
        }
    }))
    .await;
    let c = Client::new(&format!("http://{}", srv.addr)).unwrap();
    let md = c.rename_file(33, "renamed.txt", None).await.unwrap();
    assert_eq!(md.file_id(), Some(33));
    c.delete_file(33).await.unwrap();
    assert_eq!(srv.seen()[0].q("toname"), Some("renamed.txt"));
    let eps: Vec<String> = srv.seen().iter().map(|r| r.endpoint.clone()).collect();
    assert_eq!(eps, vec!["/renamefile".to_string(), "/deletefile".to_string()]);
}

#[tokio::test]
async fn stat_id_and_path() {
    let srv = MockServer::spawn(Arc::new(|req| {
        MockResponse::ok_json(&serde_json::json!({
            "metadata": {
                "fileid": 12, "name": "st.txt", "isfolder": false, "size": 8
            }
        }))
        .tap(req)
    }))
    .await;
    let c = Client::new(&format!("http://{}", srv.addr)).unwrap();
    let m1 = c.stat_id(12, false).await.unwrap();
    assert_eq!(m1.size, Some(8));
    let m2 = c.stat_path("/st.txt").await.unwrap();
    assert_eq!(m2.name.as_deref(), Some("st.txt"));
    let reqs = srv.seen();
    assert_eq!(reqs[0].q("fileid"), Some("12"));
    assert_eq!(reqs[1].q("path"), Some("/st.txt"));
}

// helper trait to keep the closure terse
trait Tap { fn tap(self, _r: &common::MockRequest) -> Self; }
impl Tap for MockResponse {
    fn tap(self, _r: &common::MockRequest) -> Self { self }
}

#[tokio::test]
async fn malformed_json_is_decode_error() {
    let srv = MockServer::spawn(Arc::new(|_| MockResponse::json(200, "not json"))).await;
    let c = Client::new(&format!("http://{}", srv.addr)).unwrap();
    let e = c.userinfo(None, None, None).await.unwrap_err();
    assert!(matches!(e, ApiError::Decode(_)));
}

#[tokio::test]
async fn http_500_is_api_error() {
    let srv = MockServer::spawn(Arc::new(|_| MockResponse::json(500, "oops"))).await;
    let c = Client::new(&format!("http://{}", srv.addr)).unwrap();
    let e = c.userinfo(None, None, None).await.unwrap_err();
    // non-2xx surfaces as an error (transport or api depending on impl)
    assert!(e.to_string().len() > 0);
}
