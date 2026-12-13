use super::*;

#[allow(dead_code)]
#[path = "../../tests/common/mod.rs"]
mod common;

#[tokio::test]
async fn tfa_uses_the_password_save_choice_from_the_login() {
    let server = common::MockServer::spawn(Arc::new(|_| {
        common::MockResponse::ok_json(&serde_json::json!({
            "userid": 7,
            "auth": "test-token"
        }))
    }))
    .await;

    for (startup_save, pending_save) in [(true, false), (false, true)] {
        let db = Arc::new(Db::open_memory().unwrap());
        let cfg = Config {
            api_base: format!("http://{}", server.addr),
            save_password: startup_save,
            ..Default::default()
        };
        let engine = Engine::new(cfg, db.clone(), Arc::new(Flags::default()));
        let pending = TfaPending {
            token: None,
            username: "test-user".into(),
            password: "test-password".into(),
            save_password: pending_save,
            dev: crate::binapi::DeviceInfo::load_or_create(&db),
            host: String::new(),
        };
        engine.submit_tfa_json(pending, "123456").await.unwrap();
        assert_eq!(
            db.get_setting("password").unwrap().as_deref(),
            pending_save.then_some("test-password")
        );
    }
}
