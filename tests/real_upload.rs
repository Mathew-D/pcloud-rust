// Temporary diagnostic: upload via our client to real API, verify remote size.
use pcloudrs::api::Client;

#[tokio::test]
#[ignore]
async fn real_upload() {
    let auth = std::env::var("PCLOUD_AUTH").expect("PCLOUD_AUTH");
    let client = Client::with_auth("https://api.pcloud.com", &auth).unwrap();
    let name = format!("rustup-{}.txt", std::process::id());
    let data = b"rust client upload test 12345".to_vec();
    let md = client
        .upload_file(0, &name, data, None, None)
        .await
        .expect("upload failed");
    println!(
        "upload metadata: name={:?} size={:?}",
        md.name, md.size
    );
    let files = client.list_folder(Some(0), false).await.unwrap();
    for f in &files {
        if f.name.as_deref() == Some(name.as_str()) {
            println!("remote verify: name={:?} size={:?}", f.name, f.size);
        }
    }
}
