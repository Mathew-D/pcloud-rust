// Temporary diagnostic: capture the raw multipart body upload_file sends.
use pcloudrs::api::Client;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

#[tokio::test]
async fn dump_upload_request() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();

    let server = tokio::spawn(async move {
        let (mut sock, _) = listener.accept().await.unwrap();
        let mut buf = Vec::new();
        let mut tmp = [0u8; 8192];
        // Read until we have headers + full body per Content-Length.
        loop {
            let n = sock.read(&mut tmp).await.unwrap();
            if n == 0 {
                break;
            }
            buf.extend_from_slice(&tmp[..n]);
            if let Some(pos) = find_subslice(&buf, b"\r\n\r\n") {
                let headers = String::from_utf8_lossy(&buf[..pos]).to_string();
                let len: usize = headers
                    .lines()
                    .find_map(|l| {
                        l.to_ascii_lowercase()
                            .strip_prefix("content-length:")
                            .and_then(|v| v.trim().parse().ok())
                    })
                    .unwrap_or(0);
                if buf.len() >= pos + 4 + len {
                    break;
                }
            }
        }
        let body_start = find_subslice(&buf, b"\r\n\r\n").unwrap() + 4;
        println!("=== HEADERS ===\n{}", String::from_utf8_lossy(&buf[..body_start]));
        println!("=== BODY ({} bytes) ===", buf.len() - body_start);
        println!("{}", String::from_utf8_lossy(&buf[body_start..]));
        let resp = br#"{"result":0,"metadata":[{"name":"x","size":123,"fileid":1,"parentfolderid":0,"created":1,"modified":1,"hash":0,"path":"\/x","isfolder":false,"category":0,"thumb":false,"ispublic":false,"contenttype":"","size":123,"phash":0,"hashsum":0,"imime":"","id":"f1","isshared":false,"permissions":"","revision":0,"deleted":0,"mimetype":""}]}"#;
        let out = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
            resp.len()
        );
        sock.write_all(out.as_bytes()).await.unwrap();
        sock.write_all(resp).await.unwrap();
    });

    let client = Client::with_auth(&format!("http://{}", addr), "tok").unwrap();
    let data = b"hello world 123".to_vec();
    let r = client
        .upload_file(0, "dump-test.txt", data, Some(1), Some(1))
        .await;
    println!("upload result: {:?}", r.map(|m| m.size));
    server.await.unwrap();
}

fn find_subslice(hay: &[u8], needle: &[u8]) -> Option<usize> {
    hay.windows(needle.len()).position(|w| w == needle)
}
