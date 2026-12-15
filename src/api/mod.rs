//! pCloud JSON API client (`https://api.pcloud.com` / `https://eapi.pcloud.com`).

pub mod types;

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use serde_json::Value;

use crate::warn;

pub use types::*;

pub const API_US: &str = "https://api.pcloud.com";
pub const API_EU: &str = "https://eapi.pcloud.com";

#[derive(Debug)]
pub enum ApiError {
    /// Transport/HTTP-level failure.
    Transport(reqwest::Error),
    /// API returned a non-zero `result` code.
    Api { code: i64, message: String },
    /// Response could not be decoded.
    Decode(serde_json::Error),
    /// IO error while streaming.
    Io(std::io::Error),
}

impl std::fmt::Display for ApiError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ApiError::Transport(e) => write!(f, "network error: {}", e),
            ApiError::Api { code, message } => write!(f, "api error {}: {}", code, message),
            ApiError::Decode(e) => write!(f, "decode error: {}", e),
            ApiError::Io(e) => write!(f, "io error: {}", e),
        }
    }
}

impl std::error::Error for ApiError {}

impl From<reqwest::Error> for ApiError {
    fn from(e: reqwest::Error) -> Self {
        ApiError::Transport(e)
    }
}
impl From<serde_json::Error> for ApiError {
    fn from(e: serde_json::Error) -> Self {
        ApiError::Decode(e)
    }
}
impl From<std::io::Error> for ApiError {
    fn from(e: std::io::Error) -> Self {
        ApiError::Io(e)
    }
}

pub type Result<T> = std::result::Result<T, ApiError>;

/// pCloud API client. `auth` is the session token returned by `userinfo`
/// with `getauth=1`; it is sent as the `auth` parameter on every call.
#[derive(Clone)]
pub struct Client {
    http: reqwest::Client,
    base: String,
    auth: Option<String>,
}

impl Client {
    pub fn new(base: &str) -> Result<Self> {
        let http = reqwest::Client::builder()
            .timeout(Duration::from_secs(180))
            .user_agent(concat!("pcloudrs/", env!("CARGO_PKG_VERSION")))
            .build()?;
        Ok(Self {
            http,
            base: base.trim_end_matches('/').to_string(),
            auth: None,
        })
    }

    pub fn with_auth(base: &str, auth: &str) -> Result<Self> {
        let mut c = Self::new(base)?;
        c.auth = Some(auth.to_string());
        Ok(c)
    }

    pub fn base(&self) -> &str {
        &self.base
    }

    pub fn set_base(&mut self, base: &str) {
        self.base = base.trim_end_matches('/').to_string();
    }

    pub fn set_auth(&mut self, auth: Option<String>) {
        self.auth = auth;
    }

    pub fn auth(&self) -> Option<&str> {
        self.auth.as_deref()
    }

    /// Raw JSON call: GET {base}/{method}?params, expects {result:..} envelope.
    pub async fn call(
        &self,
        method: &str,
        params: &[(&str, String)],
    ) -> Result<ApiResponse> {
        let mut req = self
            .http
            .get(format!("{}/{}", self.base, method))
            .query(params);
        if let Some(a) = &self.auth {
            req = req.query(&[("auth", a.as_str())]);
        }
        let resp = req.send().await?;
        let status = resp.status();
        let text = resp.text().await?;
        let v: Value = serde_json::from_str(&text).map_err(ApiError::Decode)?;
        let result = v.get("result").and_then(|r| r.as_i64()).unwrap_or(-1);
        let error = v
            .get("error")
            .and_then(|e| e.as_str())
            .map(|s| s.to_string());
        if result != 0 {
            warn!("api {} returned result={} error={:?}", method, result, error);
        }
        if !status.is_success() && result == 0 {
            return Err(ApiError::Api {
                code: status.as_u16() as i64,
                message: format!("HTTP {}", status),
            });
        }
        Ok(ApiResponse {
            result,
            error,
            fields: v,
        })
    }

    /// Call and require result == 0.
    pub async fn call_ok(
        &self,
        method: &str,
        params: &[(&str, String)],
    ) -> Result<ApiResponse> {
        let r = self.call(method, params).await?;
        if r.result != 0 {
            return Err(ApiError::Api {
                code: r.result,
                message: r.error.unwrap_or_else(|| "unknown error".into()),
            });
        }
        Ok(r)
    }

    // ---- auth / account ----

    /// Login with username+password (or auth token) via `userinfo`.
    ///
    /// On success returns user info including `auth` token when `getauth=1`.
    pub async fn userinfo(
        &self,
        username: Option<&str>,
        password: Option<&str>,
        code: Option<&str>,
    ) -> Result<ApiResponse> {
        // NOTE: no `logout` param — it invalidates the freshly minted auth
        // token server-side (killing the session right after login).
        let mut params: Vec<(&str, String)> = vec![
            ("timeformat", "timestamp".into()),
            ("getauth", "1".into()),
        ];
        if let Some(u) = username {
            params.push(("username", u.to_string()));
        }
        if let Some(p) = password {
            params.push(("password", p.to_string()));
        }
        if let Some(c) = code {
            params.push(("code", c.to_string()));
        }
        self.call("userinfo", &params).await
    }

    /// `code` is the 2FA/TOTP code — the API answers 1022 without it on
    /// 2FA-enabled accounts even when the password is correct.
    pub async fn login(
        &self,
        username: &str,
        password: &str,
        code: Option<&str>,
    ) -> Result<(UserInfo, String)> {
        let r = self.userinfo(Some(username), Some(password), code).await?;
        if r.result != 0 {
            return Err(ApiError::Api {
                code: r.result,
                message: r.error.clone().unwrap_or_else(|| "login failed".into()),
            });
        }
        let info: UserInfo = serde_json::from_value(r.fields.clone())
            .map_err(ApiError::Decode)?;
        let auth = info
            .auth
            .clone()
            .ok_or_else(|| ApiError::Api {
                code: -1,
                message: "no auth token in userinfo response".into(),
            })?;
        Ok((info, auth))
    }

    /// Validate an existing auth token.
    pub async fn check_auth(&self, auth: &str) -> Result<UserInfo> {
        let mut c = self.clone();
        c.set_auth(Some(auth.to_string()));
        let r = c.userinfo(None, None, None).await?;
        if r.result != 0 {
            return Err(ApiError::Api {
                code: r.result,
                message: r.error.clone().unwrap_or_else(|| "auth failed".into()),
            });
        }
        serde_json::from_value(r.fields.clone()).map_err(ApiError::Decode)
    }

    // ---- diff / state ----

    /// Fetch folder/file change events since `diffid`.
    ///
    /// With `block=true` the request long-polls server-side until an event
    /// arrives (only valid together with diffid).
    pub async fn diff(&self, diffid: u64, limit: u64, block: bool) -> Result<DiffResult> {
        let mut params = vec![
            ("timeformat", "timestamp".to_string()),
            ("limit", limit.to_string()),
        ];
        // u64::MAX = "no diffid yet" — omit the param entirely.
        if diffid != u64::MAX {
            params.push(("diffid", diffid.to_string()));
        }
        if block && diffid != u64::MAX {
            params.push(("block", "1".to_string()));
        }
        let r = self.call_ok("diff", &params).await?;
        let new_diffid = r.u64("diffid").unwrap_or(diffid);
        let entries = match r.get("entries") {
            Some(Value::Array(a)) => {
                let mut out = Vec::with_capacity(a.len());
                for e in a {
                    match serde_json::from_value::<DiffEntry>(e.clone()) {
                        Ok(de) => out.push(de),
                        Err(err) => warn!("skipping undecodable diff entry: {}", err),
                    }
                }
                out
            }
            _ => Vec::new(),
        };
        Ok(DiffResult {
            diffid: new_diffid,
            entries,
        })
    }

    // ---- folders ----

    /// List folder contents. `folderid` None means root (0).
    pub async fn list_folder(
        &self,
        folderid: Option<u64>,
        recursive: bool,
    ) -> Result<Vec<Metadata>> {
        let mut params = vec![
            ("timeformat", "timestamp".to_string()),
            ("showdeleted", "false".to_string()),
        ];
        match folderid {
            Some(id) if id != 0 => params.push(("folderid", id.to_string())),
            _ => params.push(("folderid", "0".to_string())),
        }
        if recursive {
            params.push(("recursive", "1".to_string()));
        }
        let r = self.call_ok("listfolder", &params).await?;
        match r.get("metadata") {
            Some(Value::Array(contents)) => {
                let mut out = Vec::with_capacity(contents.len());
                for m in contents {
                    match serde_json::from_value::<Metadata>(m.clone()) {
                        Ok(md) => out.push(md),
                        Err(err) => warn!("skipping undecodable metadata: {}", err),
                    }
                }
                Ok(out)
            }
            Some(Value::Object(obj)) => {
                // Real listfolder returns metadata as an object with a
                // "contents" array; tolerate a bare single object too.
                if let Some(Value::Array(contents)) = obj.get("contents") {
                    let mut out = Vec::with_capacity(contents.len());
                    for m in contents {
                        match serde_json::from_value::<Metadata>(m.clone()) {
                            Ok(md) => out.push(md),
                            Err(err) => {
                                warn!("skipping undecodable metadata: {}", err)
                            }
                        }
                    }
                    Ok(out)
                } else {
                    serde_json::from_value::<Metadata>(r.fields["metadata"].clone())
                        .map(|m| vec![m])
                        .map_err(ApiError::Decode)
                }
            }
            _ => Ok(Vec::new()),
        }
    }

    /// Metadata for a file or folder by id or path.
    pub async fn stat_id(&self, id: u64, is_folder: bool) -> Result<Metadata> {
        let key = if is_folder { "folderid" } else { "fileid" };
        let r = self
            .call_ok("stat", &[("timeformat", "timestamp".into()), (key, id.to_string())])
            .await?;
        serde_json::from_value(r.fields["metadata"].clone()).map_err(ApiError::Decode)
    }

    pub async fn stat_path(&self, path: &str) -> Result<Metadata> {
        let r = self
            .call_ok(
                "stat",
                &[("timeformat", "timestamp".into()), ("path", path.to_string())],
            )
            .await?;
        serde_json::from_value(r.fields["metadata"].clone()).map_err(ApiError::Decode)
    }

    // ---- files ----

    /// Upload a file into `folderid` (0 = root).
    ///
    /// `data` is the raw file content; `mtime`/`ctime` are unix seconds.
    /// Returns metadata of the uploaded file.
    pub async fn upload_file(
        &self,
        folderid: u64,
        name: &str,
        data: Vec<u8>,
        mtime: Option<i64>,
        ctime: Option<i64>,
    ) -> Result<Metadata> {
        self.upload_file_inner(folderid, name, data, mtime, ctime, false).await
    }

    /// Upload a file from disk as a streamed multipart body — does not buffer
    /// the whole file in memory. `path` must exist for the duration of the call.
    #[allow(clippy::too_many_arguments)]
    pub async fn upload_file_path(
        &self,
        folderid: u64,
        name: &str,
        path: &std::path::Path,
        mtime: Option<i64>,
        ctime: Option<i64>,
        no_overwrite: bool,
        progress: Option<Arc<AtomicU64>>,
    ) -> Result<Metadata> {
        use futures_util::StreamExt;
        use tokio::io::AsyncReadExt;
        let file = tokio::fs::File::open(path).await?;
        let size = file.metadata().await?.len();
        const CHUNK: usize = 1024 * 1024;
        // Multipart envelope built by hand so the body can stream.
        let safe_name = name.replace('"', "'").replace('\\', "_");
        let boundary = format!(
            "----pcloudrs{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_nanos())
                .unwrap_or(0)
        );
        let head = format!(
            "--{boundary}\r\nContent-Disposition: form-data; name=\"file\"; filename=\"{safe_name}\"\r\nContent-Type: application/octet-stream\r\n\r\n"
        );
        let tail = format!("\r\n--{boundary}--\r\n");
        let head_len = head.len() as u64;
        let tail_len = tail.len() as u64;

        let head_stream = futures_util::stream::once(async move {
            Ok::<_, std::io::Error>(head.into_bytes())
        });
        let file_stream = futures_util::stream::unfold(file, move |mut f| {
            let progress = progress.clone();
            async move {
                let mut buf = vec![0u8; CHUNK];
                match f.read(&mut buf).await {
                    Ok(0) | Err(_) => None,
                    Ok(n) => {
                        buf.truncate(n);
                        if let Some(p) = &progress {
                            p.fetch_add(n as u64, Ordering::Relaxed);
                        }
                        Some((Ok::<_, std::io::Error>(buf), f))
                    }
                }
            }
        });
        let tail_stream = futures_util::stream::once(async move {
            Ok::<_, std::io::Error>(tail.into_bytes())
        });
        let stream = head_stream.chain(file_stream).chain(tail_stream);
        let body = reqwest::Body::wrap_stream(stream);

        let mut params: Vec<(&str, String)> = vec![
            ("timeformat", "timestamp".into()),
            ("folderid", folderid.to_string()),
            ("filename", name.to_string()),
            ("nopartial", "1".into()),
        ];
        if no_overwrite {
            params.push(("renameifexists", "1".into()));
        }
        if let Some(m) = mtime {
            params.push(("mtime", m.to_string()));
            if let Some(c) = ctime {
                params.push(("ctime", c.to_string()));
            }
        }
        let url = format!("{}/uploadfile", self.base);
        let mut req = self
            .http
            .post(&url)
            .query(&params)
            .header(
                reqwest::header::CONTENT_TYPE,
                format!("multipart/form-data; boundary={boundary}"),
            )
            .header(
                reqwest::header::CONTENT_LENGTH,
                (head_len + size + tail_len).to_string(),
            )
            .body(body);
        if let Some(a) = &self.auth {
            req = req.query(&[("auth", a.as_str())]);
        }
        let resp = req.send().await?;
        let text = resp.text().await?;
        let v: Value = serde_json::from_str(&text).map_err(ApiError::Decode)?;
        let result = v.get("result").and_then(|r| r.as_i64()).unwrap_or(-1);
        if result != 0 {
            return Err(ApiError::Api {
                code: result,
                message: v
                    .get("error")
                    .and_then(|e| e.as_str())
                    .unwrap_or("upload failed")
                    .to_string(),
            });
        }
        if let Some(Value::Array(md)) = v.get("metadata") {
            if let Some(first) = md.first() {
                return serde_json::from_value(first.clone()).map_err(ApiError::Decode);
            }
        }
        Err(ApiError::Api {
            code: -1,
            message: "uploadfile returned no metadata".into(),
        })
    }

    // ---- chunked upload sessions ----
    //
    // Undocumented session API used by pCloud's own desktop client:
    // upload_create opens a session, upload_write appends raw chunks at
    // an offset (resumable), upload_save commits it into a file.

    /// Open an upload session; returns the `uploadid` for write calls.
    pub async fn create_upload(&self) -> Result<u64> {
        let r = self.call_ok("upload_create", &[]).await?;
        r.fields
            .get("uploadid")
            .and_then(|v| v.as_u64())
            .ok_or_else(|| ApiError::Api {
                code: -1,
                message: "upload_create: no uploadid in response".into(),
            })
    }

    /// Append `data` at `offset` within an upload session. The chunk goes
    /// as a raw PUT body with `uploadid`/`uploadoffset` query params.
    pub async fn upload_write_chunk(
        &self,
        uploadid: u64,
        offset: u64,
        data: &[u8],
    ) -> Result<()> {
        let url = format!("{}/upload_write", self.base);
        let mut req = self
            .http
            .put(&url)
            .query(&[
                ("uploadid", uploadid.to_string()),
                ("uploadoffset", offset.to_string()),
            ])
            .body(data.to_vec());
        if let Some(a) = &self.auth {
            req = req.query(&[("auth", a.as_str())]);
        }
        let resp = req.send().await?;
        let text = resp.text().await.unwrap_or_default();
        // The endpoint may answer with an empty body or a JSON envelope —
        // tolerate both, but fail on an explicit non-zero result.
        if let Ok(v) = serde_json::from_str::<Value>(&text) {
            let result = v.get("result").and_then(|r| r.as_i64()).unwrap_or(-1);
            if result != 0 {
                return Err(ApiError::Api {
                    code: result,
                    message: v
                        .get("error")
                        .and_then(|e| e.as_str())
                        .unwrap_or("upload_write failed")
                        .to_string(),
                });
            }
        }
        Ok(())
    }

    /// Commit an upload session into a file; returns its metadata.
    /// Extra params mirror uploadfile's (mtime/ctime/renameifexists) —
    /// unsupported ones are ignored by the server.
    pub async fn upload_save(
        &self,
        uploadid: u64,
        folderid: u64,
        name: &str,
        mtime: Option<i64>,
        ctime: Option<i64>,
        no_overwrite: bool,
    ) -> Result<Metadata> {
        let mut params: Vec<(&str, String)> = vec![
            ("uploadid", uploadid.to_string()),
            ("name", name.to_string()),
            ("folderid", folderid.to_string()),
        ];
        if no_overwrite {
            params.push(("renameifexists", "1".into()));
        }
        if let Some(m) = mtime {
            params.push(("mtime", m.to_string()));
            if let Some(c) = ctime {
                params.push(("ctime", c.to_string()));
            }
        }
        let r = self.call_ok("upload_save", &params).await?;
        // Same envelope shapes as uploadfile: metadata may be an array
        // or a single object.
        if let Some(Value::Array(md)) = r.fields.get("metadata") {
            if let Some(first) = md.first() {
                return serde_json::from_value(first.clone()).map_err(ApiError::Decode);
            }
        }
        if let Some(obj) = r.fields.get("metadata") {
            if obj.is_object() {
                return serde_json::from_value(obj.clone()).map_err(ApiError::Decode);
            }
        }
        Err(ApiError::Api {
            code: -1,
            message: "upload_save returned no metadata".into(),
        })
    }

    /// Current state of an upload session (bytes written so far) — for
    /// resuming after a dropped connection.
    pub async fn get_upload_info(&self, uploadid: u64) -> Result<Value> {
        let r = self
            .call_ok("upload_info", &[("uploadid", uploadid.to_string())])
            .await?;
        Ok(r.fields)
    }

    /// Upload a file via a chunked session: create → write chunks → save.
    /// Each chunk ack advances `progress`; failures lose only in-flight
    /// chunks rather than the whole file (the session can be resumed via
    /// `get_upload_info`, though we currently restart the file).
    pub async fn upload_file_session(
        &self,
        folderid: u64,
        name: &str,
        path: &std::path::Path,
        mtime: Option<i64>,
        ctime: Option<i64>,
        no_overwrite: bool,
        progress: Option<Arc<AtomicU64>>,
    ) -> Result<Metadata> {
        use tokio::io::AsyncReadExt;
        const CHUNK: usize = 8 * 1024 * 1024;
        let uploadid = self.create_upload().await?;
        let file = tokio::fs::File::open(path).await?;
        let mut reader = tokio::io::BufReader::with_capacity(CHUNK, file);
        let mut buf = vec![0u8; CHUNK];
        let mut offset = 0u64;
        loop {
            let n = reader.read(&mut buf).await?;
            if n == 0 {
                break;
            }
            self.upload_write_chunk(uploadid, offset, &buf[..n]).await?;
            offset += n as u64;
            if let Some(p) = &progress {
                p.fetch_add(n as u64, Ordering::Relaxed);
            }
        }
        self.upload_save(uploadid, folderid, name, mtime, ctime, no_overwrite)
            .await
    }

    /// Upload without overwriting an existing file; the returned name may differ.
    pub async fn upload_file_no_overwrite(
        &self,
        folderid: u64,
        name: &str,
        data: Vec<u8>,
        mtime: Option<i64>,
        ctime: Option<i64>,
    ) -> Result<Metadata> {
        self.upload_file_inner(folderid, name, data, mtime, ctime, true).await
    }

    async fn upload_file_inner(
        &self,
        folderid: u64,
        name: &str,
        data: Vec<u8>,
        mtime: Option<i64>,
        ctime: Option<i64>,
        no_overwrite: bool,
    ) -> Result<Metadata> {
        let mut params: Vec<(&str, String)> = vec![
            ("timeformat", "timestamp".into()),
            ("folderid", folderid.to_string()),
            ("filename", name.to_string()),
            ("nopartial", "1".into()),
        ];
        if no_overwrite {
            params.push(("renameifexists", "1".into()));
        }
        if let Some(m) = mtime {
            params.push(("mtime", m.to_string()));
            if let Some(c) = ctime {
                params.push(("ctime", c.to_string()));
            }
        }
        let url = format!("{}/uploadfile", self.base);
        let mut req = self.http.post(&url).query(&params);
        if let Some(a) = &self.auth {
            req = req.query(&[("auth", a.as_str())]);
        }
        let part = reqwest::multipart::Part::bytes(data)
            .file_name(name.to_string())
            .mime_str("application/octet-stream")
            .unwrap_or_else(|_| reqwest::multipart::Part::bytes(Vec::new()));
        let form = reqwest::multipart::Form::new().part("file", part);
        let resp = req.multipart(form).send().await?;
        let text = resp.text().await?;
        let v: Value = serde_json::from_str(&text).map_err(ApiError::Decode)?;
        let result = v.get("result").and_then(|r| r.as_i64()).unwrap_or(-1);
        if result != 0 {
            return Err(ApiError::Api {
                code: result,
                message: v
                    .get("error")
                    .and_then(|e| e.as_str())
                    .unwrap_or("upload failed")
                    .to_string(),
            });
        }
        // Response: {result, fileids:[..], metadata:[..]}
        if let Some(Value::Array(md)) = v.get("metadata") {
            if let Some(first) = md.first() {
                return serde_json::from_value(first.clone()).map_err(ApiError::Decode);
            }
        }
        Err(ApiError::Api {
            code: -1,
            message: "uploadfile returned no metadata".into(),
        })
    }

    /// Get a download URL for a file (CDN link).
    pub async fn get_file_link(&self, fileid: u64) -> Result<FileLink> {
        let r = self
            .call_ok(
                "getfilelink",
                &[
                    ("timeformat", "timestamp".into()),
                    ("fileid", fileid.to_string()),
                    ("forcedownload", "1".into()),
                ],
            )
            .await?;
        let hosts: Vec<String> = r
            .fields
            .get("hosts")
            .and_then(|h| h.as_array())
            .map(|a| {
                a.iter()
                    .filter_map(|v| v.as_str().map(|s| s.to_string()))
                    .collect()
            })
            .unwrap_or_default();
        let path = r
            .str("path")
            .ok_or_else(|| ApiError::Api {
                code: -1,
                message: "getfilelink: no path".into(),
            })?
            .to_string();
        Ok(FileLink {
            hosts,
            path,
            expires: r.str("expires").map(|s| s.to_string()),
        })
    }

    /// Download file content via getfilelink + CDN GET.
    /// Returns the raw bytes (fine for moderate files; stream for big ones).
    pub async fn download_file(&self, fileid: u64) -> Result<Vec<u8>> {
        let link = self.get_file_link(fileid).await?;
        let url = link.url().ok_or_else(|| ApiError::Api {
            code: -1,
            message: "getfilelink: no hosts".into(),
        })?;
        let resp = self.http.get(&url).send().await?;
        if !resp.status().is_success() {
            return Err(ApiError::Api {
                code: resp.status().as_u16() as i64,
                message: format!("CDN download failed: {}", resp.status()),
            });
        }
        let mut buf = Vec::new();
        let mut stream = resp.bytes_stream();
        use futures_util::StreamExt;
        while let Some(chunk) = stream.next().await {
            let chunk = chunk.map_err(ApiError::Transport)?;
            buf.extend_from_slice(&chunk);
        }
        Ok(buf)
    }

    /// Checksums (sha1 always; md5 US / sha256 EU) + metadata for a file.
    pub async fn checksum_file(&self, fileid: u64) -> Result<(Value, Metadata)> {
        let r = self
            .call_ok(
                "checksumfile",
                &[
                    ("timeformat", "timestamp".into()),
                    ("fileid", fileid.to_string()),
                ],
            )
            .await?;
        let md = serde_json::from_value(r.fields["metadata"].clone())
            .map_err(ApiError::Decode)?;
        Ok((r.fields.clone(), md))
    }

    // ---- mutations ----

    pub async fn create_folder(&self, parentid: u64, name: &str) -> Result<Metadata> {
        let r = self
            .call_ok(
                "createfolder",
                &[
                    ("timeformat", "timestamp".into()),
                    ("folderid", parentid.to_string()),
                    ("name", name.to_string()),
                ],
            )
            .await?;
        serde_json::from_value(r.fields["metadata"].clone()).map_err(ApiError::Decode)
    }

    pub async fn create_folder_if_not_exists(
        &self,
        parentid: u64,
        name: &str,
    ) -> Result<Metadata> {
        let r = self
            .call_ok(
                "createfolderifnotexists",
                &[
                    ("timeformat", "timestamp".into()),
                    ("folderid", parentid.to_string()),
                    ("name", name.to_string()),
                ],
            )
            .await?;
        serde_json::from_value(r.fields["metadata"].clone()).map_err(ApiError::Decode)
    }

    /// Rename a folder; pass `tofolderid` to also move it.
    pub async fn rename_folder(
        &self,
        folderid: u64,
        name: &str,
        tofolderid: Option<u64>,
    ) -> Result<Metadata> {
        let mut params = vec![
            ("timeformat", "timestamp".to_string()),
            ("folderid", folderid.to_string()),
            ("toname", name.to_string()),
        ];
        if let Some(t) = tofolderid {
            params.push(("tofolderid", t.to_string()));
        }
        let r = self.call_ok("renamefolder", &params).await?;
        serde_json::from_value(r.fields["metadata"].clone()).map_err(ApiError::Decode)
    }

    pub async fn delete_folder(&self, folderid: u64, recursive: bool) -> Result<()> {
        let method = if recursive { "deletefolderrecursive" } else { "deletefolder" };
        self.call_ok(
            method,
            &[
                ("timeformat", "timestamp".into()),
                ("folderid", folderid.to_string()),
            ],
        )
        .await?;
        Ok(())
    }

    pub async fn copy_folder(
        &self,
        folderid: u64,
        tofolderid: u64,
        name: Option<&str>,
    ) -> Result<Metadata> {
        let mut params = vec![
            ("timeformat", "timestamp".to_string()),
            ("folderid", folderid.to_string()),
            ("tofolderid", tofolderid.to_string()),
        ];
        if let Some(n) = name {
            params.push(("name", n.to_string()));
        }
        let r = self.call_ok("copyfolder", &params).await?;
        serde_json::from_value(r.fields["metadata"].clone()).map_err(ApiError::Decode)
    }

    /// Rename/move a file. Pass `tofolderid` to move.
    pub async fn rename_file(
        &self,
        fileid: u64,
        name: &str,
        tofolderid: Option<u64>,
    ) -> Result<Metadata> {
        let mut params = vec![
            ("timeformat", "timestamp".to_string()),
            ("fileid", fileid.to_string()),
            ("toname", name.to_string()),
        ];
        if let Some(t) = tofolderid {
            params.push(("tofolderid", t.to_string()));
        }
        let r = self.call_ok("renamefile", &params).await?;
        serde_json::from_value(r.fields["metadata"].clone()).map_err(ApiError::Decode)
    }

    pub async fn delete_file(&self, fileid: u64) -> Result<()> {
        self.call_ok(
            "deletefile",
            &[
                ("timeformat", "timestamp".into()),
                ("fileid", fileid.to_string()),
            ],
        )
        .await?;
        Ok(())
    }

    pub async fn copy_file(
        &self,
        fileid: u64,
        tofolderid: u64,
        name: Option<&str>,
    ) -> Result<Metadata> {
        let mut params = vec![
            ("timeformat", "timestamp".to_string()),
            ("fileid", fileid.to_string()),
            ("tofolderid", tofolderid.to_string()),
        ];
        if let Some(n) = name {
            params.push(("name", n.to_string()));
        }
        let r = self.call_ok("copyfile", &params).await?;
        serde_json::from_value(r.fields["metadata"].clone()).map_err(ApiError::Decode)
    }

    /// Copy a file without replacing an existing destination.
    pub async fn copy_file_no_overwrite(
        &self,
        fileid: u64,
        tofolderid: u64,
        name: &str,
        mtime: i64,
    ) -> Result<Metadata> {
        let r = self
            .call_ok(
                "copyfile",
                &[
                    ("timeformat", "timestamp".into()),
                    ("fileid", fileid.to_string()),
                    ("tofolderid", tofolderid.to_string()),
                    ("toname", name.to_string()),
                    ("noover", "1".into()),
                    ("mtime", mtime.to_string()),
                    ("ctime", mtime.to_string()),
                ],
            )
            .await?;
        serde_json::from_value(r.fields["metadata"].clone()).map_err(ApiError::Decode)
    }

    /// Streaming download to a writer (used by sync engine / FUSE).
    ///
    /// Returns total bytes written. Caller supplies the sink.
    pub async fn download_to<W: tokio::io::AsyncWrite + Unpin>(
        &self,
        fileid: u64,
        mut writer: W,
        progress: Option<Arc<AtomicU64>>,
    ) -> Result<u64> {
        use tokio::io::AsyncWriteExt;
        let link = self.get_file_link(fileid).await?;
        let url = link.url().ok_or_else(|| ApiError::Api {
            code: -1,
            message: "getfilelink: no hosts".into(),
        })?;
        let resp = self.http.get(&url).send().await?;
        if !resp.status().is_success() {
            return Err(ApiError::Api {
                code: resp.status().as_u16() as i64,
                message: format!("CDN download failed: {}", resp.status()),
            });
        }
        let mut stream = resp.bytes_stream();
        use futures_util::StreamExt;
        let mut total = 0u64;
        while let Some(chunk) = stream.next().await {
            let chunk = chunk.map_err(ApiError::Transport)?;
            writer.write_all(&chunk).await.map_err(ApiError::Io)?;
            total += chunk.len() as u64;
            if let Some(p) = &progress {
                p.fetch_add(chunk.len() as u64, Ordering::Relaxed);
            }
        }
        writer.flush().await.map_err(ApiError::Io)?;
        Ok(total)
    }
}

// Re-export for convenience
pub use reqwest;
