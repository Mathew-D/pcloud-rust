//! Minimal pCloud **binary API** (`binapi`) client.
//!
//! The JSON API (`api.pcloud.com`) cannot do 2FA logins — pCloud only
//! supports that over the binary protocol spoken by the official clients.
//! This module implements just enough of it to authenticate:
//!
//!   TCP+TLS → `bineapi.pcloud.com:443`
//!   `getdigest` → `login` (digest auth) → on result 2297, `tfa_login` /
//!   `tfa_loginwithrecoverycode` → `auth` token usable with the JSON API.
//!
//! Wire format (from the original C client, `pclsync/papi.c`):
//!
//! Request:  `u16le payload_len | u8 cmd_len | cmd | u8 nparams | params…`
//!   param:   `u8 (type<<6)|name_len | name | value`
//!   STR(0):  `u32le len | bytes`     NUM(1): `u64le`     BOOL(2): `u8`
//!
//! Response: `u32le len | encoded result`
//!   TLV-ish: STR1-4 (0-3): `u8 type | len(1-4B LE) | bytes`
//!            SHORT_STR (100-149): `u8 type | bytes`   (len = type-100)
//!            RSTR1-4 (4-7): `u8 type | id(1-4B LE)` → reuse prior string
//!            SHORT_RSTR (150-199): `u8 type`          (id = type-150)
//!            NUM1-8 (8-15): `u8 type | bytes(1-8B LE)`
//!            SMALL_NUM (200-219): `u8 type`           (val = type-200)
//!            BOOL: 18=false 19=true
//!            ARRAY(17): items… 255   HASH(16): k,v… 255   DATA(20): 8 bytes
//!
//! Every string literal parsed is appended to a string table in encounter
//! order; RSTR ids index into it.

use std::io;
use std::sync::Arc;

use sha1::{Digest, Sha1};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio_rustls::TlsConnector;
use tokio_rustls::rustls::pki_types::ServerName;
use tokio_rustls::rustls::{ClientConfig, RootCertStore};

use crate::info;

const BINAPI_HOST: &str = "bineapi.pcloud.com";
const BINAPI_PORT: u16 = 443;
const P_OS_ID: u64 = 7; // Linux, per plibs.h
const MAX_RELOCATIONS: usize = 3;

// ---------------------------------------------------------------------
// Values
// ---------------------------------------------------------------------

/// Decoded binapi value (only what we need).
/// Strings are kept as raw bytes — the digest token is not guaranteed UTF-8.
#[derive(Debug, Clone)]
pub enum BVal {
    Num(u64),
    Str(Vec<u8>),
    Bool(bool),
    Array(Vec<BVal>),
    Hash(Vec<(String, BVal)>),
    Data(u64),
}

impl BVal {
    pub fn get(&self, key: &str) -> Option<&BVal> {
        match self {
            BVal::Hash(kv) => kv.iter().find(|(k, _)| k == key).map(|(_, v)| v),
            _ => None,
        }
    }

    pub fn num(&self) -> Option<u64> {
        match self {
            BVal::Num(n) => Some(*n),
            _ => None,
        }
    }

    pub fn string(&self) -> Option<&str> {
        match self {
            BVal::Str(s) => std::str::from_utf8(s).ok(),
            _ => None,
        }
    }

    pub fn bytes(&self) -> Option<&[u8]> {
        match self {
            BVal::Str(s) => Some(s),
            _ => None,
        }
    }

    pub fn boolean(&self) -> Option<bool> {
        match self {
            BVal::Bool(b) => Some(*b),
            _ => None,
        }
    }
}

// ---------------------------------------------------------------------
// Request encoding
// ---------------------------------------------------------------------

#[derive(Clone)]
enum PVal {
    Str(Vec<u8>),
    Num(u64),
    Bool(bool),
}

struct Param {
    name: &'static str,
    val: PVal,
}

impl Param {
    fn s(name: &'static str, v: impl Into<String>) -> Self {
        Self { name, val: PVal::Str(v.into().into_bytes()) }
    }
    fn raw(name: &'static str, v: &[u8]) -> Self {
        Self { name, val: PVal::Str(v.to_vec()) }
    }
    fn n(name: &'static str, v: u64) -> Self {
        Self { name, val: PVal::Num(v) }
    }
    fn b(name: &'static str, v: bool) -> Self {
        Self { name, val: PVal::Bool(v) }
    }
}

/// Encode a request: `u16le len | u8 cmdlen | cmd | u8 nparams | params`.
fn encode_request(cmd: &str, params: &[Param]) -> Vec<u8> {
    let cmd = cmd.as_bytes();
    let mut payload = Vec::with_capacity(64 + params.len() * 16);
    payload.push(cmd.len() as u8); // high bit clear: no file data
    payload.extend_from_slice(cmd);
    payload.push(params.len() as u8);
    for p in params {
        let (ptype, vlen): (u8, usize) = match &p.val {
            PVal::Str(b) => (0, 4 + b.len()),
            PVal::Num(_) => (1, 8),
            PVal::Bool(_) => (2, 1),
        };
        assert!(p.name.len() <= 63, "param name too long: {}", p.name);
        payload.push((ptype << 6) | p.name.len() as u8);
        payload.extend_from_slice(p.name.as_bytes());
        match &p.val {
            PVal::Str(b) => {
                payload.extend_from_slice(&(b.len() as u32).to_le_bytes());
                payload.extend_from_slice(b);
            }
            PVal::Num(n) => payload.extend_from_slice(&n.to_le_bytes()),
            PVal::Bool(b) => payload.push(*b as u8),
        }
        let _ = vlen;
    }
    let mut out = Vec::with_capacity(2 + payload.len());
    out.extend_from_slice(&(payload.len() as u16).to_le_bytes());
    out.extend_from_slice(&payload);
    out
}

// ---------------------------------------------------------------------
// Response decoding
// ---------------------------------------------------------------------

struct Decoder<'a> {
    data: &'a [u8],
    pos: usize,
    /// String table — every STR encountered, in order (for RSTR refs).
    strings: Vec<Vec<u8>>,
}

const RPARAM_END: u8 = 255;

impl<'a> Decoder<'a> {
    fn new(data: &'a [u8]) -> Self {
        Self { data, pos: 0, strings: Vec::new() }
    }

    fn byte(&mut self) -> io::Result<u8> {
        if self.pos >= self.data.len() {
            return Err(io::Error::new(io::ErrorKind::UnexpectedEof, "binapi eof"));
        }
        let b = self.data[self.pos];
        self.pos += 1;
        Ok(b)
    }

    fn take(&mut self, n: usize) -> io::Result<&'a [u8]> {
        if self.pos + n > self.data.len() {
            return Err(io::Error::new(io::ErrorKind::UnexpectedEof, "binapi eof"));
        }
        let s = &self.data[self.pos..self.pos + n];
        self.pos += n;
        Ok(s)
    }

    /// Read a length prefix of `n` bytes (LE).
    fn len_of(&mut self, n: usize) -> io::Result<u64> {
        let b = self.take(n)?;
        let mut v = 0u64;
        for (i, &x) in b.iter().enumerate() {
            v |= (x as u64) << (8 * i);
        }
        Ok(v)
    }

    fn parse(&mut self) -> io::Result<BVal> {
        let t = self.byte()?;
        match t {
            // RPARAM_STR1..4: len prefix 1-4 bytes
            0..=3 => {
                let len = self.len_of(t as usize + 1)? as usize;
                let bytes = self.take(len)?;
                self.strings.push(bytes.to_vec());
                Ok(BVal::Str(bytes.to_vec()))
            }
            // RPARAM_RSTR1..4: string-table ref, id prefix 1-4 bytes
            4..=7 => {
                let id = self.len_of(t as usize - 3)? as usize;
                self.strings
                    .get(id)
                    .map(|s| BVal::Str(s.clone()))
                    .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "bad rstr id"))
            }
            // RPARAM_ARRAY
            17 => {
                let mut items = Vec::new();
                while self.peek()? != RPARAM_END {
                    items.push(self.parse()?);
                }
                self.byte()?; // consume END
                Ok(BVal::Array(items))
            }
            // RPARAM_HASH: (key, value) pairs until END
            16 => {
                let mut kv = Vec::new();
                while self.peek()? != RPARAM_END {
                    let key = self.parse()?;
                    let val = self.parse()?;
                    if let BVal::Str(k) = key {
                        kv.push((String::from_utf8_lossy(&k).into_owned(), val));
                    }
                }
                self.byte()?;
                Ok(BVal::Hash(kv))
            }
            // RPARAM_DATA: 8 bytes
            20 => {
                let b = self.take(8)?;
                let mut v = 0u64;
                for (i, &x) in b.iter().enumerate() {
                    v |= (x as u64) << (8 * i);
                }
                Ok(BVal::Data(v))
            }
            // RPARAM_BFALSE / RPARAM_BTRUE
            18 => Ok(BVal::Bool(false)),
            19 => Ok(BVal::Bool(true)),
            // RPARAM_NUM1..8: 1-8 byte LE int
            8..=15 => {
                let n = self.len_of(t as usize - 7)?;
                Ok(BVal::Num(n))
            }
            // RPARAM_SHORT_STR_BASE..+50: len = t-100
            100..=149 => {
                let len = (t - 100) as usize;
                let bytes = self.take(len)?;
                self.strings.push(bytes.to_vec());
                Ok(BVal::Str(bytes.to_vec()))
            }
            // RPARAM_SHORT_RSTR_BASE..+50: id = t-150
            150..=199 => {
                let id = (t - 150) as usize;
                self.strings
                    .get(id)
                    .map(|s| BVal::Str(s.clone()))
                    .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "bad rstr id"))
            }
            // RPARAM_SMALL_NUM_BASE..+20: val = t-200
            200..=219 => Ok(BVal::Num((t - 200) as u64)),
            other => Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("unknown binapi type byte {}", other),
            )),
        }
    }

    fn peek(&self) -> io::Result<u8> {
        if self.pos >= self.data.len() {
            return Err(io::Error::new(io::ErrorKind::UnexpectedEof, "binapi eof"));
        }
        Ok(self.data[self.pos])
    }
}

// ---------------------------------------------------------------------
// Connection
// ---------------------------------------------------------------------

type BinStream = tokio_rustls::client::TlsStream<TcpStream>;

async fn connect_to(host: &str) -> Result<BinStream, String> {
    let tcp = TcpStream::connect((host, BINAPI_PORT))
        .await
        .map_err(|e| format!("binapi connect {}:{}: {}", host, BINAPI_PORT, e))?;

    let mut roots = RootCertStore::empty();
    roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
    let provider = Arc::new(tokio_rustls::rustls::crypto::aws_lc_rs::default_provider());
    let config = ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .expect("tls versions")
        .with_root_certificates(roots)
        .with_no_client_auth();
    let connector = TlsConnector::from(Arc::new(config));
    let name = ServerName::try_from(host.to_string())
        .map_err(|e| format!("bad server name: {}", e))?;
    connector
        .connect(name, tcp)
        .await
        .map_err(|e| format!("binapi tls: {}", e))
}

/// Send one command, read one response.
async fn call<S>(stream: &mut S, cmd: &str, params: &[Param]) -> Result<BVal, String>
where
    S: AsyncReadExt + AsyncWriteExt + Unpin,
{
    let req = encode_request(cmd, params);
    stream
        .write_all(&req)
        .await
        .map_err(|e| format!("binapi write: {}", e))?;
    stream
        .flush()
        .await
        .map_err(|e| format!("binapi flush: {}", e))?;

    let mut lenb = [0u8; 4];
    stream
        .read_exact(&mut lenb)
        .await
        .map_err(|e| format!("binapi read len: {}", e))?;
    let len = u32::from_le_bytes(lenb) as usize;
    if len > 256 * 1024 * 1024 {
        return Err(format!("binapi response too large: {}", len));
    }
    let mut buf = vec![0u8; len];
    stream
        .read_exact(&mut buf)
        .await
        .map_err(|e| format!("binapi read body: {}", e))?;

    let mut dec = Decoder::new(&buf);
    dec.parse().map_err(|e| format!("binapi decode: {}", e))
}

// ---------------------------------------------------------------------
// High-level auth
// ---------------------------------------------------------------------

/// Device params sent with every auth command (mirrors pdiff.c).
#[derive(Clone)]
pub struct DeviceInfo {
    pub deviceid: String,   // 32 hex chars (16 random bytes)
    pub osversion: String,  // e.g. "Desktop, Linux"
    pub appversion: String, // e.g. "pcloudrs/0.1.0"
    pub device: String,     // osversion + ", " + appversion
}

impl DeviceInfo {
    pub fn load_or_create(db: &crate::db::Db) -> Self {
        let deviceid = match db.get_setting("deviceid").ok().flatten() {
            Some(d) if d.len() == 32 => d,
            _ => {
                // 16 random bytes from /dev/urandom → hex.
                let mut b = [0u8; 16];
                if let Ok(mut f) = std::fs::File::open("/dev/urandom") {
                    use std::io::Read;
                    let _ = f.read_exact(&mut b);
                }
                let d = hex::encode(b);
                let _ = db.set_setting("deviceid", &d);
                d
            }
        };
        // Match the C client's reported strings (pclsync_lib.cpp client_name,
        // pdevice.c) — the server may key behavior off appversion.
        let appversion = "pCloud CC v3.0.0".to_string();
        // Cheap laptop/desktop detection like pdevice.c.
        let hardware = std::fs::read_dir("/sys/class/power_supply")
            .ok()
            .and_then(|mut it| {
                it.find(|e| {
                    e.as_ref()
                        .ok()
                        .and_then(|d| std::fs::read_to_string(d.path().join("type")).ok())
                        .map(|t| t.starts_with("Battery"))
                        .unwrap_or(false)
                })
            })
            .and_then(|r| r.ok())
            .map(|_| "Laptop")
            .unwrap_or("Desktop");
        let osversion = format!("{}, Linux", hardware);
        let device = format!("{}, {}", osversion, appversion);
        Self { deviceid, osversion, appversion, device }
    }
}

fn base_params<'a>(dev: &'a DeviceInfo, extra: &mut Vec<Param>) {
    extra.push(Param::s("timeformat", "timestamp"));
    extra.push(Param::s("osversion", dev.osversion.clone()));
    extra.push(Param::s("appversion", dev.appversion.clone()));
    extra.push(Param::s("deviceid", dev.deviceid.clone()));
    extra.push(Param::s("device", dev.device.clone()));
    extra.push(Param::b("getauth", true));
    extra.push(Param::b("cryptokeyssign", true));
    extra.push(Param::b("getapiserver", true));
    extra.push(Param::b("getlastsubscription", true));
    extra.push(Param::n("os", P_OS_ID));
}

/// Outcome of a binapi auth attempt.
#[derive(Debug)]
pub enum AuthOutcome {
    /// result==0: authenticated. `auth` is the session token.
    Success {
        auth: String,
        userid: u64,
        /// JSON API host for this account's region (e.g. eapi.pcloud.com),
        /// when the server reports it via `getapiserver`.
        apiserver: Option<String>,
    },
    /// result==2297: 2FA code required. Submit via `tfa_login`.
    NeedTfa {
        token: String,
        /// 1 = tfa_login, else tfa_loginwithrecoverycode
        code_type_hint: u64,
        hasdevices: bool,
        /// binapi host that issued the token — tfa_login must use it.
        host: String,
    },
    /// result==2306: email verification required.
    NeedVerify { token: String },
    /// result==2321/2330: account relocated to another binapi.
    Relocated { binapi: Option<String> },
    /// Any other error.
    Error { code: u64, message: String },
}

fn classify(res: &BVal, host: &str) -> AuthOutcome {
    let code = res.get("result").and_then(|v| v.num()).unwrap_or(u64::MAX);
    match code {
        0 => AuthOutcome::Success {
            auth: res
                .get("auth")
                .and_then(|v| v.string())
                .unwrap_or("")
                .to_string(),
            userid: res.get("userid").and_then(|v| v.num()).unwrap_or(0),
            apiserver: res
                .get("apiserver")
                .and_then(|v| v.string())
                .map(|s| s.to_string()),
        },
        2297 => AuthOutcome::NeedTfa {
            token: res
                .get("token")
                .and_then(|v| v.string())
                .unwrap_or("")
                .to_string(),
            code_type_hint: res.get("tfatype").and_then(|v| v.num()).unwrap_or(0),
            hasdevices: res
                .get("hasdevices")
                .and_then(|v| v.boolean())
                .unwrap_or(false),
            host: host.to_string(),
        },
        2306 => AuthOutcome::NeedVerify {
            token: res
                .get("verifytoken")
                .and_then(|v| v.string())
                .unwrap_or("")
                .to_string(),
        },
        2321 | 2330 => {
            let binapi = res
                .get("location")
                .and_then(|l| l.get("binapi"))
                .and_then(|v| v.string())
                .map(|s| s.to_string());
            AuthOutcome::Relocated { binapi }
        }
        other => AuthOutcome::Error {
            code: other,
            message: res
                .get("error")
                .and_then(|v| v.string())
                .unwrap_or("unknown binapi error")
                .to_string(),
        },
    }
}

/// Perform login: `getdigest` → digest `login`, falling back to plain
/// `login` when the server refuses digest auth (2237) or returns 2000
/// (digest auth appears deprecated on some frontends). Follows account
/// relocation (2321/2330) by reconnecting to the returned binapi host.
pub async fn login(
    dev: &DeviceInfo,
    username: &str,
    password: &str,
) -> Result<AuthOutcome, String> {
    let mut host = BINAPI_HOST.to_string();
    for _ in 0..MAX_RELOCATIONS {
        let mut stream = connect_to(&host).await?;

        // Step 1: getdigest (the C client sends a dummy param `MS=sucks`).
        let dg = call(&mut stream, "getdigest", &[Param::s("MS", "sucks")]).await?;
        if dg.get("result").and_then(|v| v.num()) != Some(0) {
            return Err(format!(
                "getdigest failed: {}",
                dg.get("error").and_then(|v| v.string()).unwrap_or("?")
            ));
        }
        let digest = dg
            .get("digest")
            .and_then(|v| v.bytes())
            .ok_or("getdigest: no digest field")?
            .to_vec();

        // Step 2: passworddigest = sha1hex( password + sha1hex(lower(username)) + digest )
        // (digest is hashed as raw bytes, like dig->str/dig->length in pdiff.c)
        let lower = username.to_lowercase();
        let user_sha1 = hex::encode(Sha1::digest(lower.as_bytes()));
        let mut h = Sha1::new();
        h.update(password.as_bytes());
        h.update(user_sha1.as_bytes());
        h.update(&digest);
        let passworddigest = hex::encode(h.finalize());

        let mut params = Vec::new();
        base_params(dev, &mut params);
        params.push(Param::s("username", username));
        params.push(Param::raw("digest", &digest));
        params.push(Param::s("passworddigest", passworddigest));

        let mut res = call(&mut stream, "login", &params).await?;
        let code = res.get("result").and_then(|v| v.num()).unwrap_or(u64::MAX);

        // Digest refused (2237) or rejected (2000) → try plain password login.
        if code == 2237 || code == 2000 {
            info!("binapi: digest login refused ({}), retrying plain", code);
            let mut params = Vec::new();
            base_params(dev, &mut params);
            params.push(Param::s("username", username));
            params.push(Param::s("password", password));
            res = call(&mut stream, "login", &params).await?;
        }

        match classify(&res, &host) {
            AuthOutcome::Relocated { binapi } => {
                let next = binapi
                    .filter(|h| !h.is_empty())
                    .unwrap_or_else(|| BINAPI_HOST.to_string());
                info!("binapi: account relocated to {}", next);
                host = next;
            }
            other => return Ok(other),
        }
    }
    Err("binapi login: too many location redirects".into())
}

/// Submit a 2FA code. `recovery` selects tfa_loginwithrecoverycode.
/// `host` must be the binapi host that issued the pending token.
pub async fn tfa_login(
    dev: &DeviceInfo,
    host: &str,
    token: &str,
    code: &str,
    recovery: bool,
    trust_device: bool,
) -> Result<AuthOutcome, String> {
    let mut stream = connect_to(host).await?;
    let cmd = if recovery { "tfa_loginwithrecoverycode" } else { "tfa_login" };
    let mut params = Vec::new();
    base_params(dev, &mut params);
    params.push(Param::s("token", token));
    params.push(Param::s("code", code));
    params.push(Param::b("trustdevice", trust_device));
    let res = call(&mut stream, cmd, &params).await?;
    Ok(classify(&res, host))
}

/// Ask the server to send a 2FA code via SMS (needs pending token).
pub async fn tfa_send_sms(host: &str, token: &str) -> Result<u64, String> {
    let mut stream = connect_to(host).await?;
    let res = call(&mut stream, "tfa_sendcodeviasms", &[Param::s("token", token)]).await?;
    Ok(res.get("result").and_then(|v| v.num()).unwrap_or(u64::MAX))
}

/// Ask the server to push a 2FA code to logged-in devices.
pub async fn tfa_send_notification(host: &str, token: &str) -> Result<u64, String> {
    let mut stream = connect_to(host).await?;
    let res = call(
        &mut stream,
        "tfa_sendcodeviasysnotification",
        &[Param::s("token", token)],
    )
    .await?;
    Ok(res.get("result").and_then(|v| v.num()).unwrap_or(u64::MAX))
}

/// Validate an existing auth token via binapi `userinfo` (fallback check).
pub async fn check_auth(dev: &DeviceInfo, host: &str, auth: &str) -> Result<AuthOutcome, String> {
    let mut stream = connect_to(host).await?;
    let mut params = Vec::new();
    base_params(dev, &mut params);
    params.push(Param::s("auth", auth));
    let res = call(&mut stream, "userinfo", &params).await?;
    Ok(classify(&res, host))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Live login test against the real server.
    /// Run: PCLOUD_USER=you@mail PCLOUD_PASS=secret \
    ///   cargo test --release binapi::tests::login_live -- --ignored --nocapture
    #[tokio::test]
    #[ignore]
    async fn login_live() {
        let user = std::env::var("PCLOUD_USER").expect("PCLOUD_USER");
        let pass = std::env::var("PCLOUD_PASS").expect("PCLOUD_PASS");
        // Reuse the real deviceid + auth token from ~/.pcloud/data.db when present.
        let (deviceid, auth_tok) = crate::paths::db_path()
            .and_then(|p| crate::db::Db::open(&p).ok())
            .map(|db| {
                (
                    db.get_setting("deviceid").ok().flatten().unwrap_or_default(),
                    db.get_setting("auth").ok().flatten().unwrap_or_default(),
                )
            })
            .unwrap_or_default();
        let dev = DeviceInfo {
            deviceid: if deviceid.is_empty() {
                "0123456789abcdef0123456789abcdef".into()
            } else {
                deviceid
            },
            osversion: "Desktop, Linux".into(),
            appversion: "pCloud CC v3.0.0".into(),
            device: "Desktop, Linux, pCloud CC v3.0.0".into(),
        };
        println!("deviceid={} auth_tok_len={}", dev.deviceid, auth_tok.len());

        // First: does the stored auth token still work over binapi?
        if !auth_tok.is_empty() {
            match check_auth(&dev, BINAPI_HOST, &auth_tok).await {
                Ok(o) => println!("check_auth -> {:?}", o),
                Err(e) => println!("check_auth err -> {}", e),
            }
        }

        let out = login(&dev, &user, &pass).await.expect("login call");
        println!("digest login -> {:?}", out);

        // Diagnostic: plain-password login on the default host.
        let mut stream = connect_to(BINAPI_HOST).await.expect("connect");
        let mut params = Vec::new();
        base_params(&dev, &mut params);
        params.push(Param::s("username", user.clone()));
        params.push(Param::s("password", pass.clone()));
        let res = call(&mut stream, "login", &params).await.expect("plain login");
        println!("plain login raw -> {:?}", res);

        match out {
            AuthOutcome::NeedTfa { token, code_type_hint, hasdevices, host } => {
                println!("2FA required: token={} tfatype={} hasdevices={} host={}",
                         token, code_type_hint, hasdevices, host);
            }
            AuthOutcome::Success { auth, userid, .. } => {
                println!("SUCCESS auth={} userid={}", auth, userid);
            }
            other => panic!("unexpected outcome: {:?}", other),
        }
    }

    /// Live smoke test: TLS connect + getdigest roundtrip.
    /// Run with: cargo test --release binapi -- --ignored --nocapture
    #[tokio::test]
    #[ignore]
    async fn getdigest_live() {
        let mut stream = connect_to(BINAPI_HOST).await.expect("connect");
        let res = call(&mut stream, "getdigest", &[Param::s("MS", "sucks")])
            .await
            .expect("getdigest");
        println!("getdigest -> {:?}", res);
        assert!(matches!(res, BVal::Hash(_)));
        assert_eq!(res.get("result").and_then(|v| v.num()), Some(0));
        let d = res.get("digest").and_then(|v| v.bytes()).expect("digest");
        println!("digest len={} hex={}", d.len(), hex::encode(d));
    }

    // ---------------- codec unit tests ----------------

    #[test]
    fn encode_request_layout() {
        let params = [
            Param::s("username", "alice@example.com"),
            Param::n("osid", 7),
            Param::b("trustdevice", true),
        ];
        let buf = encode_request("login", &params);
        // u16le payload len | u8 cmdlen | cmd | u8 nparams | params
        let payload_len = u16::from_le_bytes([buf[0], buf[1]]) as usize;
        assert_eq!(payload_len, buf.len() - 2);
        assert_eq!(buf[2], 5);
        assert_eq!(&buf[3..8], b"login");
        assert_eq!(buf[8], 3);
        // first param: STR type (0<<6)|len("username")=8
        assert_eq!(buf[9], 8);
        assert_eq!(&buf[10..18], b"username");
        let slen = u32::from_le_bytes([buf[18], buf[19], buf[20], buf[21]]) as usize;
        assert_eq!(slen, 17);
        assert_eq!(&buf[22..39], b"alice@example.com");
    }

    #[test]
    fn encode_request_empty_params() {
        let buf = encode_request("getdigest", &[]);
        assert_eq!(buf[2], 9);
        assert_eq!(&buf[3..12], b"getdigest");
        assert_eq!(buf[12], 0);
    }

    #[test]
    fn decode_str_num_bool() {
        // HASH { "result": NUM(0), "name": STR("bob") } terminated by 255.
        let mut bytes = vec![16u8];
        // "result" : NUM(0)   -- key str len6 (type 106), val NUM1(8) 0x00
        bytes.push(106);
        bytes.extend_from_slice(b"result");
        bytes.push(8);
        bytes.push(0);
        // "name" : STR "bob" -- key len4 (type 104), val STR1 len3
        bytes.push(104);
        bytes.extend_from_slice(b"name");
        bytes.push(0); // STR1
        bytes.push(3);
        bytes.extend_from_slice(b"bob");
        bytes.push(255); // END

        let mut dec = Decoder::new(&bytes);
        let v = dec.parse().unwrap();
        let BVal::Hash(kv) = v else { panic!("expected hash") };
        assert_eq!(kv.len(), 2);
        assert_eq!(kv[0].0, "result");
        assert_eq!(kv[0].1.num(), Some(0));
        assert_eq!(kv[1].0, "name");
        assert_eq!(kv[1].1.string(), Some("bob"));
        assert_eq!(dec.pos, bytes.len());
    }

    #[test]
    fn decode_rstr_and_array() {
        // STR "digest" first (goes to string table id 0), then RSTR ref id 0,
        // inside an ARRAY.
        let mut bytes = vec![0u8]; // STR1
        bytes.push(6);
        bytes.extend_from_slice(b"digest");
        let mut arr = vec![17u8]; // ARRAY
        arr.push(4); // RSTR1 id 0
        arr.push(0);
        arr.push(255); // END
        bytes.extend_from_slice(&arr);
        bytes.push(255); // END of outer? outer is just sequential parse — parse twice

        let mut dec = Decoder::new(&bytes);
        let first = dec.parse().unwrap();
        assert_eq!(first.string(), Some("digest"));
        let second = dec.parse().unwrap();
        let BVal::Array(items) = second else { panic!("expected array") };
        assert_eq!(items.len(), 1);
        assert_eq!(items[0].string(), Some("digest"));
    }

    #[test]
    fn decode_num_widths_and_small() {
        // NUM8 (type 15) 8-byte LE = 0x0102030405060708
        let mut bytes = vec![15u8];
        bytes.extend_from_slice(&0x0102030405060708u64.to_le_bytes());
        // SMALL_NUM 19 -> type 219 (range is 200..=219)
        bytes.push(219);
        let mut dec = Decoder::new(&bytes);
        assert_eq!(dec.parse().unwrap().num(), Some(0x0102030405060708));
        assert_eq!(dec.parse().unwrap().num(), Some(19));
    }

    #[test]
    fn decode_data_and_bool() {
        let mut bytes = vec![20u8]; // DATA + 8 bytes
        bytes.extend_from_slice(&0xdeadbeefu64.to_le_bytes());
        bytes.push(19); // BTRUE
        bytes.push(18); // BFALSE
        let mut dec = Decoder::new(&bytes);
        assert!(matches!(dec.parse().unwrap(), BVal::Data(0xdeadbeef)));
        assert_eq!(dec.parse().unwrap().boolean(), Some(true));
        assert_eq!(dec.parse().unwrap().boolean(), Some(false));
    }

    #[test]
    fn decode_truncated_and_bad_type() {
        assert!(Decoder::new(&[]).parse().is_err());
        assert!(Decoder::new(&[0, 5, b'a']).parse().is_err()); // STR len 5, only 1 byte
        assert!(Decoder::new(&[77]).parse().is_err()); // unknown type
        assert!(Decoder::new(&[16]).parse().is_err()); // HASH hits eof on peek
    }

    #[test]
    fn encode_decode_param_kinds() {
        // Encode a request and sanity-check param type bytes.
        let params = [
            Param::raw("digest", &[0xff, 0x00, 0x61]),
            Param::n("count", 300),
            Param::b("flag", false),
        ];
        let buf = encode_request("t", &params);
        // layout: u16 len | u8 cmdlen=1 | "t" | u8 nparams=3 | params...
        assert_eq!(buf[4], 3);
        // param1: STR type 0, name len 6 -> byte 6 at buf[5]
        assert_eq!(buf[5], 6);
        assert_eq!(&buf[6..12], b"digest");
        // param2 starts after: name(6) + u32 len + 3 str bytes = buf[19]
        let off = 19;
        assert_eq!(buf[off], 69); // (1<<6)|5 = NUM "count"
        assert_eq!(&buf[off + 1..off + 6], b"count");
        assert_eq!(
            u64::from_le_bytes(buf[off + 6..off + 14].try_into().unwrap()),
            300
        );
    }
}
