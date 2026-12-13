//! pCloud JSON API data types.

use serde::Deserialize;
use serde_json::Value;

/// Envelope returned by every JSON API method.
#[derive(Debug, Clone)]
pub struct ApiResponse {
    pub result: i64,
    pub error: Option<String>,
    pub fields: Value,
}

impl ApiResponse {
    pub fn ok(&self) -> bool {
        self.result == 0
    }

    pub fn get(&self, key: &str) -> Option<&Value> {
        self.fields.get(key)
    }

    pub fn u64(&self, key: &str) -> Option<u64> {
        self.fields.get(key)?.as_u64()
    }

    pub fn i64(&self, key: &str) -> Option<i64> {
        self.fields.get(key)?.as_i64()
    }

    pub fn str(&self, key: &str) -> Option<&str> {
        self.fields.get(key)?.as_str()
    }

    pub fn boolean(&self, key: &str) -> Option<bool> {
        self.fields.get(key)?.as_bool()
    }
}

/// File/folder metadata as returned by listfolder/stat/diff/uploadfile.
///
/// All fields are optional; unknown fields are preserved in `extra`.
#[derive(Debug, Clone, Default, Deserialize)]
pub struct Metadata {
    #[serde(default)]
    pub parentfolderid: Option<u64>,
    #[serde(default)]
    pub isfolder: Option<bool>,
    #[serde(default)]
    pub ismine: Option<bool>,
    #[serde(default)]
    pub isshared: Option<bool>,
    #[serde(default)]
    pub canread: Option<bool>,
    #[serde(default)]
    pub canmodify: Option<bool>,
    #[serde(default)]
    pub candelete: Option<bool>,
    #[serde(default)]
    pub cancreate: Option<bool>,
    #[serde(default)]
    pub name: Option<String>,
    #[serde(default)]
    pub id: Option<String>,
    #[serde(default)]
    pub folderid: Option<u64>,
    #[serde(default)]
    pub fileid: Option<u64>,
    #[serde(default)]
    pub deletedfileid: Option<u64>,
    #[serde(default)]
    pub userid: Option<u64>,
    #[serde(default)]
    pub category: Option<i64>,
    #[serde(default)]
    pub size: Option<u64>,
    #[serde(default)]
    pub hash: Option<u64>,
    #[serde(default)]
    pub thumb: Option<bool>,
    #[serde(default)]
    pub icon: Option<String>,
    #[serde(default, deserialize_with = "de_time")]
    pub created: Option<i64>,
    #[serde(default, deserialize_with = "de_time")]
    pub modified: Option<i64>,
    #[serde(default)]
    pub contenttype: Option<String>,
    #[serde(default, deserialize_with = "de_i64")]
    pub width: Option<i64>,
    #[serde(default, deserialize_with = "de_i64")]
    pub height: Option<i64>,
    #[serde(default, deserialize_with = "de_f64")]
    pub duration: Option<f64>,
    #[serde(default, deserialize_with = "de_f64")]
    pub fps: Option<f64>,
    #[serde(default)]
    pub videocodec: Option<String>,
    #[serde(default)]
    pub audiocodec: Option<String>,
    #[serde(default, deserialize_with = "de_i64")]
    pub videobitrate: Option<i64>,
    #[serde(default, deserialize_with = "de_i64")]
    pub audiobitrate: Option<i64>,
    #[serde(default, deserialize_with = "de_i64")]
    pub audiosamplerate: Option<i64>,
    #[serde(default, deserialize_with = "de_i64")]
    pub rotate: Option<i64>,
    #[serde(default)]
    pub artist: Option<String>,
    #[serde(default)]
    pub album: Option<String>,
    #[serde(default)]
    pub title: Option<String>,
    #[serde(default)]
    pub genre: Option<String>,
    #[serde(default, deserialize_with = "de_i64")]
    pub trackno: Option<i64>,
    #[serde(flatten)]
    pub extra: Value,
}

/// pCloud sometimes sends numeric fields as strings (e.g. duration "5670.22").
fn de_f64<'de, D>(d: D) -> Result<Option<f64>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let v = Option::<Value>::deserialize(d)?;
    Ok(v.and_then(|v| match v {
        Value::Number(n) => n.as_f64(),
        Value::String(s) => s.trim().parse::<f64>().ok(),
        _ => None,
    }))
}

fn de_i64<'de, D>(d: D) -> Result<Option<i64>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let v = Option::<Value>::deserialize(d)?;
    Ok(v.and_then(|v| match v {
        Value::Number(n) => n.as_i64().or_else(|| n.as_f64().map(|f| f as i64)),
        Value::String(s) => s
            .trim()
            .parse::<i64>()
            .ok()
            .or_else(|| s.trim().parse::<f64>().ok().map(|f| f as i64)),
        _ => None,
    }))
}

/// `timeformat=timestamp` yields unix seconds (integer or numeric string).
fn de_time<'de, D>(d: D) -> Result<Option<i64>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let v = Option::<Value>::deserialize(d)?;
    Ok(v.and_then(|v| match v {
        Value::Number(n) => n.as_i64().or_else(|| n.as_f64().map(|f| f as i64)),
        Value::String(s) => s.trim().parse::<i64>().ok().or_else(|| {
            // RFC-2822-ish fallback: leave unparseable as None
            let _ = s;
            None
        }),
        _ => None,
    }))
}

impl Metadata {
    pub fn is_folder(&self) -> bool {
        self.isfolder.unwrap_or(false)
    }

    pub fn folder_id(&self) -> Option<u64> {
        self.folderid.or_else(|| {
            if self.is_folder() {
                self.id.as_deref().and_then(|s| s.strip_prefix('d')).and_then(|s| s.parse().ok())
            } else {
                None
            }
        })
    }

    pub fn file_id(&self) -> Option<u64> {
        self.fileid.or_else(|| {
            if !self.is_folder() {
                self.id.as_deref().and_then(|s| s.strip_prefix('f')).and_then(|s| s.parse().ok())
            } else {
                None
            }
        })
    }

    pub fn object_id(&self) -> Option<u64> {
        if self.is_folder() {
            self.folder_id()
        } else {
            self.file_id()
        }
    }
}

/// A single entry from the `diff` method.
#[derive(Debug, Clone, Deserialize)]
pub struct DiffEntry {
    pub diffid: u64,
    #[serde(default)]
    pub time: Option<i64>,
    pub event: String,
    #[serde(default)]
    pub metadata: Option<Metadata>,
    #[serde(flatten)]
    pub extra: Value,
}

/// Result of a `diff` call.
#[derive(Debug)]
pub struct DiffResult {
    pub diffid: u64,
    pub entries: Vec<DiffEntry>,
}

/// User/account info returned by `userinfo`.
#[derive(Debug, Clone, Default, Deserialize)]
pub struct UserInfo {
    #[serde(default)]
    pub userid: Option<u64>,
    #[serde(default)]
    pub email: Option<String>,
    #[serde(default)]
    pub auth: Option<String>,
    #[serde(default)]
    pub quota: Option<u64>,
    #[serde(default)]
    pub usedquota: Option<u64>,
    #[serde(default)]
    pub freequota: Option<u64>,
    #[serde(default)]
    pub premium: Option<bool>,
    #[serde(default)]
    pub premiumexpires: Option<u64>,
    #[serde(default)]
    pub premiumlifetime: Option<bool>,
    #[serde(default)]
    pub business: Option<bool>,
    #[serde(default)]
    pub emailverified: Option<bool>,
    #[serde(default)]
    pub language: Option<String>,
    #[serde(default)]
    pub plan: Option<i64>,
    #[serde(default)]
    pub registered: Option<i64>,
    #[serde(default)]
    pub cryptosetup: Option<bool>,
    #[serde(flatten)]
    pub extra: Value,
}

/// getfilelink response.
#[derive(Debug, Clone)]
pub struct FileLink {
    pub hosts: Vec<String>,
    pub path: String,
    pub expires: Option<String>,
}

impl FileLink {
    /// First (preferred) download URL.
    pub fn url(&self) -> Option<String> {
        self.hosts.first().map(|h| format!("https://{}{}", h, self.path))
    }
}
