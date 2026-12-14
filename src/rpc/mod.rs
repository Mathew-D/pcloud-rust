//! Local RPC — JSON-lines protocol over `~/.pcloud/prpc.sock`.
//!
//! Both ends are ours (daemon + GUI/CLI), so the protocol is simple:
//!
//! ```text
//! → {"cmd":"status"}                    (one request per line)
//! ← {"ok":true,"data":{"status":"connected","pending":0,"mounted":true}}
//! ← {"ok":false,"error":"..."}
//! ```
//!
//! `args` is an optional free-form string whose meaning depends on `cmd`
//! (e.g. `sync_add` takes a JSON spec `{"local","remote","type"}`;
//! legacy `"local,remote"` is still accepted).

pub mod client;
pub mod server;

use serde::{Deserialize, Serialize};

/// One request line from a client.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Request {
    pub cmd: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub args: Option<String>,
}

/// One reply line to a client.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Reply {
    pub ok: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub data: Option<serde_json::Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

impl Reply {
    pub fn ok(data: serde_json::Value) -> Self {
        Self {
            ok: true,
            data: Some(data),
            error: None,
        }
    }

    pub fn ok_msg(msg: &str) -> Self {
        Self::ok(serde_json::Value::String(msg.to_string()))
    }

    pub fn err(msg: impl Into<String>) -> Self {
        Self {
            ok: false,
            data: None,
            error: Some(msg.into()),
        }
    }
}
