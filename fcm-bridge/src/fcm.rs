//! FCM HTTP v1 data-only push sender.

use std::fs::{File, OpenOptions};
use std::io::Write;
use std::path::Path;
use std::sync::Mutex;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use base64::engine::general_purpose::STANDARD;
use base64::Engine;
use reqwest::blocking::Client;
use serde::Deserialize;
use serde_json::{json, Map, Value};

use crate::config::FcmConfig;
use crate::jwt::GoogleJwt;

const DEFAULT_TOKEN_URI: &str = "https://oauth2.googleapis.com/token";
const FCM_HOST: &str = "https://fcm.googleapis.com";
const OAUTH_SCOPE: &str = "https://www.googleapis.com/auth/firebase.messaging";

fn now_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

#[derive(Deserialize)]
struct ServiceAccountFile {
    project_id: String,
    client_email: String,
    private_key: String,
    #[serde(default)]
    token_uri: Option<String>,
}

#[derive(Default)]
struct AccessTokenCache {
    token: Option<String>,
    expires_at: u64,
}

#[derive(Deserialize)]
struct AccessTokenResponse {
    access_token: String,
    expires_in: u64,
}

pub struct FcmSender {
    project_id: String,
    app_package_name: String,
    token_uri: String,
    client: Client,
    jwt: Mutex<GoogleJwt>,
    token_cache: Mutex<AccessTokenCache>,
    /// For checks (`write_pushes_to`): each push is written here as one line
    /// and is not sent. Google is not contacted, not even to sign in.
    to_file: Option<Mutex<File>>,
}

/// A wake from rfed, its hashes as lowercase hex (RFed-spec Notify.md
/// "Wake packet"). `message` is the stored item's transient id, 64 chars.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Wake {
    pub receiver: String,
    pub sender: Option<String>,
    pub channel: Option<String>,
    pub message: Option<String>,
}

pub struct SendResult {
    pub success: bool,
    pub http_code: u16,
    pub reason: Option<String>,
}

impl FcmSender {
    pub fn new(cfg: &FcmConfig, service_account_key: &Path, write_pushes_to: Option<&Path>) -> Result<Self, String> {
        let text = std::fs::read_to_string(service_account_key)
            .map_err(|e| format!("cannot read service account file {}: {e}", service_account_key.display()))?;
        let account: ServiceAccountFile = serde_json::from_str(&text)
            .map_err(|e| format!("cannot parse service account JSON: {e}"))?;
        if cfg.app_package_name.trim().is_empty() {
            return Err("fcm.app_package_name must not be empty".to_string());
        }

        let token_uri = account
            .token_uri
            .clone()
            .unwrap_or_else(|| DEFAULT_TOKEN_URI.to_string());

        let client = reqwest::blocking::ClientBuilder::new()
            .use_rustls_tls()
            .timeout(Duration::from_secs(10))
            .build()
            .map_err(|e| format!("failed to build HTTP client: {e}"))?;

        let jwt = GoogleJwt::new(
            &account.private_key,
            &account.client_email,
            &token_uri,
            OAUTH_SCOPE,
            cfg.token_ttl,
        )?;

        let to_file = match write_pushes_to {
            Some(path) => Some(Mutex::new(
                OpenOptions::new().create(true).append(true).open(path)
                    .map_err(|e| format!("cannot open the file for pushes {}: {e}", path.display()))?,
            )),
            None => None,
        };

        Ok(FcmSender {
            project_id: account.project_id,
            app_package_name: cfg.app_package_name.clone(),
            token_uri,
            client,
            jwt: Mutex::new(jwt),
            token_cache: Mutex::new(AccessTokenCache::default()),
            to_file,
        })
    }

    pub fn project_id(&self) -> &str {
        &self.project_id
    }

    pub fn send(
        &self,
        fcm_token: &str,
        wake: &Wake,
    ) -> SendResult {
        self.post(fcm_token, self.build_payload(fcm_token, wake))
    }

    /// Send the push of the new form (RFed.md section 6.4): today's data
    /// message with two fields as its data, `id` as 32 hex characters and
    /// the encrypted wake as base64. Everything else is as `send` has it.
    pub fn send_wake(&self, fcm_token: &str, id: &[u8], wake: &[u8]) -> SendResult {
        let mut data = Map::new();
        data.insert("id".to_string(), Value::String(hex::encode(id)));
        data.insert("wake".to_string(), Value::String(STANDARD.encode(wake)));
        self.post(fcm_token, self.payload(fcm_token, data))
    }

    /// One push, once: to the file where `write_pushes_to` names one, and to
    /// Google otherwise.
    fn post(&self, fcm_token: &str, body: Value) -> SendResult {
        let url = format!("{FCM_HOST}/v1/projects/{}/messages:send", self.project_id);

        if let Some(file) = &self.to_file {
            return write_push(file, FCM_HOST, &url, fcm_token, &body);
        }

        let access_token = match self.access_token() {
            Ok(token) => token,
            Err(e) => {
                return SendResult {
                    success: false,
                    http_code: 0,
                    reason: Some(e),
                };
            }
        };

        let resp = self
            .client
            .post(&url)
            .bearer_auth(access_token)
            .json(&body)
            .send();

        match resp {
            Err(e) => SendResult {
                success: false,
                http_code: 0,
                reason: Some(e.to_string()),
            },
            Ok(r) => {
                let code = r.status().as_u16();
                let text = r.text().unwrap_or_default();
                if code == 200 {
                    SendResult {
                        success: true,
                        http_code: 200,
                        reason: None,
                    }
                } else {
                    SendResult {
                        success: false,
                        http_code: code,
                        reason: extract_fcm_error(&text).or_else(|| {
                            let trimmed = text.trim();
                            if trimmed.is_empty() {
                                None
                            } else {
                                Some(trimmed.to_string())
                            }
                        }),
                    }
                }
            }
        }
    }

    pub fn should_invalidate(http_code: u16, reason: Option<&str>) -> bool {
        match (http_code, reason) {
            (400 | 404, Some(reason)) => {
                let reason = reason.to_ascii_uppercase();
                reason.contains("UNREGISTERED")
                    || reason.contains("REGISTRATION_TOKEN_NOT_REGISTERED")
            }
            _ => false,
        }
    }

    fn access_token(&self) -> Result<String, String> {
        let now = now_secs();
        if let Some(token) = {
            let cache = self.token_cache.lock().unwrap_or_else(|e| e.into_inner());
            if cache.token.is_some() && (now + 60) < cache.expires_at {
                cache.token.clone()
            } else {
                None
            }
        } {
            return Ok(token);
        }

        let assertion = self
            .jwt
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .generate_assertion()?;

        let response = self
            .client
            .post(&self.token_uri)
            .form(&[
                ("grant_type", "urn:ietf:params:oauth:grant-type:jwt-bearer"),
                ("assertion", assertion.as_str()),
            ])
            .send()
            .map_err(|e| format!("oauth token exchange failed: {e}"))?;

        let code = response.status().as_u16();
        let text = response.text().unwrap_or_default();
        if code != 200 {
            let reason = extract_fcm_error(&text).unwrap_or_else(|| text.trim().to_string());
            return Err(format!("oauth token exchange failed: HTTP {code} {reason}"));
        }

        let parsed: AccessTokenResponse = serde_json::from_str(&text)
            .map_err(|e| format!("cannot parse oauth token response: {e}"))?;
        let expires_at = now + parsed.expires_in;

        let mut cache = self.token_cache.lock().unwrap_or_else(|e| e.into_inner());
        cache.token = Some(parsed.access_token.clone());
        cache.expires_at = expires_at;
        Ok(parsed.access_token)
    }

    fn build_payload(&self, fcm_token: &str, wake: &Wake) -> Value {
        self.payload(fcm_token, data_map(wake))
    }

    /// The push's body: a data message for one token, with the `android`
    /// block the bridge's settings give.
    fn payload(&self, fcm_token: &str, data: Map<String, Value>) -> Value {
        json!({
            "message": {
                "token": fcm_token,
                "data": data,
                "android": {
                    "priority": "HIGH",
                    "restricted_package_name": self.app_package_name,
                    "ttl": "30s"
                }
            }
        })
    }
}

/// Write one push as one line of JSON: the host it would go to, its URL, the
/// token it is for, its headers (all but `Authorization`) and its body as it
/// would be sent.
fn write_push(file: &Mutex<File>, host: &str, url: &str, token: &str, body: &Value) -> SendResult {
    let line = json!({
        "host": host,
        "url": url,
        "token": token,
        "headers": { "Content-Type": "application/json" },
        "body": body.to_string(),
    })
    .to_string()
        + "\n";
    let mut file = file.lock().unwrap_or_else(|e| e.into_inner());
    match file.write_all(line.as_bytes()) {
        Ok(()) => SendResult {
            success: true,
            http_code: 200,
            reason: None,
        },
        Err(e) => SendResult {
            success: false,
            http_code: 0,
            reason: Some(format!("cannot write the push to the file: {e}")),
        },
    }
}

/// The push's data map: the wake's hashes as hex, absent ones left out.
fn data_map(wake: &Wake) -> Map<String, Value> {
    let mut data = Map::new();
    data.insert("receiver".to_string(), Value::String(wake.receiver.clone()));
    for (key, value) in [("sender", &wake.sender), ("channel", &wake.channel), ("message", &wake.message)] {
        if let Some(value) = value {
            data.insert(key.to_string(), Value::String(value.clone()));
        }
    }
    data
}

fn extract_fcm_error(text: &str) -> Option<String> {
    let value: Value = serde_json::from_str(text).ok()?;
    if let Some(details) = value
        .get("error")
        .and_then(|e| e.get("details"))
        .and_then(|d| d.as_array())
    {
        for detail in details {
            if let Some(error_code) = detail.get("errorCode").and_then(|c| c.as_str()) {
                return Some(error_code.to_string());
            }
        }
    }

    value
        .get("error")
        .and_then(|e| e.get("status"))
        .and_then(|s| s.as_str())
        .map(|s| s.to_string())
        .or_else(|| {
            value
                .get("error")
                .and_then(|e| e.get("message"))
                .and_then(|m| m.as_str())
                .map(|m| m.to_string())
        })
}
#[cfg(test)]
pub mod tests {
    use super::{data_map, FcmSender, Wake, FCM_HOST};
    use crate::config::FcmConfig;
    use serde_json::{json, Value};

    /// A folder of this test's own, with a service account made for it: a key of nobody's.
    pub fn folder_with_an_account(name: &str) -> std::path::PathBuf {
        let folder = std::env::temp_dir().join(format!("fcm-bridge-test-{}-{name}", std::process::id()));
        let _ = std::fs::remove_dir_all(&folder);
        std::fs::create_dir_all(&folder).unwrap();
        let key = openssl::pkey::PKey::from_rsa(openssl::rsa::Rsa::generate(2048).unwrap()).unwrap();
        let account = json!({
            "project_id": "a-project",
            "client_email": "nobody@a-project.example",
            "private_key": String::from_utf8(key.private_key_to_pem_pkcs8().unwrap()).unwrap(),
        });
        std::fs::write(folder.join("account.json"), account.to_string()).unwrap();
        folder
    }

    pub fn config() -> FcmConfig {
        FcmConfig {
            service_account_key: String::new(),
            app_package_name: "com.example.app".to_string(),
            token_ttl: 3000,
        }
    }

    #[test]
    fn with_a_file_named_each_push_is_one_line_there_and_nothing_is_signed() {
        let folder = folder_with_an_account("file");
        let file = folder.join("pushes.jsonl");
        let sender = FcmSender::new(&config(), &folder.join("account.json"), Some(&file)).unwrap();
        let wake = Wake {
            receiver: "55".repeat(16),
            sender: None,
            channel: Some("33".repeat(16)),
            message: Some("22".repeat(32)),
        };

        let result = sender.send("a token", &wake);
        assert!(result.success);
        assert_eq!(result.http_code, 200);

        let written = std::fs::read_to_string(&file).unwrap();
        let lines: Vec<Value> = written.lines().map(|line| serde_json::from_str(line).unwrap()).collect();
        assert_eq!(
            lines,
            vec![json!({
                "host": FCM_HOST,
                "url": format!("{FCM_HOST}/v1/projects/a-project/messages:send"),
                "token": "a token",
                "headers": { "Content-Type": "application/json" },
                "body": sender.build_payload("a token", &wake).to_string(),
            })],
        );
        // No sign-in at Google was made or asked for.
        assert!(sender.token_cache.lock().unwrap().token.is_none());
        std::fs::remove_dir_all(&folder).unwrap();
    }

    #[test]
    fn the_body_of_a_push_is_as_it_was() {
        let folder = folder_with_an_account("body");
        let sender = FcmSender::new(&config(), &folder.join("account.json"), None).unwrap();
        let wake = Wake {
            receiver: "55".repeat(16),
            sender: None,
            channel: None,
            message: Some("22".repeat(32)),
        };
        assert_eq!(
            sender.build_payload("a token", &wake).to_string(),
            format!(
                r#"{{"message":{{"android":{{"priority":"HIGH","restricted_package_name":"com.example.app","ttl":"30s"}},"data":{{"message":"{}","receiver":"{}"}},"token":"a token"}}}}"#,
                "22".repeat(32), "55".repeat(16),
            ),
        );
        std::fs::remove_dir_all(&folder).unwrap();
    }

    #[test]
    fn the_push_of_the_new_form_carries_the_id_and_the_wake() {
        let folder = folder_with_an_account("new-form");
        let file = folder.join("pushes.jsonl");
        let sender = FcmSender::new(&config(), &folder.join("account.json"), Some(&file)).unwrap();
        let id = [0x1fu8; 16];
        // Base64 with the standard alphabet, padded: "+//+AAE=".
        let encrypted = [0xfbu8, 0xff, 0xfe, 0x00, 0x01];

        assert!(sender.send_wake("bob's token", &id, &encrypted).success);

        let written = std::fs::read_to_string(&file).unwrap();
        let lines: Vec<Value> = written.lines().map(|line| serde_json::from_str(line).unwrap()).collect();
        assert_eq!(
            lines,
            vec![json!({
                "host": FCM_HOST,
                "url": format!("{FCM_HOST}/v1/projects/a-project/messages:send"),
                "token": "bob's token",
                "headers": { "Content-Type": "application/json" },
                "body": format!(
                    r#"{{"message":{{"android":{{"priority":"HIGH","restricted_package_name":"com.example.app","ttl":"30s"}},"data":{{"id":"{}","wake":"+//+AAE="}},"token":"bob's token"}}}}"#,
                    "1f".repeat(16),
                ),
            })],
        );
        assert!(sender.token_cache.lock().unwrap().token.is_none());
        std::fs::remove_dir_all(&folder).unwrap();
    }

    #[test]
    fn the_push_names_the_message() {
        let wake = Wake {
            receiver: "55".repeat(16),
            sender: None,
            channel: None,
            message: Some("22".repeat(32)),
        };
        assert_eq!(
            Value::Object(data_map(&wake)),
            json!({ "receiver": "55".repeat(16), "message": "22".repeat(32) }),
        );
    }

    #[test]
    fn a_wake_without_a_message_has_no_message() {
        let wake = Wake { receiver: "55".repeat(16), sender: None, channel: Some("33".repeat(16)), message: None };
        assert_eq!(Value::Object(data_map(&wake)), json!({ "receiver": "55".repeat(16), "channel": "33".repeat(16) }));
    }
}
