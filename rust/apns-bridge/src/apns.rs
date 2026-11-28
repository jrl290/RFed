//! APNs HTTP/2 push notification sender.
//!
//! Uses `reqwest` blocking client with rustls (no system OpenSSL required)
//! and HTTP/2 prior knowledge to talk to Apple's push notification servers.

use std::fs::{File, OpenOptions};
use std::io::Write;
use std::path::Path;
use std::sync::Mutex;

use base64::engine::general_purpose::STANDARD;
use base64::Engine;
use serde_json::{json, Map, Value};

use crate::config::ApnsConfig;
use crate::db::ApnsEnv;
use crate::jwt::ApnsJwt;

const PROD_HOST:    &str = "https://api.push.apple.com";
const SANDBOX_HOST: &str = "https://api.sandbox.push.apple.com";

/// Per-environment APNs endpoint state.  The same `.p8` key works for both
/// gateways but each provider connection still needs its own JWT signer
/// (Apple keys the auth tokens to the gateway pool).
struct EnvClient {
    host:   &'static str,
    jwt:    Mutex<ApnsJwt>,
    client: reqwest::blocking::Client,
}

pub struct ApnsSender {
    bundle_id:   String,
    push_type:   String,
    alert_title: String,
    alert_body:  String,
    prod:        EnvClient,
    sandbox:     EnvClient,
    /// Default environment used when a registration omits the `env` field
    /// (kept for backward compatibility with v1 clients).
    default_env: ApnsEnv,
    /// For checks (`write_pushes_to`): each push is written here as one line
    /// and is not sent. Apple is not contacted, and no sign-in token is made.
    to_file:     Option<Mutex<File>>,
}

/// A wake from rfed, its hashes as lowercase hex (RFed-spec Notify.md
/// "Wake packet"). `message` is the stored item's transient id, 64 chars.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Wake {
    pub receiver: String,
    pub sender:   Option<String>,
    pub channel:  Option<String>,
    pub message:  Option<String>,
}

pub struct SendResult {
    pub success:   bool,
    pub http_code: u16,
    pub reason:    Option<String>,
}

impl ApnsSender {
    pub fn new(cfg: &ApnsConfig, key_file: &Path, write_pushes_to: Option<&Path>) -> Result<Self, String> {
        let mk_client = || {
            reqwest::blocking::ClientBuilder::new()
                .use_rustls_tls()
                .http2_prior_knowledge()
                .timeout(std::time::Duration::from_secs(10))
                .build()
                .map_err(|e| format!("failed to build HTTP client: {e}"))
        };

        let prod = EnvClient {
            host:   PROD_HOST,
            jwt:    Mutex::new(ApnsJwt::from_file(
                key_file, &cfg.key_id, &cfg.team_id, cfg.token_ttl,
            )?),
            client: mk_client()?,
        };
        let sandbox = EnvClient {
            host:   SANDBOX_HOST,
            jwt:    Mutex::new(ApnsJwt::from_file(
                key_file, &cfg.key_id, &cfg.team_id, cfg.token_ttl,
            )?),
            client: mk_client()?,
        };

        let default_env = if cfg.sandbox { ApnsEnv::Sandbox } else { ApnsEnv::Production };

        let to_file = match write_pushes_to {
            Some(path) => Some(Mutex::new(
                OpenOptions::new().create(true).append(true).open(path)
                    .map_err(|e| format!("cannot open the file for pushes {}: {e}", path.display()))?,
            )),
            None => None,
        };

        Ok(ApnsSender {
            bundle_id:   cfg.bundle_id.clone(),
            push_type:   cfg.push_type.clone(),
            alert_title: cfg.alert_title.clone(),
            alert_body:  cfg.alert_body.clone(),
            prod,
            sandbox,
            default_env,
            to_file,
        })
    }

    /// Default environment for tokens registered without an explicit `env`
    /// field (used to back-fill v1-protocol registrations).
    pub fn default_env(&self) -> ApnsEnv {
        self.default_env
    }

    fn endpoint(&self, env: ApnsEnv) -> &EnvClient {
        match env {
            ApnsEnv::Production => &self.prod,
            ApnsEnv::Sandbox    => &self.sandbox,
        }
    }

    /// Send a push notification through the gateway matching `env`.
    /// Returns success flag, HTTP status code, and optional reason.
    pub fn send(
        &self,
        apns_token:   &str,
        env:          ApnsEnv,
        wake:         &Wake,
    ) -> SendResult {
        let ep  = self.endpoint(env);
        let url = format!("{}/3/device/{}", ep.host, apns_token);
        self.post(ep, &url, apns_token, &self.headers(wake), self.build_payload(wake))
    }

    /// Send the push of the new form (RFed.md section 6.4) through the
    /// gateway matching `env`: under `rfed` it carries `id` as 32 hex
    /// characters and the encrypted wake as base64, and `id` is its collapse
    /// id. Everything else is as `send` has it. A token of the new form is
    /// any string, so it is written into the URL as one segment of the path.
    pub fn send_wake(
        &self,
        apns_token:   &str,
        env:          ApnsEnv,
        id:           &[u8],
        wake:         &[u8],
    ) -> SendResult {
        let ep  = self.endpoint(env);
        let url = format!("{}/3/device/{}", ep.host, path_segment(apns_token));
        let id  = hex::encode(id);
        let body = self.payload(json!({ "id": id, "wake": STANDARD.encode(wake) }));
        self.post(ep, &url, apns_token, &self.headers_with(Some(&id)), body)
    }

    /// One push, once: to the file where `write_pushes_to` names one, and to
    /// Apple otherwise.
    fn post(
        &self,
        ep:           &EnvClient,
        url:          &str,
        apns_token:   &str,
        headers:      &[(&'static str, String)],
        body:         String,
    ) -> SendResult {
        if let Some(file) = &self.to_file {
            return write_push(file, ep.host, url, apns_token, headers, &body);
        }

        let token = {
            let mut jwt = ep.jwt.lock().unwrap_or_else(|e| e.into_inner());
            jwt.get().to_string()
        };

        let mut request = ep
            .client
            .post(url)
            .header("Authorization", format!("bearer {token}"));
        for (name, value) in headers {
            request = request.header(*name, value);
        }
        let resp = request.body(body).send();

        match resp {
            Err(e) => SendResult { success: false, http_code: 0, reason: Some(e.to_string()) },
            Ok(r) => {
                let code = r.status().as_u16();
                if code == 200 {
                    SendResult { success: true, http_code: 200, reason: None }
                } else {
                    let reason = r
                        .json::<Value>()
                        .ok()
                        .and_then(|v| v["reason"].as_str().map(|s: &str| s.to_string()));
                    SendResult { success: false, http_code: code, reason }
                }
            }
        }
    }

    /// True when APNs indicates the token is permanently invalid and should be purged.
    pub fn should_invalidate(http_code: u16, reason: Option<&str>) -> bool {
        http_code == 410 || (http_code == 400 && reason == Some("BadDeviceToken"))
    }

    /// The push's headers in the order they are sent, all but `Authorization`.
    fn headers(&self, wake: &Wake) -> Vec<(&'static str, String)> {
        self.headers_with(collapse_id(wake))
    }

    fn headers_with(&self, collapse_id: Option<&str>) -> Vec<(&'static str, String)> {
        let mut headers = vec![
            ("apns-topic", self.bundle_id.clone()),
            ("apns-push-type", self.push_type.clone()),
            ("apns-priority", "10".to_string()),
            ("Content-Type", "application/json".to_string()),
        ];
        if let Some(id) = collapse_id {
            headers.push(("apns-collapse-id", id.to_string()));
        }
        headers
    }

    fn build_payload(&self, wake: &Wake) -> String {
        self.payload(rfed_dictionary(wake))
    }

    /// The push's body: `aps` as the settings have it, and `rfed`.
    fn payload(&self, rfed: Value) -> String {
        json!({
            "aps": {
                "alert": { "title": self.alert_title, "body": self.alert_body },
                "sound": "default",
                "mutable-content": 1
            },
            "rfed": rfed
        })
        .to_string()
    }
}

/// A token as one segment of a URL's path: every byte that is not a letter,
/// a digit or one of `-._~` is written as `%XX`. A device token of Apple's
/// is hex and stays as it is.
fn path_segment(token: &str) -> String {
    let mut segment = String::with_capacity(token.len());
    for byte in token.bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'.' | b'_' | b'~') {
            segment.push(byte as char);
        } else {
            segment.push_str(&format!("%{byte:02X}"));
        }
    }
    segment
}

/// Write one push as one line of JSON: the host it would go to, its URL, the
/// token it is for, its headers (all but `Authorization`) and its body as it
/// would be sent.
fn write_push(
    file:    &Mutex<File>,
    host:    &str,
    url:     &str,
    token:   &str,
    headers: &[(&'static str, String)],
    body:    &str,
) -> SendResult {
    let headers: Map<String, Value> = headers
        .iter()
        .map(|(name, value)| (name.to_string(), json!(value)))
        .collect();
    let line = json!({ "host": host, "url": url, "token": token, "headers": headers, "body": body }).to_string() + "\n";
    let mut file = file.lock().unwrap_or_else(|e| e.into_inner());
    match file.write_all(line.as_bytes()) {
        Ok(()) => SendResult { success: true, http_code: 200, reason: None },
        Err(e) => SendResult {
            success:   false,
            http_code: 0,
            reason:    Some(format!("cannot write the push to the file: {e}")),
        },
    }
}

/// The push's `rfed` dictionary: the wake's hashes as hex, absent ones left out.
fn rfed_dictionary(wake: &Wake) -> Value {
    let mut rfed = json!({ "receiver": wake.receiver });
    if let Some(s) = &wake.sender  { rfed["sender"]  = json!(s); }
    if let Some(c) = &wake.channel { rfed["channel"] = json!(c); }
    if let Some(m) = &wake.message { rfed["message"] = json!(m); }
    rfed
}

/// The `apns-collapse-id` of the wake's push: its message's transient id, so
/// APNs shows repeated wakes for one item as one notification. 64 hex chars,
/// the header's limit.
fn collapse_id(wake: &Wake) -> Option<&str> {
    wake.message.as_deref()
}

#[cfg(test)]
pub mod tests {
    use super::{collapse_id, path_segment, rfed_dictionary, ApnsSender, Wake, PROD_HOST, SANDBOX_HOST};
    use crate::config::ApnsConfig;
    use crate::db::ApnsEnv;
    use serde_json::{json, Value};

    /// A folder of this test's own, with a key made for it: a key of nobody's.
    pub fn folder_with_a_key(name: &str) -> std::path::PathBuf {
        let folder = std::env::temp_dir().join(format!("apns-bridge-test-{}-{name}", std::process::id()));
        let _ = std::fs::remove_dir_all(&folder);
        std::fs::create_dir_all(&folder).unwrap();
        let group = openssl::ec::EcGroup::from_curve_name(openssl::nid::Nid::X9_62_PRIME256V1).unwrap();
        let key = openssl::pkey::PKey::from_ec_key(openssl::ec::EcKey::generate(&group).unwrap()).unwrap();
        std::fs::write(folder.join("key.p8"), key.private_key_to_pem_pkcs8().unwrap()).unwrap();
        folder
    }

    pub fn config() -> ApnsConfig {
        ApnsConfig {
            key_file:    String::new(),
            key_id:      "KEY0000000".to_string(),
            team_id:     "TEAM000000".to_string(),
            bundle_id:   "com.example.app".to_string(),
            sandbox:     false,
            push_type:   "alert".to_string(),
            alert_title: "New message".to_string(),
            alert_body:  "You have a new message waiting.".to_string(),
            token_ttl:   3000,
        }
    }

    #[test]
    fn with_a_file_named_each_push_is_one_line_there_and_nothing_is_signed() {
        let folder = folder_with_a_key("file");
        let file = folder.join("pushes.jsonl");
        let sender = ApnsSender::new(&config(), &folder.join("key.p8"), Some(&file)).unwrap();
        let token = "ab".repeat(32);
        let message = "22".repeat(32);

        let first = sender.send(&token, ApnsEnv::Sandbox, &wake(Some(&message)));
        let second = sender.send(&token, ApnsEnv::Production, &wake(None));
        assert!(first.success && second.success);
        assert_eq!((first.http_code, second.http_code), (200, 200));

        let written = std::fs::read_to_string(&file).unwrap();
        let lines: Vec<Value> = written.lines().map(|line| serde_json::from_str(line).unwrap()).collect();
        assert_eq!(lines.len(), 2);
        assert_eq!(
            lines[0],
            json!({
                "host": SANDBOX_HOST,
                "url": format!("{SANDBOX_HOST}/3/device/{token}"),
                "token": token,
                "headers": {
                    "apns-topic": "com.example.app",
                    "apns-push-type": "alert",
                    "apns-priority": "10",
                    "Content-Type": "application/json",
                    "apns-collapse-id": message,
                },
                "body": sender.build_payload(&wake(Some(&message))),
            }),
        );
        assert_eq!(lines[1]["host"], json!(PROD_HOST));
        assert_eq!(lines[1]["url"], json!(format!("{PROD_HOST}/3/device/{token}")));
        assert_eq!(lines[1]["headers"].get("apns-collapse-id"), None);
        assert_eq!(lines[1]["body"], json!(sender.build_payload(&wake(None))));

        // No sign-in token was made for either host.
        assert!(!sender.sandbox.jwt.lock().unwrap().has_token());
        assert!(!sender.prod.jwt.lock().unwrap().has_token());
        std::fs::remove_dir_all(&folder).unwrap();
    }

    #[test]
    fn the_body_of_a_push_is_as_it_was() {
        let folder = folder_with_a_key("body");
        let sender = ApnsSender::new(&config(), &folder.join("key.p8"), None).unwrap();
        let message = "22".repeat(32);
        assert_eq!(
            sender.build_payload(&wake(Some(&message))),
            format!(
                r#"{{"aps":{{"alert":{{"body":"You have a new message waiting.","title":"New message"}},"mutable-content":1,"sound":"default"}},"rfed":{{"channel":"{}","message":"{}","receiver":"{}"}}}}"#,
                "33".repeat(16), message, "55".repeat(16),
            ),
        );
        std::fs::remove_dir_all(&folder).unwrap();
    }

    fn wake(message: Option<&str>) -> Wake {
        Wake {
            receiver: "55".repeat(16),
            sender:   None,
            channel:  Some("33".repeat(16)),
            message:  message.map(str::to_string),
        }
    }

    #[test]
    fn the_push_of_the_new_form_carries_the_id_and_the_wake() {
        let folder = folder_with_a_key("new-form");
        let file = folder.join("pushes.jsonl");
        let sender = ApnsSender::new(&config(), &folder.join("key.p8"), Some(&file)).unwrap();
        let id = [0x1fu8; 16];
        // Base64 with the standard alphabet, padded: "+//+AAE=".
        let encrypted = [0xfbu8, 0xff, 0xfe, 0x00, 0x01];

        assert!(sender.send_wake("bob's token", ApnsEnv::Sandbox, &id, &encrypted).success);
        assert!(sender.send_wake(&"ab".repeat(32), ApnsEnv::Production, &id, &[]).success);

        let written = std::fs::read_to_string(&file).unwrap();
        let lines: Vec<Value> = written.lines().map(|line| serde_json::from_str(line).unwrap()).collect();
        assert_eq!(lines.len(), 2);
        assert_eq!(
            lines[0],
            json!({
                "host": SANDBOX_HOST,
                "url": format!("{SANDBOX_HOST}/3/device/bob%27s%20token"),
                "token": "bob's token",
                "headers": {
                    "apns-topic": "com.example.app",
                    "apns-push-type": "alert",
                    "apns-priority": "10",
                    "Content-Type": "application/json",
                    "apns-collapse-id": "1f".repeat(16),
                },
                "body": format!(
                    r#"{{"aps":{{"alert":{{"body":"You have a new message waiting.","title":"New message"}},"mutable-content":1,"sound":"default"}},"rfed":{{"id":"{}","wake":"+//+AAE="}}}}"#,
                    "1f".repeat(16),
                ),
            }),
        );
        assert_eq!(lines[1]["host"], json!(PROD_HOST));
        assert_eq!(lines[1]["url"], json!(format!("{PROD_HOST}/3/device/{}", "ab".repeat(32))));
        let body: Value = serde_json::from_str(lines[1]["body"].as_str().unwrap()).unwrap();
        assert_eq!(body["rfed"], json!({ "id": "1f".repeat(16), "wake": "" }));
        assert_eq!(body["aps"], serde_json::from_str::<Value>(&sender.build_payload(&wake(None))).unwrap()["aps"]);

        assert!(!sender.sandbox.jwt.lock().unwrap().has_token());
        assert!(!sender.prod.jwt.lock().unwrap().has_token());
        std::fs::remove_dir_all(&folder).unwrap();
    }

    #[test]
    fn a_token_is_one_segment_of_the_path() {
        let hex_token = "0123456789abcdef".repeat(4);
        assert_eq!(path_segment(&hex_token), hex_token);
        assert_eq!(path_segment("bob's token"), "bob%27s%20token");
        assert_eq!(path_segment("a/b?c#d%e"), "a%2Fb%3Fc%23d%25e");
        assert_eq!(path_segment("../é"), "..%2F%C3%A9");
    }

    #[test]
    fn the_push_names_the_message() {
        let message = "22".repeat(32);
        assert_eq!(
            rfed_dictionary(&wake(Some(&message))),
            json!({ "receiver": "55".repeat(16), "channel": "33".repeat(16), "message": message }),
        );
        assert_eq!(collapse_id(&wake(Some(&message))), Some(message.as_str()));
        assert_eq!(message.len(), 64, "apns-collapse-id holds at most 64 bytes");
    }

    #[test]
    fn a_wake_without_a_message_has_no_message_and_no_collapse_id() {
        assert_eq!(rfed_dictionary(&wake(None)), json!({ "receiver": "55".repeat(16), "channel": "33".repeat(16) }));
        assert_eq!(collapse_id(&wake(None)), None);
    }
}
