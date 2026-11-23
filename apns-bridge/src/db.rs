//! SQLite-backed token registry: subscriber_hash (hex) → APNs device token,
//! and in a table of its own the tokens of the new form (RFed.md section
//! 6.4): wake address (hex) → push token.

use std::path::Path;
use std::time::{SystemTime, UNIX_EPOCH};

use rusqlite::{Connection, params};

fn now_secs() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

/// APNs environment a token was issued against.  Tokens are scoped to one
/// gateway (sandbox or production) and `BadDeviceToken` is returned when
/// pushing a sandbox token through prod (or vice versa), so the bridge has
/// to remember which gateway each token belongs to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ApnsEnv {
    Sandbox,
    Production,
}

impl ApnsEnv {
    pub fn as_db_str(self) -> &'static str {
        match self {
            ApnsEnv::Sandbox => "sandbox",
            ApnsEnv::Production => "production",
        }
    }

    pub fn parse(s: &str) -> Option<ApnsEnv> {
        match s.trim().to_lowercase().as_str() {
            "sandbox" | "development" | "dev" => Some(ApnsEnv::Sandbox),
            "production" | "prod" => Some(ApnsEnv::Production),
            _ => None,
        }
    }
}

/// How long a token of the new form lasts after its last `/register`
/// (RFed.md sections 6.4 and 10): one year.
pub const PUSH_TOKEN_LIFE_SECS: i64 = 365 * 24 * 60 * 60;

/// What the new form's table has for a wake address.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Filed {
    /// A token, and the environment it was registered with.
    Token(String, ApnsEnv),
    /// A token whose year was over. Looking at it removed it.
    Ended,
    /// Nothing.
    None,
}

pub struct TokenDB {
    conn: Connection,
}

impl TokenDB {
    /// Open (or create) the SQLite database at `path`.
    ///
    /// Schema migrations:
    ///   v1 → v2: add `env` column (default "production" for existing rows
    ///   so an existing prod-only deployment keeps working unchanged).
    pub fn open(path: &Path) -> Result<Self, rusqlite::Error> {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent).ok();
        }
        let conn = Connection::open(path)?;
        conn.execute_batch("PRAGMA journal_mode=WAL;")?;
        conn.execute_batch(
            "CREATE TABLE IF NOT EXISTS tokens (
                subscriber_hash TEXT NOT NULL PRIMARY KEY,
                apns_token      TEXT NOT NULL,
                registered      INTEGER NOT NULL,
                updated         INTEGER NOT NULL
            );",
        )?;

        // Add `env` column if it doesn't exist yet (migration from v1).
        let env_exists: bool = conn
            .prepare("PRAGMA table_info(tokens)")?
            .query_map([], |row| row.get::<_, String>(1))?
            .filter_map(Result::ok)
            .any(|name| name == "env");
        if !env_exists {
            conn.execute_batch(
                "ALTER TABLE tokens ADD COLUMN env TEXT NOT NULL DEFAULT 'production';",
            )?;
        }

        // The tokens of the new form (RFed.md section 6.4), in a table of
        // their own. `tokens` above stays exactly as it is.
        conn.execute_batch(
            "CREATE TABLE IF NOT EXISTS push_tokens (
                wake_address TEXT NOT NULL PRIMARY KEY,
                token        TEXT NOT NULL,
                env          TEXT NOT NULL,
                registered   INTEGER NOT NULL
            );",
        )?;

        Ok(TokenDB { conn })
    }

    /// Insert or update a subscriber_hash → (apns_token, env) mapping.
    pub fn register(
        &self,
        subscriber_hash: &str,
        apns_token: &str,
        env: ApnsEnv,
    ) -> Result<(), rusqlite::Error> {
        let now = now_secs();
        self.conn.execute(
            "INSERT INTO tokens (subscriber_hash, apns_token, env, registered, updated)
             VALUES (?1, ?2, ?3, ?4, ?4)
             ON CONFLICT(subscriber_hash) DO UPDATE SET
                 apns_token = excluded.apns_token,
                 env        = excluded.env,
                 updated    = excluded.updated",
            params![subscriber_hash, apns_token, env.as_db_str(), now],
        )?;
        Ok(())
    }

    /// Look up an APNs token + environment by subscriber_hash.
    pub fn get_token(
        &self,
        subscriber_hash: &str,
    ) -> Result<Option<(String, ApnsEnv)>, rusqlite::Error> {
        let mut stmt = self.conn.prepare_cached(
            "SELECT apns_token, env FROM tokens WHERE subscriber_hash = ?1 LIMIT 1",
        )?;
        let mut rows = stmt.query(params![subscriber_hash])?;
        if let Some(row) = rows.next()? {
            let token: String = row.get(0)?;
            let env_str: String = row.get(1)?;
            let env = ApnsEnv::parse(&env_str).unwrap_or(ApnsEnv::Production);
            Ok(Some((token, env)))
        } else {
            Ok(None)
        }
    }

    /// Remove a registration by subscriber_hash.  Returns true if a row was deleted.
    pub fn unregister(&self, subscriber_hash: &str) -> Result<bool, rusqlite::Error> {
        let n = self.conn.execute(
            "DELETE FROM tokens WHERE subscriber_hash = ?1",
            params![subscriber_hash],
        )?;
        Ok(n > 0)
    }

    /// Remove a registration by APNs token (called when APNs responds 410 / BadDeviceToken).
    /// Scoped to a specific environment so an identical hex string registered
    /// against the other gateway (theoretically possible) is not collateral.
    pub fn invalidate_token(&self, apns_token: &str, env: ApnsEnv) -> Result<(), rusqlite::Error> {
        self.conn.execute(
            "DELETE FROM tokens WHERE apns_token = ?1 AND env = ?2",
            params![apns_token, env.as_db_str()],
        )?;
        Ok(())
    }

    /// Total number of registered tokens.
    pub fn count(&self) -> Result<i64, rusqlite::Error> {
        self.conn
            .query_row("SELECT COUNT(*) FROM tokens", [], |row| row.get(0))
    }

    // ── The new form (RFed.md section 6.4) ──────────────────────────────────

    /// File `token` under `wake_address` (hex), in place of any token filed
    /// there. Its year begins now.
    pub fn push_register(&self, wake_address: &str, token: &str, env: ApnsEnv) -> Result<(), rusqlite::Error> {
        self.push_register_at(wake_address, token, env, now_secs())
    }

    pub(crate) fn push_register_at(&self, wake_address: &str, token: &str, env: ApnsEnv, now: i64) -> Result<(), rusqlite::Error> {
        self.conn.execute(
            "INSERT INTO push_tokens (wake_address, token, env, registered)
             VALUES (?1, ?2, ?3, ?4)
             ON CONFLICT(wake_address) DO UPDATE SET
                 token      = excluded.token,
                 env        = excluded.env,
                 registered = excluded.registered",
            params![wake_address, token, env.as_db_str(), now],
        )?;
        Ok(())
    }

    /// The token filed under `wake_address`. A token ends one year after its
    /// last `/register`: that is looked at here, when the token is wanted,
    /// and a token that has ended is removed here. Nothing else ends tokens
    /// by age.
    pub fn push_token(&self, wake_address: &str) -> Result<Filed, rusqlite::Error> {
        self.push_token_at(wake_address, now_secs())
    }

    pub(crate) fn push_token_at(&self, wake_address: &str, now: i64) -> Result<Filed, rusqlite::Error> {
        let ended = self.conn.execute(
            "DELETE FROM push_tokens WHERE wake_address = ?1 AND registered + ?2 <= ?3",
            params![wake_address, PUSH_TOKEN_LIFE_SECS, now],
        )?;
        if ended > 0 {
            return Ok(Filed::Ended);
        }
        let mut stmt = self.conn.prepare_cached(
            "SELECT token, env FROM push_tokens WHERE wake_address = ?1 LIMIT 1",
        )?;
        let mut rows = stmt.query(params![wake_address])?;
        if let Some(row) = rows.next()? {
            let token: String = row.get(0)?;
            let env: String = row.get(1)?;
            Ok(Filed::Token(token, ApnsEnv::parse(&env).unwrap_or(ApnsEnv::Production)))
        } else {
            Ok(Filed::None)
        }
    }

    /// Remove the token filed under `wake_address`. Returns true if there was one.
    pub fn push_unregister(&self, wake_address: &str) -> Result<bool, rusqlite::Error> {
        let n = self.conn.execute(
            "DELETE FROM push_tokens WHERE wake_address = ?1",
            params![wake_address],
        )?;
        Ok(n > 0)
    }

    /// Remove a token of the new form that Apple reports dead: by token and
    /// environment, as `invalidate_token` does for the old form's table.
    pub fn push_invalidate(&self, token: &str, env: ApnsEnv) -> Result<(), rusqlite::Error> {
        self.conn.execute(
            "DELETE FROM push_tokens WHERE token = ?1 AND env = ?2",
            params![token, env.as_db_str()],
        )?;
        Ok(())
    }

    /// Total number of tokens of the new form.
    pub fn push_count(&self) -> Result<i64, rusqlite::Error> {
        self.conn
            .query_row("SELECT COUNT(*) FROM push_tokens", [], |row| row.get(0))
    }
}

#[cfg(test)]
pub mod tests {
    use std::path::PathBuf;

    use rusqlite::Connection;

    use super::{ApnsEnv, Filed, TokenDB, PUSH_TOKEN_LIFE_SECS};

    /// A database file of this test's own.
    pub fn file(name: &str) -> PathBuf {
        let folder = std::env::temp_dir().join(format!("apns-bridge-db-test-{}-{name}", std::process::id()));
        let _ = std::fs::remove_dir_all(&folder);
        std::fs::create_dir_all(&folder).unwrap();
        folder.join("tokens.db")
    }

    fn old_rows(path: &PathBuf) -> Vec<(String, String, i64, i64, String)> {
        let conn = Connection::open(path).unwrap();
        let mut stmt = conn
            .prepare("SELECT subscriber_hash, apns_token, registered, updated, env FROM tokens ORDER BY subscriber_hash")
            .unwrap();
        let rows = stmt
            .query_map([], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?, row.get(4)?)))
            .unwrap();
        rows.map(Result::unwrap).collect()
    }

    #[test]
    fn a_token_of_the_new_form_is_filed_replaced_and_removed() {
        let db = TokenDB::open(&file("filed")).unwrap();
        let (a, b) = ("aa".repeat(16), "bb".repeat(16));
        assert_eq!(db.push_token(&a).unwrap(), Filed::None);

        db.push_register(&a, "first", ApnsEnv::Sandbox).unwrap();
        db.push_register(&b, "other", ApnsEnv::Production).unwrap();
        assert_eq!(db.push_token(&a).unwrap(), Filed::Token("first".into(), ApnsEnv::Sandbox));

        db.push_register(&a, "second", ApnsEnv::Production).unwrap();
        assert_eq!(db.push_token(&a).unwrap(), Filed::Token("second".into(), ApnsEnv::Production));
        assert_eq!(db.push_count().unwrap(), 2);

        assert!(db.push_unregister(&a).unwrap());
        assert!(!db.push_unregister(&a).unwrap());
        assert_eq!(db.push_token(&a).unwrap(), Filed::None);
        assert_eq!(db.push_token(&b).unwrap(), Filed::Token("other".into(), ApnsEnv::Production));
        assert_eq!(db.count().unwrap(), 0, "the old form's table took none of it");
    }

    #[test]
    fn a_token_ends_one_year_after_its_last_register_when_it_is_looked_at() {
        let db = TokenDB::open(&file("year")).unwrap();
        let a = "aa".repeat(16);
        let then = 1_700_000_000;
        db.push_register_at(&a, "token", ApnsEnv::Production, then).unwrap();

        let last = then + PUSH_TOKEN_LIFE_SECS - 1;
        assert_eq!(db.push_token_at(&a, last).unwrap(), Filed::Token("token".into(), ApnsEnv::Production));
        assert_eq!(db.push_count().unwrap(), 1);

        // A /register in that year gives the token a year from then.
        db.push_register_at(&a, "token", ApnsEnv::Production, last).unwrap();
        assert_eq!(
            db.push_token_at(&a, then + PUSH_TOKEN_LIFE_SECS).unwrap(),
            Filed::Token("token".into(), ApnsEnv::Production),
        );

        assert_eq!(db.push_token_at(&a, last + PUSH_TOKEN_LIFE_SECS).unwrap(), Filed::Ended);
        assert_eq!(db.push_count().unwrap(), 0, "a token that ended is removed when it is looked at");
        assert_eq!(db.push_token_at(&a, last + PUSH_TOKEN_LIFE_SECS).unwrap(), Filed::None);
    }

    #[test]
    fn a_dead_token_is_removed_from_its_own_table_only() {
        let db = TokenDB::open(&file("dead")).unwrap();
        let (a, b, c) = ("aa".repeat(16), "bb".repeat(16), "cc".repeat(16));
        let token = "ab".repeat(32);
        db.register(&a, &token, ApnsEnv::Production).unwrap();
        db.push_register(&a, &token, ApnsEnv::Production).unwrap();
        db.push_register(&b, &token, ApnsEnv::Sandbox).unwrap();
        db.push_register(&c, "another", ApnsEnv::Production).unwrap();

        db.push_invalidate(&token, ApnsEnv::Production).unwrap();
        assert_eq!(db.push_token(&a).unwrap(), Filed::None);
        assert_eq!(db.push_token(&b).unwrap(), Filed::Token(token.clone(), ApnsEnv::Sandbox));
        assert_eq!(db.push_token(&c).unwrap(), Filed::Token("another".into(), ApnsEnv::Production));
        assert_eq!(db.get_token(&a).unwrap(), Some((token.clone(), ApnsEnv::Production)), "the old form's row stays");

        db.invalidate_token(&token, ApnsEnv::Production).unwrap();
        assert_eq!(db.get_token(&a).unwrap(), None);
        assert_eq!(db.push_token(&b).unwrap(), Filed::Token(token, ApnsEnv::Sandbox), "the new form's row stays");
    }

    /// A database as each earlier version of the bridge wrote it: before
    /// tokens had an environment, and as the bridge on `main` writes it.
    #[test]
    fn a_database_written_before_the_new_form_is_opened_and_loses_nothing() {
        for with_env in [false, true] {
            let path = file(if with_env { "old-with-env" } else { "old-without-env" });
            {
                let conn = Connection::open(&path).unwrap();
                conn.execute_batch("PRAGMA journal_mode=WAL;").unwrap();
                conn.execute_batch(
                    "CREATE TABLE tokens (
                        subscriber_hash TEXT NOT NULL PRIMARY KEY,
                        apns_token      TEXT NOT NULL,
                        registered      INTEGER NOT NULL,
                        updated         INTEGER NOT NULL
                    );",
                )
                .unwrap();
                if with_env {
                    conn.execute_batch("ALTER TABLE tokens ADD COLUMN env TEXT NOT NULL DEFAULT 'production';").unwrap();
                    conn.execute(
                        "INSERT INTO tokens VALUES (?1, ?2, 100, 200, 'sandbox')",
                        rusqlite::params!["11".repeat(16), "ab".repeat(32)],
                    )
                    .unwrap();
                }
                conn.execute(
                    "INSERT INTO tokens (subscriber_hash, apns_token, registered, updated) VALUES (?1, ?2, 300, 400)",
                    rusqlite::params!["22".repeat(16), "cd".repeat(32)],
                )
                .unwrap();
            }
            let mut before = old_rows_or_default(&path, with_env);
            before.sort();

            let db = TokenDB::open(&path).unwrap();
            assert_eq!(db.push_count().unwrap(), 0);
            db.push_register(&"22".repeat(16), "a new token", ApnsEnv::Sandbox).unwrap();
            assert_eq!(db.get_token(&"22".repeat(16)).unwrap(), Some(("cd".repeat(32), ApnsEnv::Production)));
            if with_env {
                assert_eq!(db.get_token(&"11".repeat(16)).unwrap(), Some(("ab".repeat(32), ApnsEnv::Sandbox)));
            }
            drop(db);
            assert_eq!(old_rows(&path), before, "every old row is as it was");

            // Opened a second time: nothing is made anew, nothing is lost.
            let db = TokenDB::open(&path).unwrap();
            assert_eq!(db.push_token(&"22".repeat(16)).unwrap(), Filed::Token("a new token".into(), ApnsEnv::Sandbox));
            drop(db);
            assert_eq!(old_rows(&path), before);
        }
    }

    /// The old rows of a database that may not have the `env` column yet, as
    /// they read once it has it: a row from before is a production row.
    fn old_rows_or_default(path: &PathBuf, with_env: bool) -> Vec<(String, String, i64, i64, String)> {
        if with_env {
            return old_rows(path);
        }
        let conn = Connection::open(path).unwrap();
        let mut stmt = conn
            .prepare("SELECT subscriber_hash, apns_token, registered, updated FROM tokens ORDER BY subscriber_hash")
            .unwrap();
        let rows = stmt
            .query_map([], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?, "production".to_string())))
            .unwrap();
        rows.map(Result::unwrap).collect()
    }
}
