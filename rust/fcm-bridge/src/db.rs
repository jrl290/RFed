//! SQLite-backed token registry: subscriber_hash (hex) → FCM registration token,
//! and in a table of its own the tokens of the new form (RFed.md section
//! 6.4): wake address (hex) → push token.

use std::path::Path;
use std::time::{SystemTime, UNIX_EPOCH};

use rusqlite::{params, Connection};

fn now_secs() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

/// How long a token of the new form lasts after its last `/register`
/// (RFed.md sections 6.4 and 10): one year.
pub const PUSH_TOKEN_LIFE_SECS: i64 = 365 * 24 * 60 * 60;

/// What the new form's table has for a wake address.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Filed {
    /// A token.
    Token(String),
    /// A token whose year was over. Looking at it removed it.
    Ended,
    /// Nothing.
    None,
}

pub struct TokenDB {
    conn: Connection,
}

impl TokenDB {
    pub fn open(path: &Path) -> Result<Self, rusqlite::Error> {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent).ok();
        }
        let conn = Connection::open(path)?;
        conn.execute_batch("PRAGMA journal_mode=WAL;")?;
        conn.execute_batch(
            "CREATE TABLE IF NOT EXISTS tokens (
                subscriber_hash TEXT NOT NULL PRIMARY KEY,
                fcm_token       TEXT NOT NULL,
                registered      INTEGER NOT NULL,
                updated         INTEGER NOT NULL
            );",
        )?;

        // The tokens of the new form (RFed.md section 6.4), in a table of
        // their own. `tokens` above stays exactly as it is.
        conn.execute_batch(
            "CREATE TABLE IF NOT EXISTS push_tokens (
                wake_address TEXT NOT NULL PRIMARY KEY,
                token        TEXT NOT NULL,
                registered   INTEGER NOT NULL
            );",
        )?;
        Ok(TokenDB { conn })
    }

    pub fn register(&self, subscriber_hash: &str, fcm_token: &str) -> Result<(), rusqlite::Error> {
        let now = now_secs();
        self.conn.execute(
            "INSERT INTO tokens (subscriber_hash, fcm_token, registered, updated)
             VALUES (?1, ?2, ?3, ?3)
             ON CONFLICT(subscriber_hash) DO UPDATE SET
                 fcm_token = excluded.fcm_token,
                 updated   = excluded.updated",
            params![subscriber_hash, fcm_token, now],
        )?;
        Ok(())
    }

    pub fn get_token(&self, subscriber_hash: &str) -> Result<Option<String>, rusqlite::Error> {
        let mut stmt = self.conn.prepare_cached(
            "SELECT fcm_token FROM tokens WHERE subscriber_hash = ?1 LIMIT 1",
        )?;
        let mut rows = stmt.query(params![subscriber_hash])?;
        if let Some(row) = rows.next()? {
            Ok(Some(row.get(0)?))
        } else {
            Ok(None)
        }
    }

    pub fn unregister(&self, subscriber_hash: &str) -> Result<bool, rusqlite::Error> {
        let n = self.conn.execute(
            "DELETE FROM tokens WHERE subscriber_hash = ?1",
            params![subscriber_hash],
        )?;
        Ok(n > 0)
    }

    pub fn invalidate_token(&self, fcm_token: &str) -> Result<(), rusqlite::Error> {
        self.conn.execute(
            "DELETE FROM tokens WHERE fcm_token = ?1",
            params![fcm_token],
        )?;
        Ok(())
    }

    pub fn count(&self) -> Result<i64, rusqlite::Error> {
        self.conn
            .query_row("SELECT COUNT(*) FROM tokens", [], |row| row.get(0))
    }

    // ── The new form (RFed.md section 6.4) ──────────────────────────────────

    /// File `token` under `wake_address` (hex), in place of any token filed
    /// there. Its year begins now.
    pub fn push_register(&self, wake_address: &str, token: &str) -> Result<(), rusqlite::Error> {
        self.push_register_at(wake_address, token, now_secs())
    }

    pub(crate) fn push_register_at(&self, wake_address: &str, token: &str, now: i64) -> Result<(), rusqlite::Error> {
        self.conn.execute(
            "INSERT INTO push_tokens (wake_address, token, registered)
             VALUES (?1, ?2, ?3)
             ON CONFLICT(wake_address) DO UPDATE SET
                 token      = excluded.token,
                 registered = excluded.registered",
            params![wake_address, token, now],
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
            "SELECT token FROM push_tokens WHERE wake_address = ?1 LIMIT 1",
        )?;
        let mut rows = stmt.query(params![wake_address])?;
        if let Some(row) = rows.next()? {
            Ok(Filed::Token(row.get(0)?))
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

    /// Remove a token of the new form that Google reports dead: by token, as
    /// `invalidate_token` does for the old form's table.
    pub fn push_invalidate(&self, token: &str) -> Result<(), rusqlite::Error> {
        self.conn.execute(
            "DELETE FROM push_tokens WHERE token = ?1",
            params![token],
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

    use super::{Filed, TokenDB, PUSH_TOKEN_LIFE_SECS};

    /// A database file of this test's own.
    pub fn file(name: &str) -> PathBuf {
        let folder = std::env::temp_dir().join(format!("fcm-bridge-db-test-{}-{name}", std::process::id()));
        let _ = std::fs::remove_dir_all(&folder);
        std::fs::create_dir_all(&folder).unwrap();
        folder.join("tokens.db")
    }

    fn old_rows(path: &PathBuf) -> Vec<(String, String, i64, i64)> {
        let conn = Connection::open(path).unwrap();
        let mut stmt = conn
            .prepare("SELECT subscriber_hash, fcm_token, registered, updated FROM tokens ORDER BY subscriber_hash")
            .unwrap();
        let rows = stmt
            .query_map([], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)))
            .unwrap();
        rows.map(Result::unwrap).collect()
    }

    #[test]
    fn a_token_of_the_new_form_is_filed_replaced_and_removed() {
        let db = TokenDB::open(&file("filed")).unwrap();
        let (a, b) = ("aa".repeat(16), "bb".repeat(16));
        assert_eq!(db.push_token(&a).unwrap(), Filed::None);

        db.push_register(&a, "first").unwrap();
        db.push_register(&b, "other").unwrap();
        assert_eq!(db.push_token(&a).unwrap(), Filed::Token("first".into()));

        db.push_register(&a, "second").unwrap();
        assert_eq!(db.push_token(&a).unwrap(), Filed::Token("second".into()));
        assert_eq!(db.push_count().unwrap(), 2);

        assert!(db.push_unregister(&a).unwrap());
        assert!(!db.push_unregister(&a).unwrap());
        assert_eq!(db.push_token(&a).unwrap(), Filed::None);
        assert_eq!(db.push_token(&b).unwrap(), Filed::Token("other".into()));
        assert_eq!(db.count().unwrap(), 0, "the old form's table took none of it");
    }

    #[test]
    fn a_token_ends_one_year_after_its_last_register_when_it_is_looked_at() {
        let db = TokenDB::open(&file("year")).unwrap();
        let a = "aa".repeat(16);
        let then = 1_700_000_000;
        db.push_register_at(&a, "token", then).unwrap();

        let last = then + PUSH_TOKEN_LIFE_SECS - 1;
        assert_eq!(db.push_token_at(&a, last).unwrap(), Filed::Token("token".into()));
        assert_eq!(db.push_count().unwrap(), 1);

        // A /register in that year gives the token a year from then.
        db.push_register_at(&a, "token", last).unwrap();
        assert_eq!(db.push_token_at(&a, then + PUSH_TOKEN_LIFE_SECS).unwrap(), Filed::Token("token".into()));

        assert_eq!(db.push_token_at(&a, last + PUSH_TOKEN_LIFE_SECS).unwrap(), Filed::Ended);
        assert_eq!(db.push_count().unwrap(), 0, "a token that ended is removed when it is looked at");
        assert_eq!(db.push_token_at(&a, last + PUSH_TOKEN_LIFE_SECS).unwrap(), Filed::None);
    }

    #[test]
    fn a_dead_token_is_removed_from_its_own_table_only() {
        let db = TokenDB::open(&file("dead")).unwrap();
        let (a, b) = ("aa".repeat(16), "bb".repeat(16));
        db.register(&a, "the token").unwrap();
        db.push_register(&a, "the token").unwrap();
        db.push_register(&b, "another").unwrap();

        db.push_invalidate("the token").unwrap();
        assert_eq!(db.push_token(&a).unwrap(), Filed::None);
        assert_eq!(db.push_token(&b).unwrap(), Filed::Token("another".into()));
        assert_eq!(db.get_token(&a).unwrap(), Some("the token".to_string()), "the old form's row stays");

        db.push_register(&a, "the token").unwrap();
        db.invalidate_token("the token").unwrap();
        assert_eq!(db.get_token(&a).unwrap(), None);
        assert_eq!(db.push_token(&a).unwrap(), Filed::Token("the token".into()), "the new form's row stays");
    }

    /// A database as the bridge on `main` writes it.
    #[test]
    fn a_database_written_before_the_new_form_is_opened_and_loses_nothing() {
        let path = file("old");
        {
            let conn = Connection::open(&path).unwrap();
            conn.execute_batch("PRAGMA journal_mode=WAL;").unwrap();
            conn.execute_batch(
                "CREATE TABLE tokens (
                    subscriber_hash TEXT NOT NULL PRIMARY KEY,
                    fcm_token       TEXT NOT NULL,
                    registered      INTEGER NOT NULL,
                    updated         INTEGER NOT NULL
                );",
            )
            .unwrap();
            conn.execute("INSERT INTO tokens VALUES (?1, 'one token', 100, 200)", rusqlite::params!["11".repeat(16)]).unwrap();
            conn.execute("INSERT INTO tokens VALUES (?1, 'two token', 300, 400)", rusqlite::params!["22".repeat(16)]).unwrap();
        }
        let before = old_rows(&path);
        assert_eq!(before.len(), 2);

        let db = TokenDB::open(&path).unwrap();
        assert_eq!(db.push_count().unwrap(), 0);
        db.push_register(&"22".repeat(16), "a new token").unwrap();
        assert_eq!(db.get_token(&"22".repeat(16)).unwrap(), Some("two token".to_string()));
        drop(db);
        assert_eq!(old_rows(&path), before, "every old row is as it was");

        // Opened a second time: nothing is made anew, nothing is lost.
        let db = TokenDB::open(&path).unwrap();
        assert_eq!(db.push_token(&"22".repeat(16)).unwrap(), Filed::Token("a new token".into()));
        drop(db);
        assert_eq!(old_rows(&path), before);
    }
}