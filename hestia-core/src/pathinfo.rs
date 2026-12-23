//! Path metadata from the Nix store database (direct SQLite reads).
//!
//! The write pipeline needs `PathInfo` (nar hash/size, references,
//! signatures, …) for every path it considers pushing. It reads the store's
//! SQLite database directly via harmonia-store-db — the same access path
//! harmonia-cache uses in production.
//!
//! Why not the nix-daemon protocol: a daemon only exists on multi-user
//! installs, while the database exists wherever paths were built — and a
//! post-build-hook by definition runs on the machine that built the paths.
//! Direct reads also make tests hermetic: a scratch store created with
//! `nix-store --store 'local?store=…' --add` is queryable without spawning
//! a daemon process.

use std::collections::{BTreeSet, VecDeque};
use std::path::{Path, PathBuf};

use harmonia_store_db::{StoreDb, ValidPathInfo};
use harmonia_store_path::StorePath;

// Re-export so callers can construct custom store dirs without depending on
// harmonia crates directly.
pub use harmonia_store_path::StoreDir;

use crate::manifest::{Hash32, PathHash};

/// Default location of the Nix store database.
pub const DEFAULT_DB_PATH: &str = "/nix/var/nix/db/db.sqlite";

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("store database error: {0}")]
    Database(#[from] harmonia_store_db::Error),
}

/// Everything the write pipeline needs to know about one valid store path.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PathInfo {
    pub store_path: StorePath,
    /// SHA-256 of the path's NAR serialization.
    pub nar_hash: Hash32,
    pub nar_size: u64,
    /// Store paths this path references (may include itself).
    pub references: Vec<StorePath>,
    /// Deriver store path, if known.
    pub deriver: Option<StorePath>,
    /// Content address (nix text form, e.g. `fixed:r:sha256:…`), if the
    /// path is content-addressed.
    pub ca: Option<String>,
    /// As stored (`name:signature`), because harmonia only parses Ed25519.
    pub signatures: Vec<String>,
}

impl PathInfo {
    /// Manifest key for this path.
    pub fn path_hash(&self) -> PathHash {
        PathHash::from_store_path(&self.store_path)
    }
}

/// Result of looking up one path string.
#[derive(Debug)]
pub enum Lookup {
    /// The path is valid; here is its metadata.
    Found(Box<PathInfo>),
    /// The path is well-formed but not registered in the database.
    Unknown,
    /// The path string is not a valid store path for this store.
    Malformed { reason: String },
}

fn convert(record: ValidPathInfo) -> PathInfo {
    let info = record.info;
    PathInfo {
        nar_hash: Hash32(
            info.nar_hash
                .digest_bytes()
                .try_into()
                .expect("NarHash is always 32 bytes"),
        ),
        nar_size: info.nar_size,
        references: info.references.into_iter().collect(),
        deriver: info.deriver,
        ca: info.ca.map(|ca| ca.to_string()),
        signatures: record
            .sigs
            .iter()
            .flat_map(|sigs| sigs.split_whitespace())
            .map(str::to_owned)
            .collect(),
        store_path: record.path,
    }
}

/// Read-only client for a Nix store database.
///
/// Holds no open connection: each query batch opens the database read-only
/// (without SQLite's immutable flag), so concurrent registrations by nix
/// builds running in the same job are visible. All methods are synchronous
/// (rusqlite); callers in async context should wrap batches in
/// `spawn_blocking`.
#[derive(Debug, Clone)]
pub struct StoreDatabase {
    db_path: PathBuf,
    store_dir: StoreDir,
}

impl StoreDatabase {
    /// A database for the default store dir (`/nix/store`) at a custom
    /// database location.
    pub fn new(db_path: impl Into<PathBuf>) -> Self {
        Self {
            db_path: db_path.into(),
            store_dir: StoreDir::default(),
        }
    }

    /// A database for a non-default store dir (scratch stores in tests,
    /// `local?store=…` setups).
    pub fn with_store_dir(db_path: impl Into<PathBuf>, store_dir: StoreDir) -> Self {
        Self {
            db_path: db_path.into(),
            store_dir,
        }
    }

    pub fn store_dir(&self) -> &StoreDir {
        &self.store_dir
    }

    pub fn db_path(&self) -> &Path {
        &self.db_path
    }

    fn open(&self) -> Result<StoreDb, Error> {
        Ok(StoreDb::open_readonly(&self.db_path)?)
    }

    /// Verify the database exists and has a valid schema.
    pub fn ping(&self) -> Result<(), Error> {
        let db = self.open()?;
        db.count_valid_paths()?;
        Ok(())
    }

    /// Look up one absolute store path.
    pub fn query(&self, store_path: &str) -> Result<Lookup, Error> {
        let db = self.open()?;
        self.lookup_one(&db, store_path)
    }

    /// Look up many paths over a single database connection.
    ///
    /// Per-path problems (malformed, unknown) are reported as [`Lookup`]
    /// variants; only database-level failures are errors.
    pub fn query_batch(
        &self,
        store_paths: impl IntoIterator<Item = String>,
    ) -> Result<Vec<(String, Lookup)>, Error> {
        let store_paths: Vec<String> = store_paths.into_iter().collect();
        if store_paths.is_empty() {
            // No queries -> no reason to require a database (callers may
            // legitimately have nothing buffered).
            return Ok(Vec::new());
        }
        let db = self.open()?;
        store_paths
            .into_iter()
            .map(|path| {
                let lookup = self.lookup_one(&db, &path)?;
                Ok((path, lookup))
            })
            .collect()
    }

    /// Look up `roots` and everything they transitively reference (their
    /// runtime closure), from one state of the database.
    ///
    /// Per-path problems are reported as [`Lookup`] variants, exactly like
    /// [`Self::query_batch`]. Paths come in breadth-first order: packs are
    /// filled in this order, and the substituter's read-ahead relies on
    /// related paths being close together.
    pub fn query_closure(
        &self,
        roots: impl IntoIterator<Item = String>,
    ) -> Result<Vec<(String, Lookup)>, Error> {
        let mut seen: BTreeSet<String> = BTreeSet::new();
        let mut queue: VecDeque<String> = VecDeque::new();
        for root in roots {
            if seen.insert(root.clone()) {
                queue.push_back(root);
            }
        }
        if queue.is_empty() {
            return Ok(Vec::new());
        }

        let db = self.open()?;
        let _snapshot = db
            .connection()
            .unchecked_transaction()
            .map_err(harmonia_store_db::Error::from)?;
        let mut results = Vec::new();
        while let Some(path) = queue.pop_front() {
            let lookup = self.lookup_one(&db, &path)?;
            if let Lookup::Found(info) = &lookup {
                for reference in &info.references {
                    let reference_path = format!("{}/{reference}", self.store_dir);
                    if seen.insert(reference_path.clone()) {
                        queue.push_back(reference_path);
                    }
                }
            }
            results.push((path, lookup));
        }
        Ok(results)
    }

    fn lookup_one(&self, db: &StoreDb, store_path: &str) -> Result<Lookup, Error> {
        let parsed = match self.store_dir.parse::<StorePath>(store_path) {
            Ok(parsed) => parsed,
            Err(err) => {
                return Ok(Lookup::Malformed {
                    reason: err.to_string(),
                });
            }
        };
        match db.query_path_info(&self.store_dir, &parsed) {
            Ok(Some(record)) => Ok(Lookup::Found(Box::new(convert(record)))),
            Ok(None) => Ok(Lookup::Unknown),
            // A reference that does not parse. An error would fail this
            // drain and every later one.
            Err(harmonia_store_db::Error::InvalidStorePath(reason)) => {
                Ok(Lookup::Malformed { reason })
            }
            Err(err) => Err(err.into()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn missing_database_is_an_error() {
        let store = StoreDatabase::new("/nonexistent/db.sqlite");
        assert!(matches!(store.ping(), Err(Error::Database(_))));
        assert!(matches!(
            store.query("/nix/store/00000000000000000000000000000000-x"),
            Err(Error::Database(_))
        ));
    }

    #[test]
    fn default_db_path_database_uses_default_store_dir() {
        let store = StoreDatabase::new(DEFAULT_DB_PATH);
        assert_eq!(store.db_path(), Path::new(DEFAULT_DB_PATH));
        assert_eq!(store.store_dir().to_str(), "/nix/store");
    }

    #[test]
    fn custom_store_dir_rejects_foreign_paths_as_malformed() {
        // A store rooted somewhere else must not accept /nix/store paths.
        // Use an in-memory database so this works without any store.
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("db.sqlite");
        {
            // Create an empty database with the Nix schema.
            let db =
                harmonia_store_db::StoreDb::open(&db_path, harmonia_store_db::OpenMode::Create)
                    .unwrap();
            db.create_schema().unwrap();
        }
        let store_dir = StoreDir::new(dir.path().join("store")).unwrap();
        let store = StoreDatabase::with_store_dir(&db_path, store_dir);

        store.ping().expect("schema-initialized database pings");

        let lookup = store
            .query("/nix/store/00000000000000000000000000000000-foreign")
            .unwrap();
        assert!(matches!(lookup, Lookup::Malformed { .. }));

        // A well-formed path for *this* store dir that simply is not
        // registered comes back as Unknown.
        let own_path = format!(
            "{}/00000000000000000000000000000000-not-there",
            store.store_dir()
        );
        let lookup = store.query(&own_path).unwrap();
        assert!(matches!(lookup, Lookup::Unknown));
    }

    /// A database with the paths `0…-n0`, `1…-n1`, … and `refs` between them.
    fn database_with(count: u8, refs: &[(u8, u8)]) -> (tempfile::TempDir, StoreDb, StoreDatabase) {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("db.sqlite");
        let db = StoreDb::open(&db_path, harmonia_store_db::OpenMode::Create).unwrap();
        db.create_schema().unwrap();
        let sql = db.connection();
        sql.execute_batch("pragma journal_mode = wal; pragma synchronous = off")
            .unwrap();
        for n in 0..count {
            sql.execute(
                "insert into ValidPaths (id, path, hash, registrationTime, narSize)
                 values (?1, ?2, ?3, 1, 1)",
                (n, node(n), format!("sha256:{}", "0".repeat(64))),
            )
            .unwrap();
        }
        for &edge in refs {
            sql.execute("insert into Refs values (?1, ?2)", edge)
                .unwrap();
        }
        (dir, db, StoreDatabase::new(db_path))
    }

    fn node(n: u8) -> String {
        format!("/nix/store/{}-n{n}", n.to_string().repeat(32))
    }

    #[test]
    fn signatures_of_unknown_kinds_are_kept() {
        let (_dir, db, store) = database_with(1, &[]);
        db.connection()
            .execute("update ValidPaths set sigs = 'a-1:AAAA b-1:new:BBBB'", ())
            .unwrap();
        let Lookup::Found(info) = store.query(&node(0)).unwrap() else {
            panic!("registered path must be found");
        };
        assert_eq!(info.signatures, ["a-1:AAAA", "b-1:new:BBBB"]);
    }

    #[test]
    fn closure_is_in_breadth_first_order() {
        let (_dir, _db, store) = database_with(6, &[(1, 5), (1, 4), (5, 0), (4, 4), (4, 5)]);
        let roots = [node(3), "bogus".to_string(), node(7), node(1)];
        let paths: Vec<String> = store
            .query_closure(roots.clone())
            .unwrap()
            .into_iter()
            .map(|(path, _)| path)
            .collect();
        assert_eq!(paths[..4], roots);
        assert_eq!(paths[4..], [node(4), node(5), node(0)]);
    }

    #[test]
    fn unparsable_reference_only_affects_its_path() {
        let (_dir, db, store) = database_with(4, &[(0, 1), (0, 2), (1, 3)]);
        db.connection()
            .execute(
                "update ValidPaths set path = '/nix/store/bad' where id = 3",
                (),
            )
            .unwrap();
        let results = store.query_closure([node(0)]).unwrap();
        assert_eq!(results.len(), 3);
        assert!(matches!(results[0].1, Lookup::Found(_)));
        assert!(matches!(results[1].1, Lookup::Malformed { .. }));
        assert!(matches!(results[2].1, Lookup::Found(_)));
    }

    #[test]
    fn closure_is_from_one_state_of_the_database() {
        // The writer switches the root between two dependencies and only
        // keeps the one in use, like a rebuild followed by garbage collection.
        let (_dir, db, store) = database_with(3, &[(0, 1)]);
        db.connection()
            .execute("delete from ValidPaths where id = 2", ())
            .unwrap();
        std::thread::scope(|scope| {
            let writer = scope.spawn(move || {
                for turn in 0..2000 {
                    let (old, new) = if turn % 2 == 0 { (1, 2) } else { (2, 1) };
                    db.connection()
                        .execute_batch(&format!(
                            "begin immediate;
                             delete from Refs;
                             delete from ValidPaths where id = {old};
                             insert into ValidPaths (id, path, hash, registrationTime, narSize)
                             values ({new}, '{}', 'sha256:{}', 1, 1);
                             insert into Refs values (0, {new});
                             commit;",
                            node(new),
                            "0".repeat(64),
                        ))
                        .unwrap();
                }
            });
            while !writer.is_finished() {
                let results = store.query_closure([node(0)]).unwrap();
                let found = |(_, lookup): &(String, Lookup)| matches!(lookup, Lookup::Found(_));
                assert!(
                    results.len() == 2 && results.iter().all(found),
                    "{results:?}"
                );
            }
        });
    }
}
