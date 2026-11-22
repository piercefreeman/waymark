//! The migrations ledger: creating it, reading it and marking its
//! entries.

use waymark_migrations_engine_migration::{MigrationMetadata, MigrationRevision, MigrationVersion};
use waymark_migrations_engine_migrator::MigrationsLedger;
use waymark_migrations_engine_migrator::migrations_ledger::{self, MigrationLedgerEntry};

/// The state column's value of a started entry.
const STARTED: &str = "started";

/// The state column's value of a finished entry.
const FINISHED: &str = "finished";

/// A migrations ledger entry has a version no migration can have.
#[derive(Debug, thiserror::Error)]
#[error("migrations ledger entry has the version {value}, which no migration can have")]
pub struct LedgerEntryVersionError {
    /// The stored version.
    pub value: i64,
}

/// A migrations ledger entry has a state the ledger does not have.
#[derive(Debug, thiserror::Error)]
#[error("migrations ledger entry of migration {version} has the unknown state {state:?}")]
pub struct LedgerEntryStateError {
    /// The version of the entry.
    pub version: i64,

    /// The stored state.
    pub state: String,
}

/// Error returned when reading the migrations ledger.
#[derive(Debug, thiserror::Error)]
pub enum ReadMigrationsLedgerError {
    /// The ledger could not be queried, or a row of it is not an entry;
    /// such a row is a [`sqlx::Error::Decode`].
    #[error("querying the migrations ledger: {0}")]
    Query(#[source] sqlx::Error),

    /// The ledger is in a schema on the connection's `search_path` that is
    /// not its current schema, the one new tables are created in.
    #[error(
        "the migrations ledger is in the schema {schema:?}, not in the connection's current \
         schema {current_schema:?}"
    )]
    NotInCurrentSchema {
        /// The schema the ledger is in.
        schema: String,

        /// The connection's current schema.
        current_schema: String,
    },

    /// The entries the query gave are not in the strict order of their
    /// versions.
    #[error("migrations ledger entries: {0}")]
    Order(#[source] waymark_ordered::UnorderedError),
}

/// Error returned when marking a migration as finished.
#[derive(Debug, thiserror::Error)]
pub enum MarkMigrationFinishedError {
    /// The entry could not be updated.
    #[error("updating the migrations ledger entry: {0}")]
    Update(#[source] sqlx::Error),

    /// The ledger has no started entry of the migration.
    #[error(
        "the migrations ledger has no started entry of migration {}",
        .version.to_raw()
    )]
    NoStartedEntry {
        /// The version of the migration.
        version: MigrationVersion,
    },
}

impl waymark_migrations_engine_migrator::CreateMigrationsLedger for crate::SqlxPostgres {
    type Error = sqlx::Error;

    async fn create_migrations_ledger<
        CompileTimeConfig: waymark_migrations_engine_migrator::LedgerTable,
    >(
        connection: &mut sqlx::PgConnection,
    ) -> Result<(), Self::Error> {
        // The table and its comments are made together or not at all. No
        // other session creates the ledger meanwhile: the creation runs
        // under the run lock.
        let mut transaction = sqlx::Connection::begin(connection).await?;

        sqlx::query(sqlx::AssertSqlSafe(format!(
            r#"
CREATE TABLE IF NOT EXISTS "{ledger}" (
    version BIGINT PRIMARY KEY,
    description TEXT NOT NULL,
    revision TEXT NOT NULL,
    applied_source_digest TEXT NOT NULL,
    state TEXT NOT NULL CHECK (state IN ('{STARTED}', '{FINISHED}')),
    recorded_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
)
            "#,
            ledger = CompileTimeConfig::NAME.as_str(),
        )))
        .execute(&mut *transaction)
        .await?;

        // The database itself tells what the table and its columns are
        // for.
        sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
            r#"
COMMENT ON TABLE "{ledger}" IS
    'The migrations ledger of the Waymark migrations engine: one row for each migration this database has seen.';
COMMENT ON COLUMN "{ledger}".version IS
    'The migration''s number: its place in the order of the migrations.';
COMMENT ON COLUMN "{ledger}".description IS
    'The migration''s name, for people.';
COMMENT ON COLUMN "{ledger}".revision IS
    'The revision of the migration as it was applied.';
COMMENT ON COLUMN "{ledger}".applied_source_digest IS
    'A hint for people, never read by the migrations engine: a digest of the source the migration had when it was applied to this database.';
COMMENT ON COLUMN "{ledger}".state IS
    'How far the migration got: ''{STARTED}'' or ''{FINISHED}''.';
COMMENT ON COLUMN "{ledger}".recorded_at IS
    'When the row was inserted; marking the migration finished leaves it unchanged.';
            "#,
            ledger = CompileTimeConfig::NAME.as_str(),
        )))
        .execute(&mut *transaction)
        .await?;

        transaction.commit().await
    }
}

impl waymark_migrations_engine_migrator::ReadMigrationsLedger for crate::SqlxPostgres {
    type Error = ReadMigrationsLedgerError;

    async fn read_migrations_ledger<
        CompileTimeConfig: waymark_migrations_engine_migrator::LedgerTable,
    >(
        connection: &mut sqlx::PgConnection,
    ) -> Result<MigrationsLedger, Self::Error> {
        // The table is looked for before it is read: a read of a table that
        // is not there fails, and a failed statement aborts the
        // transaction of a caller that reads inside one. A table found in
        // a schema on the `search_path` comes with a current schema. One
        // found in the session's temporary schema, which is searched
        // whatever the `search_path` holds, may come with none: that row
        // does not decode, and the read fails as a query error.
        let found: Option<(String, String)> = sqlx::query_as(
            r#"
SELECT namespace.nspname::TEXT, current_schema()::TEXT
FROM pg_class AS class
JOIN pg_namespace AS namespace ON namespace.oid = class.relnamespace
WHERE class.oid = to_regclass(quote_ident($1))
            "#,
        )
        .bind(CompileTimeConfig::NAME.as_str())
        .fetch_optional(&mut *connection)
        .await
        .map_err(ReadMigrationsLedgerError::Query)?;

        let Some((schema, current_schema)) = found else {
            return Ok(MigrationsLedger::NotSetUp);
        };

        // The ledger of a connection is the one in its current schema: the
        // schema its run lock is of, and the one a ledger it creates is in.
        // One found further along the `search_path` is another ledger.
        if schema != current_schema {
            return Err(ReadMigrationsLedgerError::NotInCurrentSchema {
                schema,
                current_schema,
            });
        }

        let rows: Vec<(i64, String, String)> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
            r#"
SELECT version, revision, state
FROM "{ledger}"
ORDER BY version
            "#,
            ledger = CompileTimeConfig::NAME.as_str(),
        )))
        .fetch_all(connection)
        .await
        .map_err(ReadMigrationsLedgerError::Query)?;

        let entries: Result<Vec<MigrationLedgerEntry>, sqlx::Error> =
            rows.into_iter().map(decode_entry).collect();
        let entries = entries.map_err(ReadMigrationsLedgerError::Query)?;

        let entries =
            waymark_ordered::Ordered::<Vec<MigrationLedgerEntry>, MigrationVersion>::strict(
                entries,
            )
            .map_err(ReadMigrationsLedgerError::Order)?;

        Ok(MigrationsLedger::SetUp(entries))
    }
}

/// The ledger entry of a row; a value outside what the ledger writes is a
/// decode error.
fn decode_entry(
    (version, revision, state): (i64, String, String),
) -> Result<MigrationLedgerEntry, sqlx::Error> {
    let Ok(raw_version) = u32::try_from(version) else {
        return Err(sqlx::Error::Decode(Box::new(LedgerEntryVersionError {
            value: version,
        })));
    };

    let state = match state.as_str() {
        STARTED => migrations_ledger::EntryState::Started,
        FINISHED => migrations_ledger::EntryState::Finished,
        _ => {
            return Err(sqlx::Error::Decode(Box::new(LedgerEntryStateError {
                version,
                state,
            })));
        }
    };

    Ok(MigrationLedgerEntry {
        version: MigrationVersion::from_raw(raw_version),
        revision: MigrationRevision::from_raw(revision),
        state,
    })
}

impl waymark_migrations_engine_migrator::MarkMigrationStarted for crate::SqlxPostgres {
    type Error = sqlx::Error;

    async fn mark_migration_started<
        CompileTimeConfig: waymark_migrations_engine_migrator::LedgerTable,
    >(
        connection: &mut sqlx::PgConnection,
        metadata: MigrationMetadata<'_>,
    ) -> Result<(), Self::Error> {
        sqlx::query(sqlx::AssertSqlSafe(format!(
            r#"
INSERT INTO "{ledger}" (version, description, revision, applied_source_digest, state)
VALUES ($1, $2, $3, $4, $5)
            "#,
            ledger = CompileTimeConfig::NAME.as_str(),
        )))
        .bind(i64::from(metadata.version.to_raw()))
        .bind(metadata.description)
        .bind(metadata.revision.as_raw())
        .bind(metadata.source_digest)
        .bind(STARTED)
        .execute(connection)
        .await?;

        Ok(())
    }
}

impl waymark_migrations_engine_migrator::MarkMigrationFinished for crate::SqlxPostgres {
    type Error = MarkMigrationFinishedError;

    async fn mark_migration_finished<
        CompileTimeConfig: waymark_migrations_engine_migrator::LedgerTable,
    >(
        connection: &mut sqlx::PgConnection,
        version: MigrationVersion,
    ) -> Result<(), Self::Error> {
        let updated = sqlx::query(sqlx::AssertSqlSafe(format!(
            r#"
UPDATE "{ledger}"
SET state = $2
WHERE version = $1
    AND state = $3
            "#,
            ledger = CompileTimeConfig::NAME.as_str(),
        )))
        .bind(i64::from(version.to_raw()))
        .bind(FINISHED)
        .bind(STARTED)
        .execute(connection)
        .await
        .map_err(MarkMigrationFinishedError::Update)?;

        if updated.rows_affected() == 0 {
            return Err(MarkMigrationFinishedError::NoStartedEntry { version });
        }

        Ok(())
    }
}
