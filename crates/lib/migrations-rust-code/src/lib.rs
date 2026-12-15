//! Rust-code migrations: migrations whose pre-validation, run and
//! post-validation are Rust code.

#![warn(missing_docs)]

use std::pin::Pin;

use waymark_migrations_engine_migration::{MigrationMetadata, MigrationTransactionSupport};

pub mod source_checksums;

/// What the expansions of [`migration!`] and of [`migration_metadata!`]
/// refer to. Not for use by hand.
#[doc(hidden)]
pub mod macro_support {
    pub use envfury;
    pub use waymark_migrations_engine_migration::{
        HasConnection, HasMigrationMetadata, HasMigrationTransactionSupport, MigrationMetadata,
        MigrationRevision, MigrationTransactionSupport, MigrationVersion,
    };
    pub use waymark_migrations_rust_code_macros::{
        migration as migration_at, migration_metadata as migration_metadata_at,
    };
}

/// Declare the Rust-code migration a crate is.
///
/// ```ignore
/// waymark_migrations_rust_code::migration! {
///     revision: "id-map-tables-1",
///     connection_type: sqlx::PgConnection,
///     transaction_support: Supported,
/// }
/// ```
///
/// The macro defines the unit struct `Migration`, private to the crate,
/// and implements on it the connection type, the transaction support and
/// the metadata, the last as [`migration_metadata!`] does with `revision`.
/// The crate implements the three operations on the struct.
/// `migration_type: <identifier>` gives the struct another identifier.
///
/// `transaction_support` is `Supported` or `Unsupported`: whether the
/// migration can run inside a transaction.
///
/// The macro also defines `pub fn migration()`, the migration as a
/// [`Migration`] of the connection type.
///
/// The expansion refers to this crate alone, by the path the macro was
/// reached through: the crate the macro is used in needs no dependency
/// for it beyond the one that path comes from.
#[macro_export]
macro_rules! migration {
    ($($arguments:tt)*) => {
        $crate::macro_support::migration_at!($crate, $($arguments)*);
    };
}

/// Implement the metadata of the Rust-code migration a crate is, on the
/// type `migration_type`.
///
/// ```ignore
/// waymark_migrations_rust_code::migration_metadata! {
///     migration_type: IdMapTablesMigration,
///     revision: "id-map-tables-1",
/// }
/// ```
///
/// The version and the description come from the crate's identifier,
/// `<crate prefix><version>-<description>`, the description with its
/// dashes as spaces. The crate's manifest carries the crate prefix:
///
/// ```toml
/// [package.metadata.waymark-migration]
/// crate-prefix = "waymark-backend-postgres-migration-"
/// ```
///
/// `crate-prefix.workspace = true` takes the workspace's instead, from
/// `[workspace.metadata.waymark-migration] crate-prefix` in the
/// workspace's manifest. The macro reads the manifest through
/// `cargo metadata --no-deps --frozen`. The revision is `revision`: any
/// text that is not empty.
///
/// The crate's files are checked against
/// `migrations-engine-crate-capture.json`, the crate capture beside its
/// manifest, which has the SHA-256 digest of each of them. A crate that
/// does not match its capture does not compile, unless
/// `WAYMARK_MIGRATIONS_ALLOW_SOURCE_CHECKSUMS_MISMATCH` or
/// `WAYMARK_MIGRATIONS_UPDATE_SOURCE_CHECKSUMS` is `true` when it is
/// compiled: then the migration's revision is `revision` followed by
/// ` (source checksums mismatch)`. A crate without a capture compiles
/// only under `WAYMARK_MIGRATIONS_UPDATE_SOURCE_CHECKSUMS`. Neither
/// variable can be `true` in a build without debug assertions. This check
/// reads the files the capture has and nothing else: a change to the
/// packages the crate depends on alone, such as one to `Cargo.lock`, is
/// caught by the test below, not by the compiler.
///
/// The migration's source digest is the SHA-256 digest of the capture's
/// text as `render_crate_capture` of `waymark-migrations-rust-code-core`
/// writes it, with each file under the digest it has as it is compiled.
///
/// The macro adds a test to the crate that checks the capture against the
/// files cargo counts as the crate's package and against the packages the
/// workspace's build compiles for it. When the capture is out of date, the
/// test says how to write it anew. The test writes it anew itself when, as
/// it runs, `WAYMARK_MIGRATIONS_UPDATE_SOURCE_CHECKSUMS` is `true`, or
/// `WAYMARK_MIGRATIONS_TESTS_WRITE_SOURCE_CHECKSUMS` is. The second is read
/// by the tests alone: turning it on or off compiles nothing again. The
/// test runs cargo with `--frozen`: it uses no network and writes no
/// `Cargo.lock`, so a lock file that is not up to date, or a package of
/// any platform that is not downloaded yet (`cargo fetch` downloads them),
/// fails it.
///
/// The capture has a line for each package the crate depends on in the
/// workspace's build, `cargo build` at its root: every member with its
/// default features, the features cargo turns on in a package being the
/// ones all members ask for. A line is the package's name, then its
/// version for a package from crates.io, its version and its source in
/// parentheses, with the commit, for one from a git repository, or
/// `(path)` for a crate of the migrations engine, then the features the
/// build turns on in it, in brackets: `rmpv 1.3.1 [std]`,
/// `sqlx 0.9.0 (git+https://…#<commit>) [json]`,
/// `waymark-migrations-rust-code (path) []`. A package built for the
/// target and for the host with other features has a line for each. The
/// only path dependencies a migration can have are the crates of the
/// migrations engine it is built with; any other one fails the test, and
/// so does a package from anywhere else. A feature any member turns on in
/// a package the crate depends on changes its line: the test fails until
/// the capture is written anew, and the migration's source digest changes
/// with it.
///
/// The expansion refers to this crate alone, by the path the macro was
/// reached through: the crate the macro is used in needs no dependency
/// for it beyond the one that path comes from.
#[macro_export]
macro_rules! migration_metadata {
    ($($arguments:tt)*) => {
        $crate::macro_support::migration_metadata_at!($crate, $($arguments)*);
    };
}

/// The error of an operation of a [`Migration`]: the error of the
/// migration behind it, with its type erased.
///
/// It shows as that error does, and its source is that error's source.
#[derive(Debug)]
pub struct Error(Box<dyn std::error::Error + Send + Sync + 'static>);

impl Error {
    /// The error of the migration behind, for telling its type.
    pub fn inner(&self) -> &(dyn std::error::Error + Send + Sync + 'static) {
        &*self.0
    }
}

impl std::fmt::Display for Error {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Display::fmt(&self.0, formatter)
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        self.0.source()
    }
}

/// The future of an operation with its error's type erased.
type ErasedOperation<'a> = Pin<Box<dyn Future<Output = Result<(), Error>> + Send + 'a>>;

/// A migration with the futures of its operations boxed and their errors'
/// types erased, so that migrations of different types are one type.
trait ErasedMigration<Connection>: Send + Sync {
    /// The migration's metadata.
    fn migration_metadata(&self) -> MigrationMetadata<'_>;

    /// Whether the migration can run inside a transaction.
    fn migration_transaction_support(&self) -> MigrationTransactionSupport;

    /// The pre-validation.
    fn pre_validate_migration<'a>(&'a self, connection: &'a mut Connection) -> ErasedOperation<'a>;

    /// The run.
    fn run_migration<'a>(&'a self, connection: &'a mut Connection) -> ErasedOperation<'a>;

    /// The post-validation.
    fn post_validate_migration<'a>(&'a self, connection: &'a mut Connection)
    -> ErasedOperation<'a>;
}

impl<Connection, Migration> ErasedMigration<Connection> for Migration
where
    Migration: waymark_migrations_engine_migration::Migration<Connection = Connection>,
    <Migration as waymark_migrations_engine_migration::PreValidateMigration>::Error:
        std::error::Error + Send + Sync + 'static,
    <Migration as waymark_migrations_engine_migration::RunMigration>::Error:
        std::error::Error + Send + Sync + 'static,
    <Migration as waymark_migrations_engine_migration::PostValidateMigration>::Error:
        std::error::Error + Send + Sync + 'static,
    Migration: Send + Sync,
{
    fn migration_metadata(&self) -> MigrationMetadata<'_> {
        waymark_migrations_engine_migration::HasMigrationMetadata::migration_metadata(self)
    }

    fn migration_transaction_support(&self) -> MigrationTransactionSupport {
        waymark_migrations_engine_migration::HasMigrationTransactionSupport::migration_transaction_support(self)
    }

    fn pre_validate_migration<'a>(&'a self, connection: &'a mut Connection) -> ErasedOperation<'a> {
        let pre_validating =
            waymark_migrations_engine_migration::PreValidateMigration::pre_validate_migration(
                self, connection,
            );

        Box::pin(async move { pre_validating.await.map_err(|error| Error(Box::new(error))) })
    }

    fn run_migration<'a>(&'a self, connection: &'a mut Connection) -> ErasedOperation<'a> {
        let running =
            waymark_migrations_engine_migration::RunMigration::run_migration(self, connection);

        Box::pin(async move { running.await.map_err(|error| Error(Box::new(error))) })
    }

    fn post_validate_migration<'a>(
        &'a self,
        connection: &'a mut Connection,
    ) -> ErasedOperation<'a> {
        let post_validating =
            waymark_migrations_engine_migration::PostValidateMigration::post_validate_migration(
                self, connection,
            );

        Box::pin(async move {
            post_validating
                .await
                .map_err(|error| Error(Box::new(error)))
        })
    }
}

/// A migration running through a `Connection`, with its type erased:
/// Rust-code migrations of different types are this one type.
///
/// [`migration!`] declares the migration a crate is and gives it as one
/// of these.
pub struct Migration<Connection> {
    /// The migration behind.
    migration: Box<dyn ErasedMigration<Connection>>,
}

impl<Connection> Migration<Connection> {
    /// `migration` with its type erased.
    pub fn new<Migration>(migration: Migration) -> Self
    where
        Migration: waymark_migrations_engine_migration::Migration<Connection = Connection>,
        <Migration as waymark_migrations_engine_migration::PreValidateMigration>::Error:
            std::error::Error + Send + Sync + 'static,
        <Migration as waymark_migrations_engine_migration::RunMigration>::Error:
            std::error::Error + Send + Sync + 'static,
        <Migration as waymark_migrations_engine_migration::PostValidateMigration>::Error:
            std::error::Error + Send + Sync + 'static,
        Migration: Send + Sync + 'static,
    {
        Self {
            migration: Box::new(migration),
        }
    }
}

impl<Connection> std::fmt::Debug for Migration<Connection> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("Migration")
            .field("metadata", &self.migration.migration_metadata())
            .field(
                "transaction_support",
                &self.migration.migration_transaction_support(),
            )
            .finish_non_exhaustive()
    }
}

impl<Connection> waymark_migrations_engine_migration::HasConnection for Migration<Connection> {
    type Connection = Connection;
}

impl<Connection> waymark_migrations_engine_migration::HasMigrationMetadata
    for Migration<Connection>
{
    fn migration_metadata(&self) -> MigrationMetadata<'_> {
        self.migration.migration_metadata()
    }
}

impl<Connection> waymark_migrations_engine_migration::HasMigrationTransactionSupport
    for Migration<Connection>
{
    fn migration_transaction_support(&self) -> MigrationTransactionSupport {
        self.migration.migration_transaction_support()
    }
}

impl<Connection> waymark_migrations_engine_migration::PreValidateMigration
    for Migration<Connection>
{
    type Error = Error;

    fn pre_validate_migration<'a>(
        &'a self,
        connection: &'a mut Connection,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send + 'a {
        self.migration.pre_validate_migration(connection)
    }
}

impl<Connection> waymark_migrations_engine_migration::RunMigration for Migration<Connection> {
    type Error = Error;

    fn run_migration<'a>(
        &'a self,
        connection: &'a mut Connection,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send + 'a {
        self.migration.run_migration(connection)
    }
}

impl<Connection> waymark_migrations_engine_migration::PostValidateMigration
    for Migration<Connection>
{
    type Error = Error;

    fn post_validate_migration<'a>(
        &'a self,
        connection: &'a mut Connection,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send + 'a {
        self.migration.post_validate_migration(connection)
    }
}

#[cfg(test)]
mod tests;
