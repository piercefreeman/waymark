//! The test doubles the migrations engine's tests share.

use std::sync::Arc;

use nonempty_collections::{NESlice, NEVec};
use waymark_migrations_engine_migration::{
    MigrationMetadata, MigrationRevision, MigrationTransactionSupport, MigrationVersion,
};
use waymark_migrations_engine_migrator::{MigrationsLedger, migrations_ledger};

/// What happened in a test, in order: each test double adds what it was
/// asked to do.
#[derive(Debug, Default)]
pub struct Events(std::sync::Mutex<Vec<String>>);

impl Events {
    /// Add `event` after the ones already there.
    pub fn push(&self, event: impl Into<String>) {
        self.0
            .lock()
            .expect("the events are not poisoned")
            .push(event.into());
    }

    /// The events so far.
    pub fn so_far(&self) -> Vec<String> {
        self.0.lock().expect("the events are not poisoned").clone()
    }
}

/// The error of a test migrator's operation.
#[derive(Debug, thiserror::Error)]
#[error("test migrator error")]
pub struct TestMigratorError;

/// The run lock of the test migrator, as the session that took it holds
/// it: the wait it was taken with, when it was taken with one.
#[derive(Debug, PartialEq)]
pub struct TestRunLock {
    /// The wait the lock was taken with, if any.
    pub taken_with_timeout: Option<std::time::Duration>,
}

mockall::mock! {
    pub MigratorOperations {
        pub fn take_run_lock(&mut self) -> Result<TestRunLock, TestMigratorError>;

        pub fn take_run_lock_with_timeout(
            &mut self,
            timeout: std::time::Duration,
        ) -> Result<TestRunLock, TestMigratorError>;

        pub fn release_run_lock(&mut self, run_lock: TestRunLock) -> Result<(), TestMigratorError>;

        pub fn create_migrations_ledger(&mut self) -> Result<(), TestMigratorError>;

        pub fn read_migrations_ledger(&mut self) -> Result<MigrationsLedger, TestMigratorError>;

        pub fn mark_migration_started(
            &mut self,
            version: MigrationVersion,
            description: String,
            revision: String,
            source_digest: String,
        ) -> Result<(), TestMigratorError>;

        pub fn mark_migration_finished(
            &mut self,
            version: MigrationVersion,
        ) -> Result<(), TestMigratorError>;

        pub fn begin_whole_run_transaction(&mut self) -> Result<(), TestMigratorError>;

        pub fn commit_whole_run_transaction(&mut self) -> Result<(), TestMigratorError>;

        pub fn rollback_whole_run_transaction(&mut self) -> Result<(), TestMigratorError>;
    }
}

/// A connection for tests: it has what the test migrator's operations do
/// through it, and records what the test migrations and the test
/// assertions run through it.
pub struct TestConnection {
    /// What the test migrator's operations do through this connection.
    pub operations: MockMigratorOperations,

    /// Where what runs through this connection is recorded.
    pub events: Arc<Events>,
}

impl TestConnection {
    /// A test connection through which the test migrator's operations do
    /// what `operations` has.
    pub fn new(operations: MockMigratorOperations) -> Self {
        Self {
            operations,
            events: Arc::default(),
        }
    }

    /// A test connection through which no operation of the test migrator
    /// is expected.
    pub fn untouched() -> Self {
        Self::new(MockMigratorOperations::new())
    }

    /// Expect `times` migrations to be marked as started, each with the
    /// description, the revision and the source digest of the test
    /// migration of its version, recording `mark started N`.
    pub fn expect_marks_as_started(&mut self, times: usize) {
        let events = Arc::clone(&self.events);

        self.operations
            .expect_mark_migration_started()
            .times(times)
            .withf(|version, description, revision, source_digest| {
                description == TestMigration::DESCRIPTION
                    && revision == revision_of(version.to_raw()).as_raw()
                    && source_digest == TestMigration::SOURCE_DIGEST
            })
            .returning(move |version, _, _, _| {
                events.push(format!("mark started {}", version.to_raw()));

                Ok(())
            });
    }

    /// Expect `times` migrations to be marked as finished, recording
    /// `mark finished N`.
    pub fn expect_marks_as_finished(&mut self, times: usize) {
        let events = Arc::clone(&self.events);

        self.operations
            .expect_mark_migration_finished()
            .times(times)
            .returning(move |version| {
                events.push(format!("mark finished {}", version.to_raw()));

                Ok(())
            });
    }
}

/// The migrator of the tests: each of its operations is the mock's of the
/// connection it is given.
#[derive(Debug)]
pub enum TestMigrator {}

/// The ledger table of the tests.
#[derive(Debug)]
pub enum TestLedger {}

impl waymark_migrations_engine_migrator::LedgerTable for TestLedger {
    const NAME: &'static waymark_migrations_engine_migrator::PlainIdentifier =
        waymark_migrations_engine_migrator::plain_identifier!("test_migrations_ledger");
}

impl waymark_migrations_engine_migrator::HasConnection for TestMigrator {
    type Connection = TestConnection;
}

impl waymark_migrations_engine_migrator::HasRunLock for TestMigrator {
    type RunLock = TestRunLock;
}

impl waymark_migrations_engine_migrator::TakeRunLock for TestMigrator {
    type Error = TestMigratorError;

    async fn take_run_lock<CompileTimeConfig: waymark_migrations_engine_migrator::LedgerTable>(
        connection: &mut TestConnection,
    ) -> Result<TestRunLock, Self::Error> {
        connection.operations.take_run_lock()
    }
}

impl waymark_migrations_engine_migrator::TakeRunLockWithTimeout for TestMigrator {
    type Error = TestMigratorError;

    async fn take_run_lock_with_timeout<
        CompileTimeConfig: waymark_migrations_engine_migrator::LedgerTable,
    >(
        connection: &mut TestConnection,
        timeout: std::time::Duration,
    ) -> Result<TestRunLock, Self::Error> {
        connection.operations.take_run_lock_with_timeout(timeout)
    }
}

impl waymark_migrations_engine_migrator::ReleaseRunLock for TestMigrator {
    type Error = TestMigratorError;

    async fn release_run_lock<
        CompileTimeConfig: waymark_migrations_engine_migrator::LedgerTable,
    >(
        connection: &mut TestConnection,
        run_lock: TestRunLock,
    ) -> Result<(), Self::Error> {
        connection.operations.release_run_lock(run_lock)
    }
}

impl waymark_migrations_engine_migrator::CreateMigrationsLedger for TestMigrator {
    type Error = TestMigratorError;

    async fn create_migrations_ledger<
        CompileTimeConfig: waymark_migrations_engine_migrator::LedgerTable,
    >(
        connection: &mut TestConnection,
    ) -> Result<(), Self::Error> {
        connection.operations.create_migrations_ledger()
    }
}

impl waymark_migrations_engine_migrator::ReadMigrationsLedger for TestMigrator {
    type Error = TestMigratorError;

    async fn read_migrations_ledger<
        CompileTimeConfig: waymark_migrations_engine_migrator::LedgerTable,
    >(
        connection: &mut TestConnection,
    ) -> Result<MigrationsLedger, Self::Error> {
        connection.operations.read_migrations_ledger()
    }
}

impl waymark_migrations_engine_migrator::MarkMigrationStarted for TestMigrator {
    type Error = TestMigratorError;

    async fn mark_migration_started<
        CompileTimeConfig: waymark_migrations_engine_migrator::LedgerTable,
    >(
        connection: &mut TestConnection,
        metadata: MigrationMetadata<'_>,
    ) -> Result<(), Self::Error> {
        connection.operations.mark_migration_started(
            metadata.version,
            metadata.description.to_owned(),
            metadata.revision.as_raw().to_owned(),
            metadata.source_digest.to_owned(),
        )
    }
}

impl waymark_migrations_engine_migrator::MarkMigrationFinished for TestMigrator {
    type Error = TestMigratorError;

    async fn mark_migration_finished<
        CompileTimeConfig: waymark_migrations_engine_migrator::LedgerTable,
    >(
        connection: &mut TestConnection,
        version: MigrationVersion,
    ) -> Result<(), Self::Error> {
        connection.operations.mark_migration_finished(version)
    }
}

impl waymark_migrations_engine_migrator::BeginWholeRunTransaction for TestMigrator {
    type Error = TestMigratorError;

    async fn begin_whole_run_transaction(
        connection: &mut TestConnection,
    ) -> Result<(), Self::Error> {
        connection.operations.begin_whole_run_transaction()
    }
}

impl waymark_migrations_engine_migrator::CommitWholeRunTransaction for TestMigrator {
    type Error = TestMigratorError;

    async fn commit_whole_run_transaction(
        connection: &mut TestConnection,
    ) -> Result<(), Self::Error> {
        connection.operations.commit_whole_run_transaction()
    }
}

impl waymark_migrations_engine_migrator::RollbackWholeRunTransaction for TestMigrator {
    type Error = TestMigratorError;

    async fn rollback_whole_run_transaction(
        connection: &mut TestConnection,
    ) -> Result<(), Self::Error> {
        connection.operations.rollback_whole_run_transaction()
    }
}

/// The error of a test migration's operation.
#[derive(Debug, thiserror::Error)]
#[error("test migration error")]
pub struct TestMigrationError;

mockall::mock! {
    pub MigrationOperations {
        pub fn pre_validate_migration(
            &self,
            connection: &mut TestConnection,
        ) -> Result<(), TestMigrationError>;

        pub fn run_migration(
            &self,
            connection: &mut TestConnection,
        ) -> Result<(), TestMigrationError>;

        pub fn post_validate_migration(
            &self,
            connection: &mut TestConnection,
        ) -> Result<(), TestMigrationError>;
    }
}

/// A migration for tests: its metadata and transaction support are plain
/// values, its operations a mock's.
pub struct TestMigration {
    /// The migration's version.
    pub version: MigrationVersion,

    /// The migration's revision.
    pub revision: MigrationRevision,

    /// Whether the migration can run inside a transaction.
    pub runs_inside_a_transaction: bool,

    /// What the migration's operations do.
    pub operations: MockMigrationOperations,
}

/// The revision the test migration of `version` has unless a test gives
/// it another: `test-migration-N`.
pub fn revision_of(version: u32) -> MigrationRevision {
    MigrationRevision::from_raw(format!("test-migration-{version}"))
}

impl TestMigration {
    /// The description every test migration has.
    pub const DESCRIPTION: &'static str = "test migration";

    /// The source digest every test migration has.
    pub const SOURCE_DIGEST: &'static str = "sha256:test";

    /// A test migration of `version` over `operations`, with the revision
    /// [`revision_of`] its version, that can run inside a transaction.
    pub fn new(version: u32, operations: MockMigrationOperations) -> Self {
        Self {
            version: MigrationVersion::from_raw(version),
            revision: revision_of(version),
            runs_inside_a_transaction: true,
            operations,
        }
    }

    /// A test migration of `version` none of whose operations is expected
    /// to be called.
    pub fn untouched(version: u32) -> Self {
        Self::new(version, MockMigrationOperations::new())
    }

    /// A test migration of `version` whose three operations each succeed
    /// once, recording `pre-validate N`, `run N` and `post-validate N` in
    /// the events of the connection they run through.
    pub fn succeeding(version: u32) -> Self {
        let mut operations = MockMigrationOperations::new();

        operations
            .expect_pre_validate_migration()
            .times(1)
            .returning(move |connection| {
                connection.events.push(format!("pre-validate {version}"));

                Ok(())
            });
        operations
            .expect_run_migration()
            .times(1)
            .returning(move |connection| {
                connection.events.push(format!("run {version}"));

                Ok(())
            });
        operations
            .expect_post_validate_migration()
            .times(1)
            .returning(move |connection| {
                connection.events.push(format!("post-validate {version}"));

                Ok(())
            });

        Self::new(version, operations)
    }

    /// A test migration of `version` whose pre-validation succeeds once
    /// and whose run fails once, recording `pre-validate N` and
    /// `run N fails`; its post-validation is not expected.
    pub fn failing_its_run(version: u32) -> Self {
        let mut operations = MockMigrationOperations::new();

        operations
            .expect_pre_validate_migration()
            .times(1)
            .returning(move |connection| {
                connection.events.push(format!("pre-validate {version}"));

                Ok(())
            });
        operations
            .expect_run_migration()
            .times(1)
            .returning(move |connection| {
                connection.events.push(format!("run {version} fails"));

                Err(TestMigrationError)
            });

        Self::new(version, operations)
    }
}

/// `migrations` as valid ones; they have to be in the order of their
/// versions.
pub fn valid_migrations(
    migrations: &NEVec<TestMigration>,
) -> crate::ValidMigrations<NESlice<'_, TestMigration>> {
    crate::validate_migrations(migrations.as_nonempty_slice())
        .expect("the test migrations are in the order of their versions")
}

impl waymark_migrations_engine_migration::HasConnection for TestMigration {
    type Connection = TestConnection;
}

impl waymark_migrations_engine_migration::HasMigrationMetadata for TestMigration {
    fn migration_metadata(&self) -> MigrationMetadata<'_> {
        MigrationMetadata {
            version: self.version,
            description: Self::DESCRIPTION,
            revision: &self.revision,
            source_digest: Self::SOURCE_DIGEST,
        }
    }
}

impl waymark_migrations_engine_migration::HasMigrationTransactionSupport for TestMigration {
    fn migration_transaction_support(&self) -> MigrationTransactionSupport {
        if self.runs_inside_a_transaction {
            MigrationTransactionSupport::Supported
        } else {
            MigrationTransactionSupport::Unsupported
        }
    }
}

impl waymark_migrations_engine_migration::PreValidateMigration for TestMigration {
    type Error = TestMigrationError;

    async fn pre_validate_migration(
        &self,
        connection: &mut TestConnection,
    ) -> Result<(), Self::Error> {
        self.operations.pre_validate_migration(connection)
    }
}

impl waymark_migrations_engine_migration::RunMigration for TestMigration {
    type Error = TestMigrationError;

    async fn run_migration(&self, connection: &mut TestConnection) -> Result<(), Self::Error> {
        self.operations.run_migration(connection)
    }
}

impl waymark_migrations_engine_migration::PostValidateMigration for TestMigration {
    type Error = TestMigrationError;

    async fn post_validate_migration(
        &self,
        connection: &mut TestConnection,
    ) -> Result<(), Self::Error> {
        self.operations.post_validate_migration(connection)
    }
}

/// The error of a test assertion's check.
#[derive(Debug, thiserror::Error)]
#[error("test assertion error")]
pub struct TestAssertionError;

mockall::mock! {
    pub AssertionOperations {
        pub fn check(
            &self,
            connection: &mut TestConnection,
        ) -> Result<waymark_migrations_engine_assertion::Outcome, TestAssertionError>;
    }
}

/// An assertion for tests: its check is a mock's.
pub struct TestAssertion {
    /// What the assertion's check does.
    pub operations: MockAssertionOperations,
}

impl TestAssertion {
    /// No assertions.
    pub const NONE: waymark_migrations_engine_assertion::NoAssertions<TestConnection> =
        waymark_migrations_engine_assertion::NoAssertions {
            connection_type: core::marker::PhantomData,
        };

    /// A test assertion whose check is not expected to be called.
    pub fn untouched() -> Self {
        Self {
            operations: MockAssertionOperations::new(),
        }
    }

    /// A test assertion whose check is called once and comes to
    /// `outcome`, recording `check <label>` in the events of the
    /// connection it goes through.
    pub fn checked_once<Outcome>(label: &'static str, outcome: Outcome) -> Self
    where
        Outcome: Fn() -> Result<waymark_migrations_engine_assertion::Outcome, TestAssertionError>
            + Send
            + 'static,
    {
        let mut operations = MockAssertionOperations::new();

        operations
            .expect_check()
            .times(1)
            .returning(move |connection| {
                connection.events.push(format!("check {label}"));

                outcome()
            });

        Self { operations }
    }

    /// A violation of the assertion `test assertion` with the message
    /// `message`, as a check comes to it.
    pub fn violated(
        message: &str,
    ) -> Result<waymark_migrations_engine_assertion::Outcome, TestAssertionError> {
        Ok(waymark_migrations_engine_assertion::Outcome::Violated(
            waymark_migrations_engine_assertion::Violation {
                assertion: "test assertion",
                message: message.to_owned(),
            },
        ))
    }
}

impl waymark_migrations_engine_assertion::Assertion for TestAssertion {
    type Connection = TestConnection;

    type CheckError = TestAssertionError;

    async fn check(
        &self,
        connection: &mut TestConnection,
    ) -> Result<waymark_migrations_engine_assertion::Outcome, Self::CheckError> {
        self.operations.check(connection)
    }
}

/// Ledger entries in the order of their versions, as a ledger has them.
pub type LedgerEntries =
    waymark_ordered::Ordered<Vec<migrations_ledger::MigrationLedgerEntry>, MigrationVersion>;

/// `entries` as a ledger has them; they have to be in the order of their
/// versions.
pub fn ledger_entries(entries: Vec<migrations_ledger::MigrationLedgerEntry>) -> LedgerEntries {
    LedgerEntries::strict(entries).expect("the test entries are in the order of their versions")
}

/// Finished ledger entries of `versions`, each with the revision
/// [`revision_of`] its version; `versions` have to be in their order.
pub fn entries_of_finished(versions: &[u32]) -> LedgerEntries {
    ledger_entries(
        versions
            .iter()
            .map(|version| migrations_ledger::MigrationLedgerEntry {
                version: MigrationVersion::from_raw(*version),
                revision: revision_of(*version),
                state: migrations_ledger::EntryState::Finished,
            })
            .collect(),
    )
}

/// A ledger whose entries are the finished ones of `versions`.
pub fn ledger_of_finished(versions: &[u32]) -> MigrationsLedger {
    MigrationsLedger::SetUp(entries_of_finished(versions))
}
