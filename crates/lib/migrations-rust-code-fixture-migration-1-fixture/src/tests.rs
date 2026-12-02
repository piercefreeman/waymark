//! Tests of what the macros make of the fixture migration's crate.

use waymark_migrations_engine_migration::{
    HasMigrationMetadata as _, HasMigrationTransactionSupport as _, MigrationRevision,
    MigrationTransactionSupport, MigrationVersion,
};

#[test]
fn version_and_description_come_from_the_crate_identifier_after_the_crate_prefix() {
    let migration = super::migration();
    let metadata = migration.migration_metadata();

    assert_eq!(metadata.version, MigrationVersion::from_raw(1));
    assert_eq!(metadata.description, "fixture");
}

#[test]
fn revision_and_transaction_support_are_the_ones_the_macro_is_given() {
    let migration = super::migration();

    assert_eq!(
        migration.migration_metadata().revision,
        &MigrationRevision::from_static("fixture-1")
    );
    assert!(matches!(
        migration.migration_transaction_support(),
        MigrationTransactionSupport::Supported
    ));
}
