-- Moves an observability store that Waymark 0.30 migrated from the SQLx
-- migrator's ledger to the migrations engine's.
--
-- Run it once, before the first start of a later release, with every node,
-- bridge and app stopped, through the observability store's migrations
-- URL: as the role the store's migrations run as, which owns the tables,
-- and no other, on the database the store is in: another role, a superuser
-- included, would own the new ledger in its place, the roles the nodes and
-- bridges connect as could not read or write it, and every node and bridge
-- would fail at boot. When one role does everything, as in the Compose
-- example, that role is the one.
--
--     psql "${WAYMARK_OBSERVABILITY_MIGRATIONS_DATABASE_URL-${WAYMARK_OBSERVABILITY_DATABASE_URL-${WAYMARK_MIGRATIONS_DATABASE_URL-${WAYMARK_DATABASE_URL?}}}}" \
--         --set ON_ERROR_STOP=1 --file sqlx_migrations_ledger.sql
--
-- The store's tables are in the `observability` schema, and so is everything
-- this file touches. In one transaction it checks that `_sqlx_migrations`
-- has exactly the migrations of Waymark 0.30, each successful and with the
-- checksum the SQLx migrator recorded for it; creates the migrations
-- engine's ledger; writes each of those migrations into it as a finished
-- one; and drops `_sqlx_migrations`. Nothing of `_sqlx_migrations` goes
-- into the engine's ledger: its rows are the ones written below. It stops
-- with nothing changed when `_sqlx_migrations` is not there or is not what
-- it checks for, or when the engine's ledger is there already.
--
-- Waymark 0.30 recorded the checksum of each file as its build checked the
-- file out: with LF line endings, or with CRLF ones in a build on Windows.
-- The check takes either for each migration.
--
-- The source digest of each row written below is the digest of the
-- migration's file in this release, which is the file of Waymark 0.30
-- with a metadata header added; Waymark 0.30 recorded no source digest.
--
-- With a migrations role of its own, set up as the
-- `WAYMARK_OBSERVABILITY_MIGRATIONS_DATABASE_URL` row of the configuration
-- guide says, the ledger this file creates comes with the rights the
-- store's roles have on every table the migrations role creates: revoke
-- all but `SELECT` on `observability._waymark_observability_migrations`
-- from them afterwards, as that row says too.
--
-- A store that an earlier release migrated is brought to Waymark 0.30 first.

BEGIN;

SET LOCAL search_path TO observability;

DO $$
DECLARE
    differing TEXT;
BEGIN
    WITH expected (version, lf_checksum, crlf_checksum, success) AS (
        VALUES
            (1, decode('b6935e9490eb178ec5b3817326eceb4026b0ad942f3378d71eeb699e2eab63ba3aca2da4eb7e71ff853c1535dda8cfc0', 'hex'), decode('b40b38f68ba5ac6dfabf28e40af6a04078f1cbd69541cd9c37d16a7e9283a5de418ca1bd4e40449b81ead12344863407', 'hex'), TRUE),
            (2, decode('71e2cf65378db1bb023d6b988ef3e65782599bdbf7f0c32b218221d851ea14b44cfba2afd7b65372553414ad9e7838bb', 'hex'), decode('45564c8e068698611213ea6b9fd938cab9967c3ef9ba5ac4c956529b932f7221bfbaec8988407ca7d52c723cbc57b043', 'hex'), TRUE),
            (3, decode('2551e333fb9f03670841d52a3350209f5ceccfd4b86ebdb9e400392bbeecf24b05b8aa97091da7da777163bb2c94fc23', 'hex'), decode('206aa8691b54851a866e5f121e200dad96e0a4f3c40e0edb05deab5b4371cada46c8998bb6b70da7e1ada9059b7ebc8c', 'hex'), TRUE),
            (4, decode('c0b00674829bac8e605d1e6422ed50bb3f1b0872dddbe46e3ecfe8c33b02c966a24c6aab63aa8fbc74814a84e21c6a41', 'hex'), decode('23fe1cb6b61b99af58b0a20765d65dc61010b05e9350139eac25850f5d9ea6bfc78916c7cb69d6c76074e899825bbc7d', 'hex'), TRUE),
            (5, decode('6de56e200e7ad3f87ffc82e4195910b5d243a3ad769940510c85f8a55bf3fc7a0984ffcb9f1da81e9bab99eaa9f483f3', 'hex'), decode('0723012a0a3351848decba45a80ddf3d895288d7af67d0194955b36e6fa6a1ce1abaf63fb882798f616046a5b0146977', 'hex'), TRUE),
            (6, decode('5f3efd50defb0fcd5b94f685d395fdbaffc1ea6a1d21170cb33aedb53144ab480464fefd570be620c7bab32bf44c8c26', 'hex'), decode('fa3b7f9a9e8eda33b93487219fb19c6f6ef4fd401b9d1d164366af9a246c9c2691654ab73c8edcd9ecdcd343ff0cf39d', 'hex'), TRUE)
    ),
    differing_versions AS (
        SELECT coalesce(expected.version, actual.version) AS version
        FROM expected
        FULL JOIN _sqlx_migrations AS actual ON actual.version = expected.version
        WHERE expected.version IS NULL
            OR actual.version IS NULL
            OR actual.success IS DISTINCT FROM expected.success
            OR actual.checksum NOT IN (expected.lf_checksum, expected.crlf_checksum)
    )
    SELECT string_agg(version::TEXT, ', ' ORDER BY version)
    INTO differing
    FROM differing_versions;

    IF differing IS NOT NULL THEN
        RAISE EXCEPTION
            '_sqlx_migrations is not as Waymark 0.30 leaves it; the migrations that differ: %',
            differing;
    END IF;
END
$$;

CREATE TABLE _waymark_observability_migrations (
    version BIGINT PRIMARY KEY,
    description TEXT NOT NULL,
    revision TEXT NOT NULL,
    applied_source_digest TEXT NOT NULL,
    state TEXT NOT NULL CHECK (state IN ('started', 'finished')),
    recorded_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);

COMMENT ON TABLE _waymark_observability_migrations IS
    'The migrations ledger of the Waymark migrations engine: one row for each migration this database has seen.';
COMMENT ON COLUMN _waymark_observability_migrations.version IS
    'The migration''s number: its place in the order of the migrations.';
COMMENT ON COLUMN _waymark_observability_migrations.description IS
    'The migration''s name, for people.';
COMMENT ON COLUMN _waymark_observability_migrations.revision IS
    'The revision of the migration as it was applied.';
COMMENT ON COLUMN _waymark_observability_migrations.applied_source_digest IS
    'A hint for people, never read by the migrations engine: a digest of the source the migration had when it was applied to this database.';
COMMENT ON COLUMN _waymark_observability_migrations.state IS
    'How far the migration got: ''started'' or ''finished''.';
COMMENT ON COLUMN _waymark_observability_migrations.recorded_at IS
    'When the row was inserted; marking the migration finished leaves it unchanged.';

INSERT INTO _waymark_observability_migrations (version, description, revision, applied_source_digest, state)
VALUES
    (1, 'essential metrics node samples', 'essential-metrics-node-samples-1', 'sha256:e59247127e00c16ad22b2c3c2c44b319a8fa1ab7a1c9b1f9c4e6bad07e1281c4', 'finished'),
    (2, 'observability events', 'observability-events-1', 'sha256:1ed2cdf7b8851a8dac8c8a02e0c12251675b54b8d54cd0f529c6547597269458', 'finished'),
    (3, 'observability events vm timeline', 'observability-events-vm-timeline-1', 'sha256:8a726b430a92721d7c43b67cd627c757b5c6d452480a3be2ef0ea51935dcd4f4', 'finished'),
    (4, 'observability vm instances', 'observability-vm-instances-1', 'sha256:9632be144e7ab58a882e38c30bc8f534c0d176c91669ac207ff1262aec716fe0', 'finished'),
    (5, 'essential metrics observability events dropped', 'essential-metrics-observability-events-dropped-1', 'sha256:eac4d70289218068a49489f720f662b40f5a207b2554aeec970d4fa1d8e6b7d7', 'finished'),
    (6, 'observability vm executables', 'observability-vm-executables-1', 'sha256:bbd81341ca5b8395b99011aecb89e9c55f1a40797570720a08fda11a9a72f4a8', 'finished');

DROP TABLE _sqlx_migrations;

COMMIT;
