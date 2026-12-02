//! The observability subsystem under the benchmark: brought up on
//! request, so a run pays for the events pipeline and the essential
//! metrics sampler exactly as a worker node does.

use std::sync::Arc;

use color_eyre::eyre::WrapErr as _;
use waymark_secret_string::SecretStr;

use waymark_observability_store_postgres_config::SCHEMA;

/// The observability subsystem of one benchmark run.
pub struct Observability {
    /// The node's event emitter, for the VM driver hooks.
    pub emitter: Arc<waymark_observability_bringup::Emitter>,

    /// What the VM driver hooks record.
    pub vm_driver_hooks_policy: waymark_observability_events_vm_driver_hooks::Policy,

    /// A store over the observability schema, emptied at the start, for
    /// counting the events the run recorded.
    store: waymark_observability_store_postgres::Store,
}

/// Bring the observability subsystem up over the observability database at
/// `dsn` — written and read there; the observability database URL
/// variables are not read — with its tables emptied first, ending on
/// `shutdown_token` — the lossy batchers on their last handle or on
/// `force_shutdown_token`; its pipelines run as tasks of `spawner`.
///
/// The metrics recorder is installed process-wide here, its Prometheus
/// half served on an ephemeral port nobody reads, for the upkeep that
/// comes with the endpoint: the essential-metrics sampler needs the
/// recorder, not the endpoint.
pub async fn start<Spawner>(
    mut spawner: Spawner,
    dsn: &SecretStr,
    node_id: waymark_ids::NodeId,
    shutdown_token: tokio_util::sync::CancellationToken,
    force_shutdown_token: tokio_util::sync::CancellationToken,
) -> Result<Observability, color_eyre::eyre::Report>
where
    Spawner: waymark_managed_spawner::Spawner,
{
    let (sampling_handle, prometheus_handle) =
        waymark_metrics_bringup::register().wrap_err("install the metrics recorder")?;
    waymark_prometheus_exporter_bringup::start(
        &mut spawner,
        std::net::SocketAddr::from(([127, 0, 0, 1], 0)),
        prometheus_handle,
        shutdown_token.child_token(),
    )
    .await
    .wrap_err("start the prometheus exporter")?;

    // The benchmark migrates the store itself, in one transaction, with
    // nothing of the store's migrations settings read from the environment.
    let config = waymark_observability_config::ObservabilityConfig::from_urls_and_env(
        dsn.into(),
        dsn.into(),
        waymark_migrations_config::RunOrCheck::Run(waymark_migrations_config::Run {
            connection: dsn.into(),
            transaction_mode: waymark_migrations_engine::run_flow::TransactionMode::WholeRun,
            run_lock_timeout: waymark_migrations_engine::run_flow::RunLockTimeout::NoTimeout,
        }),
    )
    .wrap_err("read the observability config")?;

    // The store's connections come from the config, so the reset and the
    // count hit the database the pipelines write to.
    let waymark_observability_store_config::ReadWriteMigrate::Postgres(postgres_config) =
        &config.db;
    let waymark_migrations_config::RunOrCheck::Run(run) = &postgres_config.migrations else {
        color_eyre::eyre::bail!("the benchmark's observability config checks the migrations");
    };

    // Provision before the reset: `truncate_all` requires a migrated store,
    // and the bringup's own migration run comes after the reset. The
    // migrations connection creates the schema, as the bringup's does.
    waymark_postgres_bringup::migrate(&run.connection, Some(SCHEMA.into()), async |connection| {
        waymark_migrations_interface::RunMigrations::run(
            &waymark_observability_store_postgres_migrations::ObservabilityStorePostgresMigrations,
            connection,
            run.params(),
        )
        .await
        .map(|_outcome| ())
    })
    .await
    .wrap_err("migrate the observability store")?;

    let pool = waymark_postgres_bringup::pool(waymark_postgres_bringup::Params {
        config: &postgres_config.write,
        transactions: waymark_postgres_bringup::Transactions::Unrestricted,
        schema: Some(waymark_postgres_bringup::Schema::Require(SCHEMA.into())),
    })
    .await
    .wrap_err("connect the observability schema pool")?;
    let store = waymark_observability_store_postgres::Store { pool };
    // Empty the store so that every run measures over an empty store.
    waymark_observability_store_postgres::reset::truncate_all(&store.pool)
        .await
        .wrap_err("clear the observability tables")?;

    let (_api_router, emitter, vm_driver_hooks_policy) = waymark_observability_bringup::start(
        &mut spawner,
        config,
        node_id,
        sampling_handle,
        shutdown_token,
        force_shutdown_token,
    )
    .await
    .wrap_err("start the observability subsystem")?;

    Ok(Observability {
        emitter: Arc::new(emitter),
        vm_driver_hooks_policy,
        store,
    })
}

/// The events a run left in the store.
///
/// The node numbers its events from 0 up before the lossy batcher sees
/// them, so `max_node_sequence + 1` were emitted up to the highest one
/// stored, and `stored` falls short of it by the events dropped before
/// it. Events dropped after the highest stored one — a final buffer lost
/// at shutdown — lower both numbers alike and show in neither.
pub struct EventCounts {
    /// How many events are stored.
    pub stored: i64,

    /// The highest `node_sequence` among them, 0-based; `None` when none
    /// are.
    pub max_node_sequence: Option<i64>,
}

/// Count the events the run left in the store, once its pipelines have
/// been drained.
pub async fn event_counts(
    observability: Observability,
) -> Result<EventCounts, color_eyre::eyre::Report> {
    let Observability {
        emitter: _,
        vm_driver_hooks_policy: _,
        store,
    } = observability;

    let (stored, max_node_sequence): (i64, Option<i64>) =
        sqlx::query_as("SELECT COUNT(*), MAX(node_sequence) FROM observability_events")
            .fetch_one(&store.pool)
            .await
            .wrap_err("count the stored events")?;

    Ok(EventCounts {
        stored,
        max_node_sequence,
    })
}
