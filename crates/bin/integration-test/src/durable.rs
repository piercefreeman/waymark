//! Durable execution mode: postgres-backed snapshots, action calls, and
//! sleeps via the execution subsystem.

use std::num::NonZeroUsize;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use color_eyre::eyre::{WrapErr as _, bail, eyre};
use waymark_secret_string::SecretString;
use waymark_support_integration::{LOCAL_POSTGRES_DSN, connect_pool, ensure_local_postgres};

use crate::ground_truth::PreparedCase;
use crate::outcome::{CaseOutcome, check_case_outcome, outcome_from_vm};
use crate::worker_pool::{drain_run, setup_worker_pool};
use waymark_managed_spawner_supervised::SupervisorExt as _;

/// The postgres-backed services the durable mode drives directly: workflow
/// submission (compile + register) and outcome polling. Execution itself is
/// carried by the execution subsystem spawned in [`run_durable_mode`].
struct DurableStack {
    backend: waymark_backend_postgres::PostgresBackend,
    executables: waymark_workflow_service_vm_executables::ExecutablesService<
        waymark_backend_postgres::PostgresBackend,
        waymark_vm_codec_rmp::RmpCodec,
        waymark_system_vm::Spec,
        waymark_system_vm::Lowering,
    >,
    registration: waymark_workflow_service_vm_runtimes::RegistrationService<
        waymark_backend_postgres::PostgresBackend,
        waymark_vm_codec_rmp::RmpCodec,
    >,
    outcome_polling: waymark_workflow_service_vm_runtimes::OutcomePollingService<
        waymark_backend_postgres::PostgresBackend,
        waymark_vm_codec_rmp::RmpCodec,
        waymark_system_vm::MaterialValue,
        waymark_system_vm::RaisedException,
    >,
}

pub async fn run_durable_mode(
    repo_root: &Path,
    prepared_cases: &[PreparedCase],
    worker_count: NonZeroUsize,
    timeout: Duration,
) -> Result<Vec<String>, color_eyre::eyre::Report> {
    let stack = connect_durable_stack().await?;

    let shutdown_token = tokio_util::sync::CancellationToken::new();
    let force_shutdown_token = tokio_util::sync::CancellationToken::new();
    let mut supervisor =
        waymark_managed_spawner_supervised::supervisor::start(shutdown_token.clone());

    // The run under the supervisor: a failure part-way leaves the tasks
    // already up supervised, and they are shut down and drained below like
    // on any other exit.
    let run_result: Result<_, color_eyre::eyre::Report> = async {
        let mut supervisor = supervisor.spawner(waymark_fn_main_common::ErrorConverter);

        let worker_pool = setup_worker_pool(
            &mut supervisor,
            shutdown_token.clone(),
            force_shutdown_token.child_token(),
            repo_root,
            prepared_cases,
            worker_count,
        )
        .await
        .wrap_err("start durable worker pool")?;

        // The execution subsystem's tasks hold both worker pool sides; the
        // run keeps neither, so the last worker pool requests handle drops
        // when those tasks end.
        waymark_execution_bringup::start(
            &mut supervisor,
            durable_execution_config(),
            Arc::new(stack.backend.clone()),
            worker_pool.requests,
            worker_pool.completions,
            worker_pool.stopped.cancelled_owned(),
            None,
            shutdown_token.child_token(),
            force_shutdown_token.child_token(),
        )
        .await;

        let mut failures = Vec::new();
        for (cases_run, prepared) in prepared_cases.iter().enumerate() {
            // A task that ended early cancelled the shutdown token: the
            // stack is shutting down. The cases not started are skipped
            // here; the one in flight is cut at its outcome wait and lands
            // in `failures`, which this bail discards — or, for the last
            // case, the drain's `?` below does. The drain reports the early
            // end over this error either way.
            if shutdown_token.is_cancelled() {
                bail!(
                    "the run shut down after {cases_run} of {} cases",
                    prepared_cases.len()
                );
            }
            let actual = run_case_durable(prepared, &stack, timeout, &shutdown_token).await;
            if let Some(mismatch) = check_case_outcome(prepared, actual) {
                failures.push(mismatch);
            }
        }

        Ok(failures)
    }
    .await;

    // Every outcome has been received, or the run failed: nothing is
    // draining — force the pinning manager out of its drain loop and the
    // worker pool off its in-flight actions along with the graceful stop,
    // then drain the run. A task that ended before the request is the root
    // cause of whatever the run saw, so it is reported over the run's own
    // failure.
    shutdown_token.cancel();
    force_shutdown_token.cancel();
    drain_run(supervisor)
        .await
        .wrap_err("drain the durable run")?;
    let failures = run_result?;

    Ok(failures)
}

async fn connect_durable_stack() -> Result<DurableStack, color_eyre::eyre::Report> {
    let dsn = std::env::var("WAYMARK_DATABASE_URL")
        .map(SecretString::from)
        .unwrap_or_else(|_| SecretString::from(LOCAL_POSTGRES_DSN));

    if dsn.expose_secret() == LOCAL_POSTGRES_DSN.expose_secret() {
        ensure_local_postgres()
            .await
            .wrap_err("auto-bootstrap local postgres for integration runner")?;
    }

    let pool = connect_pool(&dsn)
        .await
        .wrap_err_with(|| format!("connect postgres backend: {dsn}"))?;
    {
        let mut connection = pool
            .acquire()
            .await
            .wrap_err("acquire a connection for the postgres migrations")?;

        let migrated = waymark_migrations_interface::RunMigrations::run(
            &waymark_backend_postgres_migrations::BackendPostgresMigrations,
            &mut connection,
            waymark_migrations_engine::run_flow::Params {
                transaction_mode: waymark_migrations_engine::run_flow::TransactionMode::WholeRun,
                run_lock_timeout: waymark_migrations_engine::run_flow::RunLockTimeout::NoTimeout,
            },
        )
        .await;

        if migrated.is_err() {
            // A connection the migrations failed on may still hold their
            // session's state: it never goes back to the pool, and
            // dropping it closes it.
            drop(connection.detach());
        }

        migrated.wrap_err("run postgres migrations for integration runner")?;
    }

    // Reset the durable tables so stale runnable workloads from prior
    // (crashed) runs cannot be revived into this run's execution subsystem.
    waymark_backend_postgres::reset::truncate_all(&pool)
        .await
        .wrap_err("truncate durable tables")?;

    let backend = waymark_backend_postgres::PostgresBackend::new(pool);
    let codec = waymark_vm_codec_rmp::RmpCodec;

    Ok(DurableStack {
        executables: waymark_workflow_service_vm_executables::ExecutablesService::new(
            backend.clone(),
            codec,
        ),
        registration: waymark_workflow_service_vm_runtimes::RegistrationService::new(
            backend.clone(),
            codec,
        ),
        outcome_polling: waymark_workflow_service_vm_runtimes::OutcomePollingService::new(
            backend.clone(),
            codec,
        ),
        backend,
    })
}

fn durable_execution_config() -> waymark_execution_bringup::Config<uuid::Uuid> {
    waymark_execution_bringup::Config {
        node_id: uuid::Uuid::new_v4(),
        action_effect_reconciler_lock_ttl: Duration::from_secs(15).try_into().unwrap(),
        action_effect_reconciler_lock_heartbeat: Duration::from_secs(5).try_into().unwrap(),
        max_pinned: 16.try_into().unwrap(),
        pinning_ttl: Duration::from_secs(15).try_into().unwrap(),
        pinning_heartbeat: Duration::from_secs(5).try_into().unwrap(),
        pinning_fencing_margin: Duration::from_secs(1).try_into().unwrap(),
        workload_poll_interval: Duration::from_millis(1).try_into().unwrap(),
        snapshot_batch_max: 256.try_into().unwrap(),
        snapshot_batch_delay: Duration::from_millis(5).try_into().unwrap(),
        action_effect_reconciler_request_batch_max: 256.try_into().unwrap(),
        action_effect_reconciler_request_batch_delay: Duration::from_millis(5).try_into().unwrap(),
        workflow_completion_batch_max: 256.try_into().unwrap(),
        workflow_completion_batch_delay: Duration::from_millis(5).try_into().unwrap(),
        action_effect_reconciler_lock_batch_max: 256.try_into().unwrap(),
        action_effect_reconciler_lock_batch_delay: Duration::from_millis(5).try_into().unwrap(),
        sleep_poll_interval: Duration::from_millis(250).try_into().unwrap(),
        vm_retention: Duration::from_secs(60).try_into().unwrap(),
        vm_sweep_interval: Duration::from_secs(10).try_into().unwrap(),
        executable_retention: Duration::from_secs(300).try_into().unwrap(),
        executable_sweep_interval: Duration::from_secs(60).try_into().unwrap(),
    }
}

async fn run_case_durable(
    prepared: &PreparedCase,
    stack: &DurableStack,
    timeout: Duration,
    shutdown_token: &tokio_util::sync::CancellationToken,
) -> Result<CaseOutcome, color_eyre::eyre::Report> {
    let (executable_id, executable, metadata) = stack
        .executables
        .compile_and_store(
            &prepared.workflow_name,
            &prepared.workflow_version,
            &prepared.program,
        )
        .await
        .map_err(|err| {
            eyre!(
                "compile and store executable for case '{}': {err}",
                prepared.case.id
            )
        })?;

    let call_spec = waymark_vm_runtime_builder::builder(&metadata)
        .first_fn()
        .map_err(|err| {
            eyre!(
                "select entry function for case '{}': {err}",
                prepared.case.id
            )
        })?
        .args(prepared.inputs.clone())
        .map_err(|err| {
            eyre!(
                "match entry function arguments for case '{}': {err}",
                prepared.case.id
            )
        })?;

    let runtime = waymark_system_vm::Runtime::with_custom_entrypoint(
        waymark_system_vm::Interpreter::default(),
        Arc::new(executable),
        call_spec,
    )
    .map_err(|err| eyre!("create VM runtime for case '{}': {err}", prepared.case.id))?;

    let vm_id = waymark_ids::InstanceId::new_uuid_v4();
    stack
        .registration
        .register_vm(vm_id, executable_id, |serializer| {
            runtime.snapshot(serializer)
        })
        .await
        .map_err(|err| eyre!("register VM for case '{}': {err}", prepared.case.id))?;

    // The wait is a read-only poll, so it is the one step of the case
    // that a shutdown cuts.
    let workflow_outcome = tokio::select! {
        () = shutdown_token.cancelled() => {
            bail!("case '{}' cut short by the shutdown", prepared.case.id);
        }
        waited = tokio::time::timeout(
            timeout,
            stack
                .outcome_polling
                .wait_for_outcome(&vm_id, Duration::from_millis(100)),
        ) => waited
            .map_err(|_elapsed| {
                eyre!(
                    "case '{}' timed out after {}s",
                    prepared.case.id,
                    timeout.as_secs()
                )
            })?
            .map_err(|err| eyre!("wait for outcome of case '{}': {err}", prepared.case.id))?,
    };

    Ok(outcome_from_vm(workflow_outcome))
}
