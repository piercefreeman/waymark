//! Multi-VM runtime manager, backed by the state manager.
//!
//! This crate manages multiple [`waymark_vm_runtime::Runtime`] instances,
//! driving each one's execution loop, routing extcall effects and promise
//! settlements, and coordinating persistence via a backend.
//!
//! The state-manager provides concurrent access and automatic cleanup
//! through ref-counted handles. When the last handle to a VM is dropped,
//! the entry is marked for eviction and eventually swept (which drops the
//! [`Spawned`], cancelling the underlying driver loop).

#![warn(missing_docs)]

mod once_receiver;
mod snapshot_adapter;
mod snapshot_batcher;
mod spawner;

pub use self::snapshot_adapter::SnapshotAdapter;
pub use self::snapshot_batcher::{
    SnapshotBatchError, SnapshotJob, SnapshotOutcome, snapshot_batcher,
};
pub use self::spawner::{ErrorFor, Evicted, Spawned};

use std::hash::Hash;
use std::marker::PhantomData;
use std::sync::Arc;

use tracing::Instrument as _;

/// The function identifier of an executable provider's executables.
type ExecutableFunctionIdFor<ExecutableProvider> = <waymark_state_vm_runtimes_core::ExecutableFor<
    ExecutableProvider,
> as waymark_vm_executable::Functions>::FunctionId;

/// The function state identifier of an executable provider's executables.
type ExecutableFunctionStateIdFor<ExecutableProvider> = <waymark_state_vm_runtimes_core::ExecutableFor<
    ExecutableProvider,
> as waymark_vm_executable::FunctionStates>::StateId;

/// The instruction type of an executable provider's executables.
type ExecutableInstructionFor<ExecutableProvider> = <waymark_state_vm_runtimes_core::ExecutableFor<
    ExecutableProvider,
> as waymark_vm_executable::InstructionsProvider>::Instruction;

/// Error from [`SpawningFactory`]'s [`produce`](waymark_state_manager_core::Factory::produce).
#[derive(Debug, thiserror::Error)]
pub enum SpawningError<LoadError, ExecutableProviderError, DeserializeError>
where
    DeserializeError: std::error::Error + 'static,
{
    /// Failed to load the persisted snapshot.
    #[error("load: {0}")]
    Load(#[source] LoadError),

    /// Failed to load the bytecode executable.
    #[error("executable provider: {0}")]
    ExecutableProvider(#[source] ExecutableProviderError),

    /// Failed to deserialize the snapshot.
    #[error("deserialization failed: {0}")]
    Deserialization(#[source] DeserializeError),
}

/// A [`waymark_state_manager_core::Factory`] that revives VMs from persisted
/// snapshots.
///
/// A VM's [`Spawned`] holds the handle the executable provider handed out for
/// its executable.
pub struct SpawningFactory<
    Backend,
    Codec,
    ExecutableProvider,
    InterpreterProvider,
    EffectorProvider,
    HooksProvider,
    Value,
    RaisedException,
> where
    Backend: waymark_state_vm_runtimes_backend::HasVmId,
{
    backend: Arc<Backend>,
    codec: Arc<Codec>,
    executable_provider: ExecutableProvider,
    interpreter_provider: InterpreterProvider,
    effector_provider: EffectorProvider,
    hooks_provider: HooksProvider,
    /// Shared batcher that coalesces snapshot writes across all VMs.
    snapshot_batcher: snapshot_batcher::SnapshotBatcherHandle<Backend::VmId>,
    _phantom_data: PhantomData<(Value, RaisedException)>,
}

impl<
    Backend,
    Codec,
    ExecutableProvider,
    InterpreterProvider,
    EffectorProvider,
    HooksProvider,
    Value,
    RaisedException,
>
    SpawningFactory<
        Backend,
        Codec,
        ExecutableProvider,
        InterpreterProvider,
        EffectorProvider,
        HooksProvider,
        Value,
        RaisedException,
    >
where
    Backend: waymark_state_vm_runtimes_backend::HasVmId,
{
    /// Create a new spawning factory.
    pub fn new(
        backend: Arc<Backend>,
        codec: Arc<Codec>,
        executable_provider: ExecutableProvider,
        interpreter_provider: InterpreterProvider,
        effector_provider: EffectorProvider,
        hooks_provider: HooksProvider,
        snapshot_batcher: snapshot_batcher::SnapshotBatcherHandle<Backend::VmId>,
    ) -> Self {
        Self {
            backend,
            codec,
            executable_provider,
            interpreter_provider,
            effector_provider,
            hooks_provider,
            snapshot_batcher,
            _phantom_data: PhantomData,
        }
    }
}

impl<
    Backend,
    Codec,
    ExecutableProvider,
    InterpreterProvider,
    EffectorProvider,
    HooksProvider,
    Value,
    RaisedException,
> waymark_state_manager_core::Factory
    for SpawningFactory<
        Backend,
        Codec,
        ExecutableProvider,
        InterpreterProvider,
        EffectorProvider,
        HooksProvider,
        Value,
        RaisedException,
    >
where
    Backend: waymark_state_vm_runtimes_backend::HasVmId,
    Backend::VmId: Hash + Eq + Clone + Send + Sync + core::fmt::Debug + 'static,
    Backend: waymark_state_vm_runtimes_backend::LoadForRevive,
    Backend: Send + Sync + 'static,
    <Backend as waymark_state_vm_runtimes_backend::LoadForRevive>::Error:
        std::fmt::Debug + Send + 'static,
    Codec: waymark_vm_codec_core::SerializerProvider<Ok = ()>,
    Codec: waymark_vm_codec_core::DeserializerProvider,
    Codec: Send + Sync + 'static,
    <Codec as waymark_vm_codec_core::SerializerProvider>::Error: Send + 'static,
    <Codec as waymark_vm_codec_core::DeserializerProvider>::Error:
        std::error::Error + Send + 'static,
    Backend: waymark_state_vm_runtimes_backend::HasExecutableId,
    <Backend as waymark_state_vm_runtimes_backend::HasExecutableId>::ExecutableId: Send,
    ExecutableProvider: waymark_state_vm_runtimes_core::ExecutableProvider<
        ExecutableId = <Backend as waymark_state_vm_runtimes_backend::HasExecutableId>::ExecutableId,
    >,
    ExecutableProvider: Send + Sync + 'static,
    ExecutableProvider::Error: Send + 'static,
    ExecutableProvider::Handle: waymark_state_vm_runtimes_core::ExecutableAccess,
    ExecutableProvider::Handle: waymark_state_vm_runtimes_core::ExecutableMetadataAccess,
    ExecutableProvider::Handle: Send + Sync + 'static,
    waymark_state_vm_runtimes_core::ExecutableFor<ExecutableProvider>:
        waymark_vm_executable::InstructionsProvider + Send + Sync + 'static + Clone,
    ExecutableFunctionIdFor<ExecutableProvider>: Copy + Send,
    ExecutableFunctionIdFor<ExecutableProvider>: serde::Serialize,
    ExecutableFunctionIdFor<ExecutableProvider>: for<'a> serde::Deserialize<'a>,
    ExecutableFunctionStateIdFor<ExecutableProvider>: Copy + PartialEq + Send,
    ExecutableFunctionStateIdFor<ExecutableProvider>: serde::Serialize,
    ExecutableFunctionStateIdFor<ExecutableProvider>: for<'a> serde::Deserialize<'a>,
    waymark_state_vm_runtimes_core::ExecutableFor<ExecutableProvider>: waymark_vm_executable::FunctionStates + Send,
    InterpreterProvider: waymark_state_vm_runtimes_core::InterpreterProvider<
        VmId = Backend::VmId,
    >,
    InterpreterProvider: Send + Sync + 'static,
    InterpreterProvider::Interpreter: waymark_vm_interpreter::Interpreter<
            Frame = waymark_vm_runtime::FrameFor<waymark_state_vm_runtimes_core::ExecutableFor<ExecutableProvider>, Value, RaisedException>,
            Instruction = ExecutableInstructionFor<ExecutableProvider>,
        >,
    InterpreterProvider::Interpreter: Send + 'static,
    for<'view, 'runtime> <InterpreterProvider::Interpreter as waymark_vm_interpreter::Interpreter>::RuntimeView<'view>:
        waymark_vm_runtime_view_capture::CaptureRuntimeView<
            'view,
            waymark_vm_runtime_core::FullRuntimeView<
                'runtime,
                waymark_state_vm_runtimes_core::ExecutableFor<ExecutableProvider>,
                ExecutableFunctionIdFor<ExecutableProvider>,
                ExecutableFunctionStateIdFor<ExecutableProvider>,
                Value,
                RaisedException,
            >,
        >,
    EffectorProvider: waymark_state_vm_runtimes_core::EffectorProvider<
        VmId = Backend::VmId,
    >,
    EffectorProvider: Send + Sync + 'static,
    EffectorProvider::Effector: waymark_vm_driver_core::EffectHandler<
            Effect = <InterpreterProvider::Interpreter as waymark_vm_interpreter::Interpreter>::Effect,
        > + waymark_vm_driver_core::PromiseSettler<
            Value = Value::ReadyValue,
            RaisedException = RaisedException,
            Ack: Send,
        > + Send
        + Sync
        + 'static,
    Value: waymark_vm_runtime_promise_core::TracePromiseStateIds,
    Value: Clone + Send + Sync + 'static,
    Value: serde::Serialize + for<'a> serde::Deserialize<'a>,
    Value: waymark_vm_runtime_core::Promisable + core::fmt::Debug,
    Value::ReadyValue: core::fmt::Debug + Send,
    RaisedException: waymark_vm_runtime_exception::HasMatchPattern,
    RaisedException: Clone + Send + Sync + 'static + core::fmt::Debug,
    RaisedException: serde::Serialize + for<'a> serde::Deserialize<'a>,
    RaisedException: waymark_vm_runtime_promise_core::TracePromiseStateIds,
    waymark_vm_runtime_exception::MatchPatternOf<RaisedException>:
        serde::Serialize + for<'a> serde::Deserialize<'a> + Send,
    <InterpreterProvider::Interpreter as waymark_vm_interpreter::Interpreter>::Error:
        core::fmt::Debug + Send,
    <InterpreterProvider::Interpreter as waymark_vm_interpreter::Interpreter>::Effect:
        core::fmt::Debug + Send,
    <InterpreterProvider::Interpreter as waymark_vm_interpreter::Interpreter>::Instruction:
        core::fmt::Debug,
    <EffectorProvider::Effector as waymark_vm_driver_core::EffectHandler>::Error:
        Send + 'static,
    <EffectorProvider::Effector as waymark_vm_driver_core::PromiseSettler>::Error:
        Send + 'static,
    HooksProvider: waymark_state_vm_runtimes_core::HooksProvider<
        VmId = Backend::VmId,
        ExecutableMetadata = waymark_state_vm_runtimes_core::ExecutableMetadataFor<ExecutableProvider>,
    >,
    HooksProvider: Send + Sync + 'static,
    HooksProvider::Hooks: waymark_vm_driver::HooksFor<
            InterpreterProvider::Interpreter,
            Value,
            RaisedException,
            EffectorProvider::Effector,
            SnapshotAdapter<Backend::VmId>,
            Arc<Codec>,
        >,
    HooksProvider::Hooks: Send + Sync + 'static,
{
    type Key = Backend::VmId;
    type Value = Arc<
        Spawned<
            ErrorFor<
                InterpreterProvider::Interpreter,
                Codec,
                SnapshotAdapter<Backend::VmId>,
                EffectorProvider::Effector,
            >,
        >,
    >;
    type Error = SpawningError<
        <Backend as waymark_state_vm_runtimes_backend::LoadForRevive>::Error,
        ExecutableProvider::Error,
        <Codec as waymark_vm_codec_core::DeserializerProvider>::Error,
    >;

    #[tracing::instrument(skip_all, fields(vm_id = ?key))]
    async fn produce(&self, key: &Self::Key) -> Result<Self::Value, Self::Error> {
        let revive_payload = self
            .backend
            .load_for_revive(key)
            .await
            .map_err(SpawningError::Load)?;


        let waymark_state_vm_runtimes_backend::RevivePayload { snapshot, executable_id, generation } = revive_payload;

        let executable_handle = self
            .executable_provider
            .provide_executable(executable_id)
            .await
            .map_err(SpawningError::ExecutableProvider)?;

        let executable =
            waymark_state_vm_runtimes_core::ExecutableAccess::executable(&executable_handle).clone();

        let interpreter = self.interpreter_provider.provide_interpreter(key);

        let runtime = self.codec.with_deserializer(&snapshot, |de| {
            waymark_vm_runtime::Runtime::from_snapshot(
                interpreter,
                executable,
                de,
            )
        }).map_err(SpawningError::Deserialization)?;


        let snapshotter = snapshot_adapter::SnapshotAdapter {
            vm_id: key.clone(),
            generation,
            batcher: self.snapshot_batcher.clone(),
        };

        let executable_metadata =
            waymark_state_vm_runtimes_core::ExecutableMetadataAccess::metadata(&executable_handle);

        let hooks = self.hooks_provider.provide_hooks(key, executable_metadata);

        let spawned = spawner::spawn(
            Arc::clone(&self.codec),
            runtime,
            self.effector_provider.provide_effector(key, generation),
            snapshotter,
            hooks,
            vec![Box::new(executable_handle)],
        )
        .instrument(tracing::info_span!("drive_runtime", ?key))
        .await;

        Ok(Arc::new(spawned))
    }
}
