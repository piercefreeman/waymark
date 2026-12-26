//! Core traits for the state-vm-runtimes subsystem.
//!
//! Provides the [`EffectorProvider`], [`InterpreterProvider`],
//! [`HooksProvider`] and [`ExecutableProvider`] traits — abstractions for
//! creating per-VM effectors, interpreters and driver hooks, and for
//! providing executables.

#![warn(missing_docs)]

/// Provides an effector for a given VM.
///
/// The effector is the composite handler that the VM driver uses to process
/// interpreter effects and settle promises. Since effectors are typically
/// bound to a specific VM identity and backend, this trait allows creating
/// them on demand when a VM is revived, rather than requiring a single
/// shared effector at factory construction time.
pub trait EffectorProvider {
    /// The VM identifier type.
    type VmId;

    /// The effector type produced by this provider.
    type Effector;

    /// Bind effects to the same revival as the snapshot writer.
    fn provide_effector(&self, vm_id: &Self::VmId, generation: i64) -> Self::Effector;
}

/// Provides the driver hooks for a given VM.
///
/// The hooks observe a VM driver run. The driver itself knows neither
/// the VM's identity nor its executable's metadata, so the hooks are
/// created here, when the VM is revived: bound to the VM they observe,
/// and given the metadata of the executable it runs.
pub trait HooksProvider {
    /// The VM identifier type.
    type VmId;

    /// The metadata type of the VM's executable.
    type ExecutableMetadata;

    /// The hooks type produced by this provider.
    type Hooks;

    /// Provide the hooks for the given VM, running the executable with the
    /// given metadata.
    fn provide_hooks(
        &self,
        vm_id: &Self::VmId,
        executable_metadata: &Self::ExecutableMetadata,
    ) -> Self::Hooks;
}

/// Provides the executable a VM runs.
pub trait ExecutableProvider {
    /// The executable identifier type.
    type ExecutableId;

    /// The handle to a provided executable.
    type Handle;

    /// The error returned when providing an executable fails.
    type Error;

    /// Provide a handle to the executable with the given identifier.
    fn provide_executable(
        &self,
        executable_id: Self::ExecutableId,
    ) -> impl Future<Output = Result<Self::Handle, Self::Error>> + Send + '_;
}

/// The executable behind the handles an [`ExecutableProvider`] hands out.
pub type ExecutableFor<ExecutableProvider> =
    <<ExecutableProvider as self::ExecutableProvider>::Handle as ExecutableAccess>::Executable;

/// The metadata of the executables behind the handles an
/// [`ExecutableProvider`] hands out.
pub type ExecutableMetadataFor<ExecutableProvider> =
    <<ExecutableProvider as self::ExecutableProvider>::Handle as ExecutableMetadataAccess>::Metadata;

/// Access to a provided executable.
pub trait ExecutableAccess {
    /// The executable type.
    type Executable;

    /// The executable.
    fn executable(&self) -> &Self::Executable;
}

/// Access to the metadata of a provided executable.
pub trait ExecutableMetadataAccess {
    /// The executable metadata type.
    type Metadata;

    /// The metadata of the executable.
    fn metadata(&self) -> &Self::Metadata;
}

/// Provides an interpreter for a given VM.
pub trait InterpreterProvider {
    /// The VM identifier type.
    type VmId;

    /// The interpreter type produced by this provider.
    type Interpreter;

    /// Provide an interpreter for the given VM.
    fn provide_interpreter(&self, vm_id: &Self::VmId) -> Self::Interpreter;
}

/// An [`InterpreterProvider`] that always returns a default-constructed
/// interpreter, ignoring the VM identifier.
///
/// Useful for stateless interpreters that implement [`Default`].
pub struct DefaultInterpreterProvider<Interpreter, VmId> {
    _phantom: core::marker::PhantomData<(Interpreter, VmId)>,
}

impl<Interpreter, VmId> DefaultInterpreterProvider<Interpreter, VmId> {
    /// Create a new default interpreter provider.
    pub fn new() -> Self {
        Self {
            _phantom: core::marker::PhantomData,
        }
    }
}

impl<Interpreter, VmId> Default for DefaultInterpreterProvider<Interpreter, VmId> {
    fn default() -> Self {
        Self::new()
    }
}

impl<Interpreter: Default, VmId> InterpreterProvider
    for DefaultInterpreterProvider<Interpreter, VmId>
{
    type VmId = VmId;
    type Interpreter = Interpreter;

    fn provide_interpreter(&self, _vm_id: &Self::VmId) -> Self::Interpreter {
        Interpreter::default()
    }
}

/// An [`EffectorProvider`] that wraps a closure.
pub struct FnEffectorProvider<F, VmId> {
    f: F,
    phantom_data: std::marker::PhantomData<fn(&VmId)>,
}

impl<F, VmId> FnEffectorProvider<F, VmId> {
    /// Create a new [`FnEffectorProvider`] from a given `f`.
    pub fn new(f: F) -> Self {
        Self {
            f,
            phantom_data: std::marker::PhantomData,
        }
    }
}

impl<F, VmId, Effector> EffectorProvider for FnEffectorProvider<F, VmId>
where
    F: Fn(&VmId, i64) -> Effector,
{
    type VmId = VmId;
    type Effector = Effector;

    fn provide_effector(&self, vm_id: &Self::VmId, generation: i64) -> Self::Effector {
        (self.f)(vm_id, generation)
    }
}

/// A [`HooksProvider`] that wraps a closure.
pub struct FnHooksProvider<F, VmId, ExecutableMetadata> {
    f: F,
    phantom_data: std::marker::PhantomData<fn(&VmId, &ExecutableMetadata)>,
}

impl<F, VmId, ExecutableMetadata> FnHooksProvider<F, VmId, ExecutableMetadata> {
    /// Create a new [`FnHooksProvider`] from a given `f`.
    pub fn new(f: F) -> Self {
        Self {
            f,
            phantom_data: std::marker::PhantomData,
        }
    }
}

impl<F, VmId, ExecutableMetadata, Hooks> HooksProvider
    for FnHooksProvider<F, VmId, ExecutableMetadata>
where
    F: Fn(&VmId, &ExecutableMetadata) -> Hooks,
{
    type VmId = VmId;
    type ExecutableMetadata = ExecutableMetadata;
    type Hooks = Hooks;

    fn provide_hooks(
        &self,
        vm_id: &Self::VmId,
        executable_metadata: &Self::ExecutableMetadata,
    ) -> Self::Hooks {
        (self.f)(vm_id, executable_metadata)
    }
}
