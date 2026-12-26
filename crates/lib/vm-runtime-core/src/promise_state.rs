use derive_where::derive_where;

/// The settled outcome of a promise.
///
/// A promise settles at most once, with either of the two kinds of outcomes.
#[derive(Debug, Clone)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum SettledPromiseState<Value, RaisedException> {
    /// The promise has been resolved successfully with a value.
    Resolved(Value),

    /// The promise has been rejected with a raised exception.
    Rejected(RaisedException),
}

/// An error that occurs when an attempt to settle an already settled
/// promise is made.
///
/// Settling a promise is idempotent, so you could ignore this error if there
/// is no strong need for the promise to be settled with *this* particular
/// operation. The consequence of this error is that the value that was
/// provided for settling the promise has not been able to be stored in
/// the promise.
#[derive(Debug, thiserror::Error)]
#[error("settling an already settled promise")]
pub struct SettlingAlreadySettledPromiseError<Value> {
    /// The new value that has not been able to be stored in
    /// the already-settled promise.
    pub new_value: Value,
}

/// A runtime internal state associated with a promise.
#[derive_where(
    Debug;
    FunctionId, StateId, Value, RaisedException,
    waymark_vm_runtime_exception::MatchPatternOf<RaisedException>,
)]
#[cfg_attr(
    feature = "serde",
    derive(serde::Serialize, serde::Deserialize),
    serde(bound(
        serialize = "
            FunctionId: serde::Serialize,
            StateId: serde::Serialize,
            Value: serde::Serialize,
            RaisedException: serde::Serialize,
            waymark_vm_runtime_exception::MatchPatternOf<RaisedException>: serde::Serialize,
        ",
        deserialize = "
            FunctionId: serde::Deserialize<'de>,
            StateId: serde::Deserialize<'de>,
            Value: serde::Deserialize<'de>,
            RaisedException: serde::Deserialize<'de>,
            waymark_vm_runtime_exception::MatchPatternOf<RaisedException>: serde::Deserialize<'de>,
        ",
    ))
)]
pub enum PromiseState<FunctionId, StateId, Value, RaisedException>
where
    RaisedException: waymark_vm_runtime_exception::HasMatchPattern,
{
    /// A list of waiters to notify when a promise settles.
    ///
    /// Awaiting on it will add the frame to the list of waiters.
    Waiting(Vec<crate::PromiseWaiter<FunctionId, StateId, Value, RaisedException>>),

    /// A promise that has settled.
    ///
    /// Awaiting on it will resume immediately - with the value on
    /// a resolution, or by raising the exception on a rejection.
    Settled(SettledPromiseState<Value, RaisedException>),
}

/// The frames waiting on a promise.
pub(crate) type WaitersFor<FunctionId, StateId, Value, RaisedException> =
    Vec<crate::PromiseWaiter<FunctionId, StateId, Value, RaisedException>>;

impl<FunctionId, StateId, Value, RaisedException>
    PromiseState<FunctionId, StateId, Value, RaisedException>
where
    RaisedException: waymark_vm_runtime_exception::HasMatchPattern,
{
    /// Idempotently resolve a promise.
    ///
    /// Returns a list of waiters to notify, or an error if this promise
    /// has already settled.
    pub fn resolve(
        &mut self,
        value: Value,
    ) -> Result<
        WaitersFor<FunctionId, StateId, Value, RaisedException>,
        SettlingAlreadySettledPromiseError<Value>,
    > {
        let replaced = std::mem::replace(self, Self::Settled(SettledPromiseState::Resolved(value)));
        match replaced {
            PromiseState::Waiting(waiters) => Ok(waiters),
            PromiseState::Settled(original) => {
                // This shouldn't happen often.
                std::hint::cold_path();

                // Replace the original settlement back as we want
                // first-wins semantics.
                let new_settlement = std::mem::replace(self, Self::Settled(original));

                let Self::Settled(SettledPromiseState::Resolved(new_value)) = new_settlement else {
                    unreachable!();
                };

                Err(SettlingAlreadySettledPromiseError { new_value })
            }
        }
    }

    /// Idempotently reject a promise.
    ///
    /// Returns a list of waiters to notify, or an error if this promise
    /// has already settled.
    pub fn reject(
        &mut self,
        exception: RaisedException,
    ) -> Result<
        WaitersFor<FunctionId, StateId, Value, RaisedException>,
        SettlingAlreadySettledPromiseError<RaisedException>,
    > {
        let replaced = std::mem::replace(
            self,
            Self::Settled(SettledPromiseState::Rejected(exception)),
        );
        match replaced {
            PromiseState::Waiting(waiters) => Ok(waiters),
            PromiseState::Settled(original) => {
                // This shouldn't happen often.
                std::hint::cold_path();

                // Replace the original settlement back as we want
                // first-wins semantics.
                let new_settlement = std::mem::replace(self, Self::Settled(original));

                let Self::Settled(SettledPromiseState::Rejected(new_value)) = new_settlement else {
                    unreachable!();
                };

                Err(SettlingAlreadySettledPromiseError { new_value })
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use waymark_vm_runtime_promise_value::PromiseValue;

    use super::{PromiseState, SettledPromiseState};
    use crate::test_helpers::TestException;
    use crate::{
        Continuation, ExceptionHandlers, Frame, FrameKind, PromiseWaiter, RegisterId, Registers,
    };

    #[derive(Debug, Clone, PartialEq, Eq)]
    enum TestMaterialValue {
        Int(i32),
    }

    type TestValue = PromiseValue<TestMaterialValue>;

    impl waymark_vm_runtime_value::RootValueAccess for TestMaterialValue {
        type RootValue = TestValue;
    }

    fn continuation(
        dst: RegisterId,
        resume_state: usize,
    ) -> Continuation<&'static str, usize, TestValue, TestException, crate::ResumeWithValue> {
        Continuation::capture(
            Frame {
                func: "example",
                state: 0,
                regs: Registers::new(2),
                exception: None,
                exception_handler_blocks: ExceptionHandlers::new(),
                kind: FrameKind::TopLevel,
            },
            resume_state,
            dst,
        )
    }

    /// A completion can be redelivered after the VM persists its outcome but
    /// before acknowledgement. Even a conflicting delivery must leave it intact.
    /// Run with `cargo kani -p waymark-vm-runtime-core --tests`.
    #[cfg(kani)]
    #[kani::proof]
    #[kani::unwind(3)]
    fn redelivery_preserves_the_first_outcome() {
        let mut state =
            PromiseState::Waiting(vec![PromiseWaiter::Await(continuation(RegisterId(0), 3))]);
        let first = PromiseValue::Ready(TestMaterialValue::Int(kani::any()));
        let rejected = kani::any();
        let waiters = if rejected {
            state.reject(TestException("A")).unwrap()
        } else {
            state.resolve(first.clone()).unwrap()
        };
        assert!(waiters.len() == 1);

        if kani::any() {
            let next = PromiseValue::Ready(TestMaterialValue::Int(kani::any()));
            assert!(state.resolve(next.clone()).unwrap_err().new_value == next);
        } else {
            let next = TestException("B");
            assert!(state.reject(next.clone()).unwrap_err().new_value == next);
        }
        match state {
            PromiseState::Settled(SettledPromiseState::Resolved(value)) => {
                assert!(!rejected && value == first);
            }
            PromiseState::Settled(SettledPromiseState::Rejected(error)) => {
                assert!(rejected && error == TestException("A"));
            }
            PromiseState::Waiting(_) => panic!("redelivery reopened a settled promise"),
        }
    }

    #[test]
    fn resolve_waiting_promise_returns_continuations_and_marks_resolved() {
        let mut state =
            PromiseState::Waiting(vec![PromiseWaiter::Await(continuation(RegisterId(1), 3))]);

        let continuations = state
            .resolve(PromiseValue::Ready(TestMaterialValue::Int(17)))
            .expect("waiting promise should resolve");

        assert_eq!(continuations.len(), 1);
        assert!(matches!(
            &state,
            PromiseState::Settled(SettledPromiseState::Resolved(PromiseValue::Ready(
                TestMaterialValue::Int(value)
            ))) if *value == 17
        ));

        let Some(PromiseWaiter::Await(continuation)) = continuations.into_iter().next() else {
            panic!("continuation waiter is returned");
        };
        let resumed = continuation.resume(PromiseValue::Ready(TestMaterialValue::Int(17)));
        assert_eq!(resumed.state, 3);
        assert_eq!(resumed.regs.get(RegisterId(0)), None);
        assert_eq!(
            resumed.regs.get(RegisterId(1)),
            Some(&PromiseValue::Ready(TestMaterialValue::Int(17)))
        );
        assert!(resumed.exception.is_none());
    }

    #[test]
    fn resolve_settled_promise_returns_error_and_preserves_original_settlement() {
        let mut state = PromiseState::<&'static str, usize, TestValue, TestException>::Settled(
            SettledPromiseState::Resolved(PromiseValue::Ready(TestMaterialValue::Int(5))),
        );

        let err = match state.resolve(PromiseValue::Ready(TestMaterialValue::Int(9))) {
            Ok(_) => panic!("settled promise should reject a second settlement"),
            Err(err) => err,
        };

        assert!(matches!(
            err.new_value,
            PromiseValue::Ready(TestMaterialValue::Int(9))
        ));
        assert!(matches!(
            &state,
            PromiseState::Settled(SettledPromiseState::Resolved(PromiseValue::Ready(
                TestMaterialValue::Int(value)
            ))) if *value == 5
        ));
    }

    #[test]
    fn reject_waiting_promise_preserves_exceptional_settlements() {
        let mut state =
            PromiseState::Waiting(vec![PromiseWaiter::Await(continuation(RegisterId(1), 3))]);

        let continuations = state
            .reject(TestException("ValueError"))
            .expect("waiting promise should settle exceptionally");

        assert!(matches!(
            &state,
            PromiseState::Settled(SettledPromiseState::Rejected(TestException("ValueError")))
        ));

        let Some(PromiseWaiter::Await(continuation)) = continuations.into_iter().next() else {
            panic!("continuation waiter is returned");
        };
        let resumed = continuation.raise_exception(TestException("ValueError"));

        let Some(exception) = resumed.exception else {
            panic!("exceptional resume should raise into the frame");
        };
        assert_eq!(exception, TestException("ValueError"));
    }
}
