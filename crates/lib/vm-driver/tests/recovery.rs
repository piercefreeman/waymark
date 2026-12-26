//! Exhaust every single failed save for a two-action join and a dependent call.

use std::sync::{Arc, Mutex};

use nonempty_collections::NEVec;
use tokio::sync::oneshot;
use waymark_system_vm::{Interpreter, Lowering, MaterialValue, RaisedException, Runtime, Spec};
use waymark_vm_codec_core::{DeserializerProvider as _, SerializerProvider as _};
use waymark_vm_codec_rmp::RmpCodec;
use waymark_vm_driver::{Error, Params, run};
use waymark_vm_driver_core::{PromiseResolution, PromiseSettlement, PromiseSettlementFor};
use waymark_vm_interpreter_coreset::Effect::Complete;
use waymark_vm_interpreter_extcallset::Effect::ActionCall;
use waymark_vm_interpreter_fullset::Effect::{CoreSet, ExtCallSet};
use waymark_vm_runtime_effect::EmittedEffect;
use waymark_vm_runtime_promise_core::PromiseStateId;

#[derive(Debug)]
enum Step {
    Call(usize, i64),
    Deliver(Vec<usize>),
    Finish,
}

struct Schedule<'a> {
    steps: &'a [Step],
    next: usize,
    acknowledgements: Vec<(usize, oneshot::Receiver<()>)>,
}

impl waymark_vm_driver_core::EffectHandler for &mut Schedule<'_> {
    type Effect = <Interpreter as waymark_vm_interpreter::Interpreter>::Effect;
    type Error = std::convert::Infallible;

    async fn handle_effect(
        &mut self,
        emitted: EmittedEffect<Self::Effect>,
    ) -> Result<(), Self::Error> {
        match (&self.steps[self.next], emitted.effect) {
            (
                Step::Call(index, argument),
                ExtCallSet(ActionCall {
                    promise_state_id,
                    action_ref,
                    args,
                }),
            ) => {
                assert_eq!(emitted.number.0, *index);
                assert_eq!(promise_state_id.to_raw(), *index);
                assert_eq!(action_ref.action_name, "double");
                assert_eq!(action_ref.call_args, ["value"]);
                assert_eq!(args, [MaterialValue::Int(*argument)]);
            }
            (Step::Finish, CoreSet(Complete(value))) => {
                assert_eq!(emitted.number.0, 3);
                assert_eq!(value, MaterialValue::Int(48));
            }
            other => panic!("unexpected effect at step {}: {other:?}", self.next),
        }
        self.next += 1;
        Ok(())
    }
}

impl waymark_vm_driver_core::PromiseSettler for &mut Schedule<'_> {
    type Value = MaterialValue;
    type RaisedException = RaisedException;
    type Ack = oneshot::Sender<()>;
    type Error = std::convert::Infallible;

    async fn get_promise_settlements(
        &mut self,
        waiting: NEVec<PromiseStateId>,
    ) -> Result<NEVec<PromiseSettlementFor<Self>>, Self::Error> {
        let Step::Deliver(ids) = &self.steps[self.next] else {
            panic!("unexpected wait at step {}: {waiting:?}", self.next);
        };
        let mut results = Vec::new();
        for &id in ids {
            let promise_state_id = PromiseStateId::from_raw(id);
            assert!(waiting.contains(&promise_state_id));
            let (ack, receipt) = oneshot::channel();
            self.acknowledgements.push((self.next, receipt));
            results.push(PromiseSettlement {
                promise_state_id,
                resolution: PromiseResolution::Resolved(MaterialValue::Int([2, 4, 48][id])),
                ack,
            });
        }
        self.next += 1;
        Ok(NEVec::try_from_vec(results).unwrap())
    }
}

struct Checkpoints {
    writes: Mutex<Vec<Vec<u8>>>,
    fail_at: Option<usize>,
}

impl waymark_vm_driver_core::SnapshotPersister for &Checkpoints {
    type Error = ();

    async fn persist_snapshot(&self, data: &[u8]) -> Result<(), Self::Error> {
        let mut writes = self.writes.lock().unwrap();
        let index = writes.len();
        writes.push(data.to_vec());
        if self.fail_at == Some(index) {
            Err(())
        } else {
            Ok(())
        }
    }
}

async fn drive(runtime: Runtime, steps: &[Step], fail_at: Option<usize>) -> Vec<Vec<u8>> {
    let mut schedule = Schedule {
        steps,
        next: 0,
        acknowledgements: Vec::new(),
    };
    let checkpoints = Checkpoints {
        writes: Mutex::default(),
        fail_at,
    };
    let error = run(Params {
        runtime,
        effector: &mut schedule,
        persister: &checkpoints,
        codec: RmpCodec,
        cancel: tokio_util::sync::CancellationToken::new(),
        hooks: waymark_vm_driver_hooks_noop::Noop::new(),
    })
    .await
    .unwrap_err();
    match fail_at {
        Some(index) => {
            assert!(matches!(error, Error::SnapshotPersistence(())), "{error:?}");
            assert_eq!(schedule.next, index + 1);
        }
        None => {
            assert!(
                matches!(error, Error::NoReadyFramesOrWaitingPromises),
                "{error:?}"
            );
            assert_eq!(schedule.next, steps.len());
        }
    }
    for (step, mut receipt) in schedule.acknowledgements {
        assert_eq!(
            receipt.try_recv().is_ok(),
            Some(step) != fail_at,
            "ack at step {step}"
        );
    }
    let writes = checkpoints.writes.into_inner().unwrap();
    assert_eq!(writes.len(), schedule.next);
    writes
}

#[tokio::test]
async fn recovery_preserves_effects_and_only_acknowledges_saved_results() {
    use Step::{Call, Deliver, Finish};

    let program = waymark_ir_parser::parse_program(
        "fn main(input: [], output: [total]):
    a, b = parallel:
        @double(value=1)
        @double(value=2)
    combined = a * 10 + b
    total = @double(value=combined)
    return total",
    )
    .unwrap();
    let program = waymark_vm_ast_old_proto::convert(program).unwrap();
    let executable =
        Arc::new(waymark_vm_compiler_for_ast_old::compile::<Spec, Lowering>(&program).unwrap());
    let fresh = || {
        Runtime::with_conventional_entrypoint(Interpreter::default(), executable.clone()).unwrap()
    };
    let mut initial = Vec::new();
    RmpCodec
        .with_serializer(&mut initial, |ser| fresh().snapshot(ser))
        .unwrap();

    for [first, second] in [[0, 1], [1, 0]] {
        for together in [false, true] {
            let mut steps = vec![Call(0, 1), Call(1, 2)];
            if together {
                steps.push(Deliver(vec![first, second]));
            } else {
                steps.extend([Deliver(vec![first]), Deliver(vec![second])]);
            }
            steps.extend([Call(2, 24), Deliver(vec![2]), Finish]);
            drive(fresh(), &steps, None).await;
            for cut in 0..steps.len() {
                let writes = drive(fresh(), &steps, Some(cut)).await;
                // An error can mean the write failed or its successful reply was lost.
                for committed in [cut, cut + 1] {
                    let snapshot = if committed == 0 {
                        &initial
                    } else {
                        &writes[committed - 1]
                    };
                    let restored = RmpCodec
                        .with_deserializer(snapshot, |de| {
                            Runtime::from_snapshot(Interpreter::default(), executable.clone(), de)
                        })
                        .unwrap();
                    drive(restored, &steps[committed..], None).await;
                }
            }
        }
    }
}
