//! Run with `make verify-recovery`. The live backend supplies the outcomes of
//! writes and replays. We assume atomic operations, fresh generations, distinct
//! keys and a sequential current driver that retains prior results.

/// One bit per logical result. Incorporation includes successor states where
/// the VM no longer needs the original value. Acks can outlive their driver.
#[derive(Clone, Copy, Default, kani::Arbitrary)]
struct State {
    requests: u64,
    completions: u64,
    driver: u64,
    durable: u64,
    queued: u64,
    acknowledged: u64,
}

fn subset(left: u64, right: u64) -> bool {
    left & !right == 0
}

impl State {
    fn recoverable(self) -> u64 {
        self.completions | self.durable
    }

    fn invariant(self) -> bool {
        self.requests & self.recoverable() == 0
            && subset(self.acknowledged | self.queued, self.durable)
            && subset(self.durable, self.driver)
            && subset(self.driver, self.recoverable())
    }
}

#[derive(kani::Arbitrary)]
enum Event {
    Record(u64),
    DelayedRecord(u64),
    Complete(u64),
    Apply(u64),
    Revive,
    Save,
    DelayedSave(u64),
    Acknowledge(u64),
    LoseAcknowledgements,
}

fn observed(flag: &str) -> bool {
    match flag.as_bytes() {
        b"true" => true,
        b"false" => false,
        _ => panic!("invalid observation"),
    }
}

#[kani::proof]
fn recovery_preserves_results() {
    assert!(State::default().invariant());

    // Induction over a single arbitrary transition, independent of trace length.
    let mut state: State = kani::any();
    kani::assume(state.invariant());
    let before = state.recoverable();
    match kani::any::<Event>() {
        Event::Record(batch) => {
            // A current driver never re-emits a key whose result it has applied.
            let batch = batch & !state.driver;
            let fresh = batch & !(state.requests | state.completions);
            let replay = batch & state.completions;
            kani::cover!(
                replay != 0 && fresh != 0,
                "mixed fresh and completed requests"
            );
            state.requests |= fresh;
            let mut dispatch = fresh;
            if observed(env!("REPLAY_QUEUES")) {
                state.requests |= replay;
            }
            if observed(env!("REPLAY_DISPATCHES")) {
                dispatch |= replay;
            }
            assert!(
                dispatch & state.completions == 0,
                "replay authorized duplicate delivery"
            );
            if !observed(env!("REPLAY_PRESERVES_RESULT")) {
                state.completions &= !replay;
            }
        }
        Event::DelayedRecord(batch) => {
            let forgotten = batch & !(state.completions | state.requests);
            kani::cover!(
                forgotten & state.acknowledged != 0,
                "a request arrives after ack"
            );
            if observed(env!("STALE_QUEUES")) {
                state.requests |= forgotten;
            }
            let dispatch = if observed(env!("STALE_DISPATCHES")) {
                forgotten
            } else {
                0
            };
            assert!(
                dispatch & state.acknowledged == 0,
                "delayed request authorized after acknowledgement"
            );
        }
        Event::Complete(batch) => {
            if !observed(env!("COMPLETION_RETAINS_REQUEST")) {
                state.requests &= !batch;
            }
            state.completions |= batch;
        }
        Event::Apply(batch) => state.driver |= state.completions & batch,
        Event::Revive => state.driver = state.durable,
        Event::Save => {
            if observed(env!("CURRENT_WRITES")) {
                state.durable = state.driver;
            }
            if observed(env!("CURRENT_ACCEPTS")) {
                // A lost response or a dropped ack can leave any subset queued.
                state.queued |= state.driver & state.completions & kani::any::<u64>();
            }
        }
        Event::DelayedSave(snapshot) => {
            // A prior driver might have applied a completely different subset.
            kani::cover!(
                !subset(state.acknowledged, snapshot) && snapshot & state.completions != 0,
                "an old save would discard an acknowledged result"
            );
            if observed(env!("STALE_WRITES")) {
                state.durable = snapshot;
            }
            if observed(env!("STALE_ACCEPTS")) {
                state.queued |= snapshot & state.completions & kani::any::<u64>();
            }
        }
        Event::Acknowledge(batch) => {
            let deleted = state.queued & batch;
            state.acknowledged |= deleted;
            state.completions &= !deleted;
            state.queued &= !deleted;
        }
        Event::LoseAcknowledgements => state.queued = 0,
    }
    assert!(
        subset(before, state.recoverable()),
        "a result disappeared from durable storage"
    );
    assert!(
        subset(state.acknowledged, state.durable),
        "lost an acknowledged result"
    );
    assert!(
        subset(state.queued, state.durable),
        "queued an unsafe acknowledgement"
    );
    assert!(
        state.requests & state.recoverable() == 0,
        "a completed request remains deliverable"
    );
    assert!(state.invariant());
}
