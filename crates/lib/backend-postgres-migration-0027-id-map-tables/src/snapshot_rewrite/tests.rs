use super::*;
use crate::test_fixtures::{empty_after, empty_before, populated_after, populated_before};

/// A settled promise state: `{"Settled": {"Resolved": {"Int": 42}}}`.
const SETTLED_PROMISE_STATE: [u8; 24] = [
    0x81, 0xa7, 0x53, 0x65, 0x74, 0x74, 0x6c, 0x65, 0x64, 0x81, 0xa8, 0x52, 0x65, 0x73, 0x6f, 0x6c,
    0x76, 0x65, 0x64, 0x81, 0xa3, 0x49, 0x6e, 0x74,
];

/// [`SETTLED_PROMISE_STATE`] with its value.
fn settled_promise_state() -> Vec<u8> {
    let mut state = SETTLED_PROMISE_STATE.to_vec();
    state.push(0x2a);

    state
}

#[test]
fn populated_snapshot_is_rewritten_to_what_the_runtime_writes() {
    let rewritten = rewrite_snapshot(&populated_before()).expect("the snapshot is rewritten");

    assert_eq!(rewritten, populated_after());
}

#[test]
fn empty_snapshot_is_rewritten() {
    let rewritten = rewrite_snapshot(&empty_before()).expect("the snapshot is rewritten");

    assert_eq!(rewritten, empty_after());
}

#[test]
fn sixteen_promise_states_are_rewritten_under_the_wider_headers() {
    // 16 is the first count that no longer fits the one-byte headers.
    let mut before = vec![0x94, 0x90, 0xdc, 0x00, 0x10];
    let mut after = vec![0x94, 0x90, 0x92, 0x10, 0xde, 0x00, 0x10];

    for id in 0..16u8 {
        before.extend(settled_promise_state());

        after.push(id);
        after.extend(settled_promise_state());
    }

    before.extend([0x92, 0x00, 0x80, 0x00]);
    after.extend([0x91, 0x92, 0x00, 0x80, 0x00]);

    let rewritten = rewrite_snapshot(&before).expect("the snapshot is rewritten");

    assert_eq!(rewritten, after);
    check_rewritten_snapshot(&rewritten).expect("the rewritten snapshot passes the check");
}

#[test]
fn rewritten_snapshots_pass_the_check() {
    check_rewritten_snapshot(&populated_after()).expect("the populated snapshot passes");
    check_rewritten_snapshot(&empty_after()).expect("the empty snapshot passes");
}

#[test]
fn snapshot_in_the_shape_before_fails_the_check() {
    let populated = check_rewritten_snapshot(&populated_before());
    let empty = check_rewritten_snapshot(&empty_before());

    assert!(matches!(
        populated,
        Err(CheckRewrittenSnapshotError::PromiseStatesNotAnIdMapOfStates)
    ));
    assert!(matches!(
        empty,
        Err(CheckRewrittenSnapshotError::PromiseStatesNotAnIdMapOfStates)
    ));
}

#[test]
fn snapshot_already_rewritten_is_refused() {
    let populated = rewrite_snapshot(&populated_after());
    let empty = rewrite_snapshot(&empty_after());

    assert!(matches!(
        populated,
        Err(RewriteSnapshotError::PromiseStatesNotASequenceOfStates)
    ));
    assert!(matches!(
        empty,
        Err(RewriteSnapshotError::PromiseStatesNotASequenceOfStates)
    ));
}

#[test]
fn promise_states_table_with_something_else_than_a_state_is_refused() {
    // The table's one element is nil.
    let refused = rewrite_snapshot(&[0x94, 0x90, 0x91, 0xc0, 0x92, 0x00, 0x80, 0x00]);

    assert!(matches!(
        refused,
        Err(RewriteSnapshotError::PromiseStatesNotASequenceOfStates)
    ));
}

#[test]
fn select_states_table_with_an_id_at_its_next_id_is_refused() {
    // Next id 0, with a continuation under id 0.
    let refused = rewrite_snapshot(&[0x94, 0x90, 0x90, 0x92, 0x00, 0x81, 0x00, 0xc0, 0x00]);

    assert!(matches!(
        refused,
        Err(RewriteSnapshotError::SelectStatesNotANextIdWithContinuations)
    ));
}

#[test]
fn id_map_with_an_id_twice_is_refused() {
    // Next id 2, with two continuations under id 0.
    let refused = rewrite_snapshot(&[
        0x94, 0x90, 0x90, 0x92, 0x02, 0x82, 0x00, 0xc0, 0x00, 0xc0, 0x00,
    ]);

    // Next id 2, with two promise states under id 1.
    let mut snapshot = vec![0x94, 0x90, 0x92, 0x02, 0x82, 0x01];
    snapshot.extend(settled_promise_state());
    snapshot.push(0x01);
    snapshot.extend(settled_promise_state());
    snapshot.extend([0x91, 0x92, 0x00, 0x80, 0x00]);
    let failed = check_rewritten_snapshot(&snapshot);

    assert!(matches!(
        refused,
        Err(RewriteSnapshotError::SelectStatesNotANextIdWithContinuations)
    ));
    assert!(matches!(
        failed,
        Err(CheckRewrittenSnapshotError::PromiseStatesNotAnIdMapOfStates)
    ));
}

/// A snapshot in the shape before the migration whose ready frames are
/// `levels` lists, each the one element of the one around it, the
/// innermost one empty.
fn snapshot_with_ready_frames_nested(levels: usize) -> Vec<u8> {
    let mut snapshot = vec![0x94];
    snapshot.extend(std::iter::repeat_n(0x91, levels));
    snapshot.push(0x90);
    snapshot.extend([0x90, 0x92, 0x00, 0x80, 0x00]);

    snapshot
}

/// Run `work` on a thread with the stack the migration gives the rewrite.
fn on_the_rewrites_stack<Output>(work: impl FnOnce() -> Output + Send + 'static) -> Output
where
    Output: Send + 'static,
{
    std::thread::Builder::new()
        .stack_size(crate::deep_stack::STACK_SIZE)
        .spawn(work)
        .expect("start the thread")
        .join()
        .expect("the work returns")
}

#[test]
fn snapshot_nested_deeper_than_the_default_of_the_decoder_is_rewritten() {
    let snapshot = snapshot_with_ready_frames_nested(1000);

    let (default_read, checked) = on_the_rewrites_stack(move || {
        let default_read = rmpv::decode::read_value(&mut snapshot.as_slice()).map(|_value| ());
        let rewritten = rewrite_snapshot(&snapshot).expect("the snapshot is rewritten");

        (default_read, check_rewritten_snapshot(&rewritten))
    });

    // The decoder's default budget refuses this depth.
    assert!(matches!(
        default_read,
        Err(rmpv::decode::Error::DepthLimitExceeded)
    ));
    checked.expect("the rewritten snapshot passes the check");
}

/// The most levels of nested ready frames [`MAX_DEPTH`] admits: the
/// runtime state's sequence takes two units, each level two, and the
/// innermost list two, which comes to the budget exactly.
const MOST_LEVELS: usize = (MAX_DEPTH - 4) / 2;

#[test]
fn deepest_ready_frames_the_budget_admits_are_rewritten_and_pass_the_check() {
    let snapshot = snapshot_with_ready_frames_nested(MOST_LEVELS);

    let checked = on_the_rewrites_stack(move || {
        let rewritten = rewrite_snapshot(&snapshot).expect("the snapshot is rewritten");

        check_rewritten_snapshot(&rewritten)
    });

    checked.expect("the rewritten snapshot passes the check");
}

#[test]
fn ready_frames_one_level_deeper_than_the_budget_admits_are_refused() {
    let refused = on_the_rewrites_stack(|| {
        rewrite_snapshot(&snapshot_with_ready_frames_nested(MOST_LEVELS + 1))
    });

    let Err(error @ RewriteSnapshotError::Read(ReadSnapshotError::TooDeep { .. })) = refused else {
        panic!("the snapshot nests too deep");
    };
    assert_eq!(
        error.to_string(),
        "reading the snapshot: the value nests deeper than the decoder's depth budget of 8192: \
         two units to an array, a map or a binary, three to a string or an extension, one to any \
         other value"
    );
}

/// The most levels of nesting [`MAX_DEPTH`] admits inside a promise state
/// or a continuation: the runtime state's sequence, the table and the
/// state's map or the continuations' map take two units each, each level
/// two, and the innermost list two, which comes to the budget exactly.
const MOST_LEVELS_INSIDE_A_STATE: usize = (MAX_DEPTH - 8) / 2;

/// A snapshot in the shape before the migration with one promise state,
/// `Waiting` on `levels` lists, each the one element of the one around it,
/// the innermost one empty.
fn snapshot_with_a_promise_state_nested(levels: usize) -> Vec<u8> {
    let mut snapshot = vec![0x94, 0x90, 0x91, 0x81, 0xa7];
    snapshot.extend(b"Waiting");
    snapshot.extend(std::iter::repeat_n(0x91, levels));
    snapshot.push(0x90);
    snapshot.extend([0x92, 0x00, 0x80, 0x00]);

    snapshot
}

/// A snapshot in the shape before the migration with one continuation,
/// of id 0, made of `levels` lists, each the one element of the one around
/// it, the innermost one empty.
fn snapshot_with_a_continuation_nested(levels: usize) -> Vec<u8> {
    let mut snapshot = vec![0x94, 0x90, 0x90, 0x92, 0x01, 0x81, 0x00];
    snapshot.extend(std::iter::repeat_n(0x91, levels));
    snapshot.push(0x90);
    snapshot.push(0x00);

    snapshot
}

#[test]
fn deepest_promise_state_the_budget_admits_is_rewritten_and_passes_the_check() {
    let snapshot = snapshot_with_a_promise_state_nested(MOST_LEVELS_INSIDE_A_STATE);

    let (refused_one_deeper, checked) = on_the_rewrites_stack(move || {
        let refused_one_deeper = rewrite_snapshot(&snapshot_with_a_promise_state_nested(
            MOST_LEVELS_INSIDE_A_STATE + 1,
        ));
        let rewritten = rewrite_snapshot(&snapshot).expect("the snapshot is rewritten");

        (refused_one_deeper, check_rewritten_snapshot(&rewritten))
    });

    // The rewrite puts the state one container deeper than it was read.
    checked.expect("the rewritten snapshot passes the check");
    assert!(matches!(
        refused_one_deeper,
        Err(RewriteSnapshotError::Read(ReadSnapshotError::TooDeep {
            budget: MAX_DEPTH
        }))
    ));
}

#[test]
fn deepest_continuation_the_budget_admits_is_rewritten_and_passes_the_check() {
    let snapshot = snapshot_with_a_continuation_nested(MOST_LEVELS_INSIDE_A_STATE);

    let (refused_one_deeper, checked) = on_the_rewrites_stack(move || {
        let refused_one_deeper = rewrite_snapshot(&snapshot_with_a_continuation_nested(
            MOST_LEVELS_INSIDE_A_STATE + 1,
        ));
        let rewritten = rewrite_snapshot(&snapshot).expect("the snapshot is rewritten");

        (refused_one_deeper, check_rewritten_snapshot(&rewritten))
    });

    // The rewrite puts the continuations one container deeper than they
    // were read.
    checked.expect("the rewritten snapshot passes the check");
    assert!(matches!(
        refused_one_deeper,
        Err(RewriteSnapshotError::Read(ReadSnapshotError::TooDeep {
            budget: MAX_DEPTH
        }))
    ));
}

#[test]
fn select_states_table_already_rewritten_fails_the_rewrite_and_one_not_rewritten_the_check() {
    // The promise states table in the shape before, the select states
    // table in the shape after.
    let refused = rewrite_snapshot(&[0x94, 0x90, 0x90, 0x91, 0x92, 0x00, 0x80, 0x00]);

    // The promise states table in the shape after, the select states table
    // in the shape before.
    let failed = check_rewritten_snapshot(&[0x94, 0x90, 0x92, 0x00, 0x80, 0x92, 0x00, 0x80, 0x00]);

    assert!(matches!(
        refused,
        Err(RewriteSnapshotError::SelectStatesNotANextIdWithContinuations)
    ));
    assert!(matches!(
        failed,
        Err(CheckRewrittenSnapshotError::SelectStatesNotAnIdMapOfContinuations)
    ));
}

#[test]
fn bytes_after_the_value_are_refused() {
    let mut snapshot = empty_before();
    snapshot.push(0x00);

    let refused = rewrite_snapshot(&snapshot);

    assert!(matches!(
        refused,
        Err(RewriteSnapshotError::Read(
            ReadSnapshotError::TrailingBytes(1)
        ))
    ));
}

#[test]
fn value_that_is_not_a_runtime_state_is_refused() {
    let nil = rewrite_snapshot(&[0xc0]);
    let three_elements = rewrite_snapshot(&[0x93, 0x90, 0x90, 0x00]);

    assert!(matches!(
        nil,
        Err(RewriteSnapshotError::Read(
            ReadSnapshotError::NotARuntimeState
        ))
    ));
    assert!(matches!(
        three_elements,
        Err(RewriteSnapshotError::Read(
            ReadSnapshotError::NotARuntimeState
        ))
    ));
}

#[test]
fn truncated_snapshot_is_refused() {
    let snapshot = populated_before();
    let truncated = snapshot
        .get(..snapshot.len() - 1)
        .expect("the fixture has bytes");

    let refused = rewrite_snapshot(truncated);
    let failed = check_rewritten_snapshot(truncated);

    assert!(matches!(
        refused,
        Err(RewriteSnapshotError::Read(ReadSnapshotError::Decode(_)))
    ));
    assert!(matches!(
        failed,
        Err(CheckRewrittenSnapshotError::Read(
            ReadSnapshotError::Decode(_)
        ))
    ));
}
