use std::ops::Deref;

/// An ack permits deleting the only durable copy of a result outside the snapshot.
pub(super) async fn persist_and_ack<
    StoreError,
    Ack: waymark_vm_driver_core::PromiseSettlementAck,
>(
    write: impl Future<Output = Result<(), StoreError>>,
    acks: &mut Vec<Ack>,
    on_persisted: impl FnOnce(),
) -> Result<(), StoreError> {
    write.await?;
    on_persisted();
    for ack in acks.drain(..) {
        ack.acknowledge_promise_settlement();
    }
    Ok(())
}

/// Reusable buffer for serializing runtime snapshots.
///
/// The buffer keeps its allocation across ticks so snapshot size growth
/// is amortized.
#[derive(Default)]
pub struct Buffer {
    reusable_buffer: Vec<u8>,
}

impl Buffer {
    /// Run `serialize` with the internal byte buffer, then return a
    /// [`WriteGuard`] that provides `&[u8]` access to the result.
    ///
    /// When the guard is dropped the buffer is cleared, ensuring
    /// serialized state does not linger in memory.
    pub fn write_with<E>(
        &mut self,
        serialize: impl FnOnce(&mut Vec<u8>) -> Result<(), E>,
    ) -> Result<WriteGuard<'_>, E> {
        serialize(&mut self.reusable_buffer)?;
        Ok(WriteGuard { buffer: self })
    }
}

/// RAII guard returned by [`Buffer::write_with`].
///
/// While alive the guard provides `&[u8]` access to the serialized data.
/// On drop the internal buffer is cleared.
pub struct WriteGuard<'a> {
    buffer: &'a mut Buffer,
}

impl Deref for WriteGuard<'_> {
    type Target = [u8];

    fn deref(&self) -> &[u8] {
        &self.buffer.reusable_buffer
    }
}

impl Drop for WriteGuard<'_> {
    fn drop(&mut self) {
        self.buffer.reusable_buffer.clear();
    }
}

impl core::fmt::Debug for Buffer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Buffer")
            .field("data_used", &self.reusable_buffer.len())
            .field("capacity", &self.reusable_buffer.capacity())
            .finish()
    }
}

#[cfg(kani)]
mod proofs {
    use std::cell::Cell;
    use std::task::{Context, Poll, Waker};

    struct Receipt<'a> {
        saved: &'a Cell<bool>,
        acknowledged: &'a Cell<bool>,
    }

    impl waymark_vm_driver_core::PromiseSettlementAck for Receipt<'_> {
        fn acknowledge_promise_settlement(self) {
            assert!(self.saved.get());
            assert!(!self.acknowledged.replace(true));
        }
    }

    #[kani::proof]
    #[kani::unwind(3)]
    fn only_a_successful_snapshot_allows_acknowledgement() {
        let result = if kani::any() { Ok(()) } else { Err(()) };
        let saved = Cell::new(false);
        let mut pending = kani::any::<bool>();
        let store = std::future::poll_fn(|_| {
            if std::mem::take(&mut pending) {
                return Poll::Pending;
            }
            saved.set(result.is_ok());
            Poll::Ready(result)
        });
        let first = Cell::new(false);
        let second = Cell::new(false);
        let mut receipts = vec![
            Receipt {
                saved: &saved,
                acknowledged: &first,
            },
            Receipt {
                saved: &saved,
                acknowledged: &second,
            },
        ];
        {
            let mut write = std::pin::pin!(super::persist_and_ack(store, &mut receipts, || {}));
            let mut context = Context::from_waker(Waker::noop());
            let mut outcome = write.as_mut().poll(&mut context);
            if outcome.is_pending() {
                assert!(!first.get() && !second.get());
                // Drop the suspended driver or let the write finish.
                if kani::any() {
                    outcome = write.as_mut().poll(&mut context);
                    assert!(outcome.is_ready());
                }
            }
            assert!(outcome.is_pending() || outcome == Poll::Ready(result));
        }
        drop(receipts);
        assert!(first.get() == saved.get() && second.get() == saved.get());
    }
}
