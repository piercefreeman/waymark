//! Helpers shared by the tests of the assertion interface.

/// The output of `future`, which has to be ready at its first poll.
pub fn ready<F>(future: F) -> F::Output
where
    F: Future,
{
    let mut future = core::pin::pin!(future);
    let mut context = core::task::Context::from_waker(core::task::Waker::noop());

    match future.as_mut().poll(&mut context) {
        core::task::Poll::Ready(output) => output,
        core::task::Poll::Pending => panic!("the future is ready at its first poll"),
    }
}
