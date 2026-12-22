//! Cooperative cancellation for API jobs, propagated to shared media helpers.
use std::future::Future;

use tokio_util::sync::CancellationToken;

tokio::task_local! {
    static CURRENT: CancellationToken;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Cancelled;

pub(crate) fn scope<F: Future>(
    token: CancellationToken,
    future: F,
) -> impl Future<Output = F::Output> {
    CURRENT.scope(token, future)
}

pub(crate) fn current() -> Option<CancellationToken> {
    CURRENT.try_with(Clone::clone).ok()
}

pub(crate) fn is_cancelled() -> bool {
    current().is_some_and(|token| token.is_cancelled())
}

pub(crate) async fn cancelled() {
    match current() {
        Some(token) => token.cancelled().await,
        None => std::future::pending::<()>().await,
    }
}

pub(crate) async fn run<F: Future>(future: F) -> Result<F::Output, Cancelled> {
    tokio::select! {
        biased;
        _ = cancelled() => Err(Cancelled),
        output = future => Ok(output),
    }
}
