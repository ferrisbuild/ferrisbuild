//! Cooperative cancellation token shared across a run's lifecycle.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use tokio::sync::Notify;

/// Cooperative cancellation signal propagated to [`crate::RunExecutor`] and
/// [`crate::SandboxClient`].
#[derive(Debug, Clone, Default)]
pub struct CancelToken {
    cancelled: Arc<AtomicBool>,
    notify: Arc<Notify>,
}

impl CancelToken {
    pub fn new() -> Self {
        Self::default()
    }

    /// Triggers cancellation and wakes every awaiting task.
    pub fn cancel(&self) {
        if !self.cancelled.swap(true, Ordering::SeqCst) {
            self.notify.notify_waiters();
        }
    }

    /// Whether [`Self::cancel`] has been called.
    pub fn is_cancelled(&self) -> bool {
        self.cancelled.load(Ordering::SeqCst)
    }

    /// Resolves once [`Self::cancel`] has been called (immediately if already
    /// cancelled).
    pub async fn cancelled(&self) {
        loop {
            let notified = self.notify.notified();
            if self.is_cancelled() {
                return;
            }
            notified.await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn cancel_token_wakes_waiters_and_returns_immediately_after_cancel() {
        let token = CancelToken::new();
        assert!(!token.is_cancelled());
        let cloned = token.clone();
        let waiter = tokio::spawn(async move {
            cloned.cancelled().await;
            true
        });
        tokio::task::yield_now().await;
        token.cancel();
        assert!(token.is_cancelled());
        assert!(waiter.await.unwrap());
        token.cancelled().await;
    }
}
