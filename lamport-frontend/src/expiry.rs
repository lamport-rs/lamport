//! Ends streams whose token has expired.
//!
//! The check before a call sees a token once, and a stream can stay open for days. So each stream also ends by itself.
//! What a client sends ends in [`crate::receive::Inbound`], and with it the calls that need it. The responses of the
//! other calls end with [`Expiry::end`].

use std::pin::Pin;
use std::task::{Context, Poll};

use futures_util::stream::{Stream, StreamExt as _, poll_fn};
use lamport_security::Claims;
use tokio::time::{Instant, Sleep, sleep_until};
use tonic::Status;

use crate::failure::failed;
use crate::proto::common::ErrorReason;

/// When the token of a call is no longer valid. Absent if that never happens.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct Expiry(Option<Instant>);

impl Expiry {
    pub(crate) fn new(claims: &Claims) -> Self {
        // A time that is too far for the clock is never reached.
        Self(claims.left().and_then(|left| Instant::now().checked_add(left)))
    }

    #[cfg(test)]
    pub(crate) fn after(left: std::time::Duration) -> Self {
        Self(Some(Instant::now() + left))
    }

    /// Returns the expiry that the check of the call passed on with `request`.
    pub(crate) fn of<T>(request: &tonic::Request<T>) -> Self {
        request.extensions().get().copied().unwrap_or_default()
    }

    /// Returns a future that completes at the expiry.
    pub(crate) fn expired(self) -> Expired {
        Expired(self.0.map(|at| Box::pin(sleep_until(at))))
    }

    /// Returns `responses`, which end with [`token_expired`] at the expiry.
    pub(crate) fn end<S, T>(self, responses: S) -> impl Stream<Item = Result<T, Status>> + Unpin
    where
        S: Stream<Item = Result<T, Status>> + Unpin,
    {
        let mut expired = self.expired();
        // Dropped at the expiry, because a live query ends with its responses.
        let mut responses = Some(responses);
        poll_fn(move |context| {
            let Some(open) = &mut responses else {
                return Poll::Ready(None);
            };
            if Pin::new(&mut expired).poll(context).is_ready() {
                responses = None;
                return Poll::Ready(Some(Err(token_expired())));
            }
            open.poll_next_unpin(context)
        })
    }
}

/// Completes once a token has expired.
pub(crate) struct Expired(Option<Pin<Box<Sleep>>>);

impl Expired {
    /// Whether the token has expired already.
    pub(crate) fn is_over(&self) -> bool {
        self.0.as_ref().is_some_and(|sleep| sleep.deadline() <= Instant::now())
    }
}

impl Future for Expired {
    type Output = ();

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        match &mut self.0 {
            Some(sleep) => sleep.as_mut().poll(cx),
            None => Poll::Pending,
        }
    }
}

/// Returns the status of a stream whose token has expired.
pub(crate) fn token_expired() -> Status {
    failed(ErrorReason::TokenInvalid, "the token has expired")
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use futures_util::StreamExt as _;
    use futures_util::stream::{iter, pending, repeat_with};
    use lamport_security::Claims;
    use tokio::time::{Instant, timeout};
    use tonic::{Code, Status};

    use super::Expiry;

    fn in_seconds(seconds: u64) -> Expiry {
        Expiry::after(Duration::from_secs(seconds))
    }

    #[tokio::test(start_paused = true)]
    async fn responses_end_once_the_token_has_expired() {
        let start = Instant::now();
        let mut responses = in_seconds(5).end(iter([Ok::<_, Status>(1)]).chain(pending()));
        assert_eq!(responses.next().await.unwrap().unwrap(), 1);
        let end = timeout(Duration::from_secs(60), responses.next()).await;
        let end = end.expect("the responses go on").unwrap().unwrap_err();
        assert_eq!(end.code(), Code::Unauthenticated);
        assert_eq!(start.elapsed().as_secs(), 5);
        assert!(responses.next().await.is_none());
    }

    /// A stream that always has another response would otherwise never end.
    #[tokio::test(start_paused = true)]
    async fn no_response_follows_the_expiry() {
        let mut responses = in_seconds(5).end(repeat_with(|| Ok::<_, Status>(1)));
        responses.next().await.unwrap().unwrap();
        tokio::time::advance(Duration::from_secs(6)).await;
        responses.next().await.unwrap().unwrap_err();
    }

    #[tokio::test(start_paused = true)]
    async fn responses_that_end_before_the_expiry_end_normally() {
        for expiry in [Expiry::default(), in_seconds(5)] {
            let responses: Vec<_> = expiry.end(iter([Ok::<_, Status>(1)])).collect().await;
            assert_eq!(responses.len(), 1);
            responses[0].as_ref().unwrap();
        }
    }

    #[tokio::test(start_paused = true)]
    async fn the_expiry_is_that_of_the_claims() {
        let claims = Claims::new("a", "test");
        assert_eq!(Expiry::new(&claims), Expiry::default());
        assert_eq!(Expiry::new(&claims.clone().until(Duration::ZERO)), in_seconds(0));
        assert_eq!(Expiry::new(&claims.until(Duration::MAX)), Expiry::default());
    }
}
