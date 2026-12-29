use std::{sync::Arc, time::Duration};

use async_trait::async_trait;
use futures::{
    future::{select, Either},
    lock::Mutex,
    pin_mut, Future, FutureExt,
};

use crate::{
    error::AuthenticationError,
    executor::{Delay, Executor},
};

/// Gives the client its credentials.
///
/// Each call has the time limit `ConnectionRetryOptions::connection_timeout`. After that, the
/// client drops the call at the point where it waits.
#[async_trait]
pub trait Authentication: Send + Sync + 'static {
    fn auth_method_name(&self) -> String;

    async fn initialize(&mut self) -> Result<(), AuthenticationError>;

    async fn auth_data(&mut self) -> Result<Vec<u8>, AuthenticationError>;
}

/// The provider of a client, which all its connections share.
///
/// Each call has a time limit. It includes the wait for the lock, because a provider that hangs
/// keeps the lock that every other login needs.
#[derive(Clone)]
pub(crate) struct SharedAuthentication {
    provider: Arc<Mutex<Box<dyn Authentication>>>,
    limit: Duration,
    /// ends after `limit`
    expiry: Arc<dyn Fn() -> Delay + Send + Sync>,
}

impl SharedAuthentication {
    pub(crate) fn new(
        provider: Box<dyn Authentication>,
        limit: Duration,
        executor: impl Executor,
    ) -> Self {
        SharedAuthentication {
            provider: Arc::new(Mutex::new(provider)),
            limit,
            expiry: Arc::new(move || executor.delay(limit)),
        }
    }

    #[cfg_attr(feature = "telemetry", tracing::instrument(skip_all))]
    pub(crate) async fn initialize(&self) -> Result<(), AuthenticationError> {
        self.limited(async { self.provider.lock().await.initialize().await })
            .await
    }

    #[cfg_attr(feature = "telemetry", tracing::instrument(skip_all))]
    pub(crate) async fn auth_data(&self) -> Result<crate::Authentication, AuthenticationError> {
        self.limited(async {
            let mut provider = self.provider.lock().await;
            let name = provider.auth_method_name();
            // wrap the future of auth_data() with Shared so that it implements Sync
            let data = provider.auth_data().shared().await?;
            Ok(crate::Authentication { name, data })
        })
        .await
    }

    async fn limited<T>(
        &self,
        call: impl Future<Output = Result<T, AuthenticationError>>,
    ) -> Result<T, AuthenticationError> {
        let expiry = (self.expiry)();
        pin_mut!(call, expiry);
        match select(call, expiry).await {
            Either::Left((result, _)) => result,
            Either::Right(_) => Err(AuthenticationError::Retriable(format!(
                "the authentication provider did not answer within {:?}",
                self.limit
            ))),
        }
    }
}

pub mod basic;
#[cfg(feature = "auth-oauth2")]
pub mod oauth2;
pub mod token;

#[cfg(test)]
#[cfg(any(
    feature = "tokio-runtime",
    feature = "tokio-rustls-runtime-aws-lc-rs",
    feature = "tokio-rustls-runtime-ring"
))]
mod tests {
    use super::*;
    use crate::TokioExecutor;

    struct NeverAnswers;

    #[async_trait]
    impl Authentication for NeverAnswers {
        fn auth_method_name(&self) -> String {
            "token".to_string()
        }
        async fn initialize(&mut self) -> Result<(), AuthenticationError> {
            futures::future::pending().await
        }
        async fn auth_data(&mut self) -> Result<Vec<u8>, AuthenticationError> {
            futures::future::pending().await
        }
    }

    #[tokio::test]
    async fn every_wait_for_the_provider_has_a_limit() {
        let limit = Duration::from_millis(100);
        let auth = SharedAuthentication::new(Box::new(NeverAnswers), limit, TokioExecutor);
        let calls = async {
            assert!(auth.initialize().await.is_err());
            assert!(auth.auth_data().await.is_err());
            // another login keeps the lock
            let _lock = auth.provider.lock().await;
            assert!(auth.auth_data().await.is_err());
        };
        let calls = tokio::time::timeout(Duration::from_secs(5), calls).await;
        calls.expect("still waiting for the provider");
    }
}
