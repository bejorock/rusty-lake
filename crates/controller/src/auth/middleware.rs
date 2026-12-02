//! Authenticate each Flight RPC before dispatching to the generated service.
use std::sync::Arc;

use tonic::Status;

use super::{invalid, Auth};

// Only the exact Handshake route reaches the password check without a bearer.
#[derive(Clone)]
pub(crate) struct AuthLayer(pub(crate) Option<Arc<Auth>>);

impl<S> tower::Layer<S> for AuthLayer {
    type Service = Guard<S>;

    fn layer(&self, inner: S) -> Guard<S> {
        Guard {
            inner,
            auth: self.0.clone(),
        }
    }
}

#[derive(Clone)]
pub(crate) struct Guard<S> {
    inner: S,
    auth: Option<Arc<Auth>>,
}

impl<S, B, R> tower::Service<http::Request<B>> for Guard<S>
where
    S: tower::Service<http::Request<B>, Response = http::Response<R>> + Clone + Send + 'static,
    S::Future: Send + 'static,
    B: Send + 'static,
    R: Default + 'static,
{
    type Response = S::Response;
    type Error = S::Error;
    type Future = futures::future::Either<
        S::Future,
        futures::future::BoxFuture<'static, Result<S::Response, S::Error>>,
    >;

    fn poll_ready(
        &mut self,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, mut request: http::Request<B>) -> Self::Future {
        use futures::future::Either;
        let Some(auth) = self
            .auth
            .clone()
            .filter(|_| request.uri().path() != "/arrow.flight.protocol.FlightService/Handshake")
        else {
            return Either::Left(self.inner.call(request));
        };
        // poll_ready applies to the original service, not its clone.
        let replacement = self.inner.clone();
        let mut inner = std::mem::replace(&mut self.inner, replacement);
        Either::Right(Box::pin(async move {
            let result = match bearer(request.headers()) {
                Ok(token) => auth.authenticate(token).await,
                Err(error) => Err(error),
            };
            match result {
                Ok(caller) => {
                    // The SQL service separately gates these two multiplexed
                    // RPCs: only StatementUpdate and CloseSession can act.
                    if !matches!(
                        request.uri().path(),
                        "/arrow.flight.protocol.FlightService/DoPut"
                            | "/arrow.flight.protocol.FlightService/DoAction"
                    ) {
                        if let Err(error) = caller.reject_catalog_free() {
                            return Ok(error.into_http());
                        }
                    }
                    request.extensions_mut().insert(caller);
                }
                Err(error) => return Ok(error.into_http()),
            }
            inner.call(request).await
        }))
    }
}

fn bearer(headers: &http::HeaderMap) -> Result<&str, Status> {
    let mut values = headers.get_all("authorization").iter();
    let token = values
        .next()
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("Bearer "))
        .ok_or_else(invalid)?;
    if values.next().is_some() {
        return Err(invalid());
    }
    Ok(token)
}
