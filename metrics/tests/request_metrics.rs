use metrics_exporter_prometheus::{PrometheusBuilder, PrometheusHandle};
use poc_metrics::{Requests, RequestsLayer};
use std::{
    future::{poll_fn, Future},
    pin::Pin,
    task::{Context, Poll, Waker},
};
use tower::{Layer, Service};

type RequestResult = Result<(), &'static str>;

#[derive(Clone)]
struct TestService;

impl Service<Poll<RequestResult>> for TestService {
    type Response = ();
    type Error = &'static str;
    type Future = Pin<Box<dyn Future<Output = RequestResult> + Send>>;

    fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<RequestResult> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, result: Poll<RequestResult>) -> Self::Future {
        Box::pin(poll_fn(move |_| result))
    }
}

fn with_requests(test: impl FnOnce(Requests<TestService>, PrometheusHandle)) {
    let recorder = PrometheusBuilder::new().build_recorder();
    metrics::with_local_recorder(&recorder, || {
        let service = RequestsLayer::new("active_requests", "request_duration").layer(TestService);
        test(service, recorder.handle());
    });
}

fn assert_active_requests(handle: &PrometheusHandle, expected: u32) {
    let scrape = handle.render();
    let sample = format!("active_requests {expected}");
    assert!(
        scrape.lines().any(|line| line == sample),
        "expected {sample:?} in scrape:\n{scrape}"
    );
}

#[test]
fn completed_requests_release_the_gauge() {
    with_requests(|mut service, handle| {
        let mut cx = Context::from_waker(Waker::noop());

        for result in [Ok(()), Err("request failed")] {
            let mut response = service.call(Poll::Ready(result));
            assert_active_requests(&handle, 1);
            assert_eq!(response.as_mut().poll(&mut cx), Poll::Ready(result));
            assert_active_requests(&handle, 0);
            drop(response);
            assert_active_requests(&handle, 0);
        }

        assert!(handle.render().contains("request_duration_count 2\n"));
    });
}

#[test]
fn dropping_an_unpolled_request_releases_the_gauge() {
    with_requests(|mut service, handle| {
        let response = service.call(Poll::Pending);
        assert_active_requests(&handle, 1);

        drop(response);
        assert_active_requests(&handle, 0);
        assert!(!handle.render().contains("request_duration"));
    });
}

#[test]
fn dropping_a_pending_request_releases_only_its_count() {
    with_requests(|mut service, handle| {
        let mut cx = Context::from_waker(Waker::noop());
        let mut pending = service.call(Poll::Pending);
        assert!(pending.as_mut().poll(&mut cx).is_pending());
        let mut other = service.call(Poll::Ready(Ok(())));
        assert_active_requests(&handle, 2);

        drop(pending);
        assert_active_requests(&handle, 1);
        assert!(!handle.render().contains("request_duration"));

        assert_eq!(other.as_mut().poll(&mut cx), Poll::Ready(Ok(())));
        assert_active_requests(&handle, 0);
    });
}
