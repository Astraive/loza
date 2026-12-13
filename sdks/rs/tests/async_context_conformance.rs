#![cfg(all(
    feature = "tokio",
    feature = "axum",
    feature = "actix",
    feature = "tower"
))]

use actix_web::{
    test::{call_service, init_service, TestRequest},
    web, App, HttpMessage, HttpRequest, HttpResponse,
};
use axum::{
    body::Body,
    extract::{Extension, Request as AxumRequest},
    http::StatusCode as AxumStatusCode,
    routing::get,
    Router,
};
use http::{Request as HttpRequestBuilder, Response as HttpResponseBuilder, StatusCode};
use loza::middleware::actix::LozaMiddleware as ActixLozaMiddleware;
use loza::middleware::axum::LozaLayer as AxumLozaLayer;
use loza::middleware::tower::{LozaService as TowerLozaService, MiddlewareConfig};
use loza::{EventHandle, Int, Params, String as AttrString};
use serde_json::Value;
use std::collections::HashSet;
use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::Duration;
use tower::Service;

async fn enrich_in_async_helper(user_id: String, total: i64) {
    tokio::time::sleep(Duration::from_millis(2)).await;
    tokio::task::yield_now().await;
    let ev = loza::current_event().expect("active event must survive across .await points");
    ev.append(AttrString("user.id", user_id));
    ev.append(Int("order.total", total));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn tokio_multi_thread_scope_event_propagates_across_awaits_with_zero_bleed() {
    let (logger, store) = loza::testkit::testkit("rs-tokio-mt");
    assert!(loza::current_event().is_none());

    let mut tasks = Vec::new();
    for idx in 0..50usize {
        let logger = logger.clone();
        tasks.push(tokio::spawn(async move {
            let mut params = Params::new("http.request").with_kind("http");
            params.method = Some("GET".to_string());
            params.path = Some(format!("/orders/{idx}"));
            let handle = EventHandle::new(logger.start_event(params));

            loza::scope_event(handle.clone(), async move {
                let first_id = loza::current_event()
                    .expect("event bound inside scope_event")
                    .event_id();
                enrich_in_async_helper(format!("user-{idx}"), (idx as i64) * 10).await;
                let second = loza::current_event().expect("event still bound after await");
                assert_eq!(second.event_id(), first_id);
                second.append(AttrString("order.id", format!("order-{idx}")));
            })
            .await;

            assert!(
                loza::current_event().is_none(),
                "task-local must be cleared after scope_event exits"
            );

            handle.with_mut(|ctx| {
                let _ = logger.finish(ctx, "success");
                let _ = logger.emit(ctx);
            });
        }));
    }

    for task in tasks {
        task.await.expect("spawned task must succeed");
    }

    assert!(loza::current_event().is_none());
    let events = store.events();
    assert_eq!(events.len(), 50);

    let mut seen = HashSet::new();
    for raw in events {
        let payload: Value = serde_json::from_str(&raw).expect("valid JSON");
        let path = payload["http"]["path"]
            .as_str()
            .or_else(|| payload["path"].as_str())
            .expect("path present");
        let idx: usize = path.rsplit('/').next().unwrap().parse().unwrap();
        assert_eq!(
            payload["user"]["id"].as_str(),
            Some(format!("user-{idx}").as_str())
        );
        assert_eq!(
            payload["attrs"]["order"]["id"].as_str(),
            Some(format!("order-{idx}").as_str())
        );
        assert_eq!(
            payload["attrs"]["order"]["total"].as_i64(),
            Some((idx as i64) * 10)
        );
        seen.insert(idx);
    }
    assert_eq!(seen.len(), 50);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn axum_middleware_exposes_event_handle_via_extension_and_current_event() {
    let (logger, store) = loza::testkit::testkit("rs-axum-async");

    let app = Router::new()
        .route(
            "/orders/:id",
            get(
                |Extension(ext_handle): Extension<EventHandle>,
                 axum::extract::Path(id): axum::extract::Path<String>| async move {
                    ext_handle.append(AttrString("ext.seen", "yes"));
                    let cur = loza::current_event().expect("current_event in axum handler");
                    assert_eq!(cur.event_id(), ext_handle.event_id());
                    enrich_in_async_helper(format!("axum-user-{id}"), 42).await;
                    "ok"
                },
            ),
        )
        .layer(AxumLozaLayer::new(logger, "checkout"));

    let mut handles = Vec::new();
    for idx in 0..20usize {
        let mut svc = app.clone();
        handles.push(tokio::spawn(async move {
            let req = AxumRequest::builder()
                .method("GET")
                .uri(format!("/orders/{idx}"))
                .body(Body::empty())
                .unwrap();
            std::future::poll_fn(|cx| <Router as Service<AxumRequest>>::poll_ready(&mut svc, cx))
                .await
                .unwrap();
            let res = <Router as Service<AxumRequest>>::call(&mut svc, req)
                .await
                .unwrap();
            assert_eq!(res.status(), AxumStatusCode::OK);
        }));
    }

    for h in handles {
        h.await.unwrap();
    }

    assert!(loza::current_event().is_none());
    let events = store.events();
    assert_eq!(events.len(), 20);
    for raw in events {
        let payload: Value = serde_json::from_str(&raw).unwrap();
        let path = payload["http"]["path"].as_str().unwrap();
        let idx = path.rsplit('/').next().unwrap();
        assert_eq!(
            payload["user"]["id"].as_str(),
            Some(format!("axum-user-{idx}").as_str())
        );
        assert_eq!(payload["attrs"]["order"]["total"].as_i64(), Some(42));
        assert_eq!(payload["attrs"]["ext"]["seen"].as_str(), Some("yes"));
    }
}

#[actix_web::test]
async fn actix_middleware_exposes_event_handle_via_extension_and_current_event() {
    let (logger, store) = loza::testkit();
    let app = init_service(
        App::new()
            .route(
                "/orders/{id}",
                web::get().to(|req: HttpRequest| async move {
                    let ext_handle = req
                        .extensions()
                        .get::<EventHandle>()
                        .cloned()
                        .expect("EventHandle must be in Actix request extensions");
                    ext_handle.append(AttrString("ext.seen", "yes"));
                    let cur = loza::current_event().expect("current_event in actix handler");
                    assert_eq!(cur.event_id(), ext_handle.event_id());
                    enrich_in_async_helper("actix-user".to_string(), 99).await;
                    HttpResponse::Ok().body("ok")
                }),
            )
            .wrap(ActixLozaMiddleware::new(logger, "checkout")),
    )
    .await;

    let req = TestRequest::get().uri("/orders/7").to_request();
    let res = call_service(&app, req).await;
    assert_eq!(res.status(), 200);
    assert!(loza::current_event().is_none());

    let events = store.events();
    assert_eq!(events.len(), 1);
    let payload: Value = serde_json::from_str(&events[0]).unwrap();
    assert_eq!(payload["user"]["id"].as_str(), Some("actix-user"));
    assert_eq!(payload["attrs"]["order"]["total"].as_i64(), Some(99));
    assert_eq!(payload["attrs"]["ext"]["seen"].as_str(), Some("yes"));
}

#[derive(Clone)]
struct EnrichingTowerService;

impl Service<HttpRequestBuilder<()>> for EnrichingTowerService {
    type Response = HttpResponseBuilder<String>;
    type Error = std::convert::Infallible;
    type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;

    fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, req: HttpRequestBuilder<()>) -> Self::Future {
        let ext_handle = req
            .extensions()
            .get::<EventHandle>()
            .cloned()
            .expect("EventHandle must be in Tower request extensions");
        ext_handle.append(AttrString("ext.seen", "yes"));
        Box::pin(async move {
            let cur = loza::current_event().expect("current_event in tower future");
            assert_eq!(cur.event_id(), ext_handle.event_id());
            enrich_in_async_helper("tower-user".to_string(), 77).await;
            Ok(HttpResponseBuilder::builder()
                .status(StatusCode::OK)
                .body("ok".to_string())
                .unwrap())
        })
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tower_middleware_exposes_event_handle_via_extension_and_current_event() {
    let (logger, store) = loza::testkit::testkit("rs-tower-async");
    let mut service = TowerLozaService::new(
        EnrichingTowerService,
        MiddlewareConfig {
            service: "checkout".to_string(),
            route: Some("/orders/:id".to_string()),
            recover_panics: true,
        },
        logger,
    );

    let req = HttpRequestBuilder::builder()
        .method("GET")
        .uri("/orders/55")
        .body(())
        .unwrap();
    let res = service.call(req).await.unwrap();
    assert_eq!(res.status(), StatusCode::OK);
    assert!(loza::current_event().is_none());

    let events = store.events();
    assert_eq!(events.len(), 1);
    let payload: Value = serde_json::from_str(&events[0]).unwrap();
    assert_eq!(payload["user"]["id"].as_str(), Some("tower-user"));
    assert_eq!(payload["attrs"]["order"]["total"].as_i64(), Some(77));
    assert_eq!(payload["attrs"]["ext"]["seen"].as_str(), Some("yes"));
}
