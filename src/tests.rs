use super::*;
use std::convert::Infallible;
use tokio::sync::mpsc;

async fn serve(app: Router) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    url
}

async fn proxy(mock: Router) -> String {
    let upstream = serve(mock.layer(DefaultBodyLimit::disable())).await;
    let base = serve(router(upstream, Duration::from_millis(20))).await;
    format!("{base}/v1/chat/completions")
}

#[tokio::test]
async fn five_streams_fifo_heartbeats_and_cancellation() {
    timeout(Duration::from_secs(10), async {
        let gate = Arc::new(Semaphore::new(0));
        let release = gate.clone();
        let (tx, mut arrivals) = mpsc::unbounded_channel();
        let url = proxy(Router::new().route(
            "/",
            post(move |headers: HeaderMap, body: Bytes| {
                let gate = gate.clone();
                let tx = tx.clone();
                async move {
                    assert_eq!(headers[AUTHORIZATION], "Bearer test");
                    tx.send(body).unwrap();
                    Body::from_stream(async_stream::stream! {
                        yield Ok::<_, Infallible>("data: ready\n\n");
                        gate.acquire().await.unwrap().forget();
                        yield Ok("data: [DONE]\n\n");
                    })
                }
            }),
        ))
        .await;
        let client = reqwest::Client::new();
        let mut responses = Vec::new();
        for id in 0..26 {
            let mut r = client
                .post(&url)
                .bearer_auth("test")
                .body(id.to_string())
                .send()
                .await
                .unwrap();
            let chunk = r.chunk().await.unwrap().unwrap();
            if id < 5 {
                assert_eq!(arrivals.recv().await.unwrap(), id.to_string());
                assert!(chunk.starts_with(b"data:") || chunk.starts_with(b": waiting"));
            } else {
                assert!(chunk.starts_with(b": waiting"));
            }
            responses.push(r);
        }
        assert!(
            responses[5]
                .chunk()
                .await
                .unwrap()
                .unwrap()
                .starts_with(b": waiting")
        );
        assert!(arrivals.try_recv().is_err());
        drop(responses.remove(5)); // cancel the first queued client
        tokio::time::sleep(Duration::from_millis(80)).await;
        drop(responses.remove(0)); // cancel a live stream
        assert_eq!(arrivals.recv().await.unwrap(), "6");
        for expected in 7..26 {
            assert!(arrivals.try_recv().is_err());
            release.add_permits(1);
            assert_eq!(arrivals.recv().await.unwrap(), expected.to_string());
        }
        release.add_permits(5);
        for r in responses {
            assert!(r.text().await.unwrap().ends_with("data: [DONE]\n\n"));
        }
        assert!(arrivals.try_recv().is_err());
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn forwards_http_errors_and_shares_retry_after() {
    let url = proxy(Router::new().route(
        "/",
        post(|| async { (StatusCode::TOO_MANY_REQUESTS, [(RETRY_AFTER, "1")], "busy") }),
    ))
    .await;
    let client = reqwest::Client::new();
    assert_eq!(client.post(&url).send().await.unwrap().status(), 401);
    let request = || client.post(&url).bearer_auth("test").send();
    let first = request().await.unwrap();
    assert_eq!(first.status(), 429);
    assert_eq!(first.headers()[RETRY_AFTER], "1");
    assert_eq!(first.text().await.unwrap(), "busy");
    let start = Instant::now();
    let second = request().await.unwrap().text().await.unwrap();
    assert!(start.elapsed() >= Duration::from_millis(900));
    assert!(second.starts_with(": waiting"));
    assert!(second.contains("\"code\":429"));
}

#[tokio::test]
async fn large_prompt_and_sse_pass_through_unchanged() {
    let prompt = format!(
        r#"{{"stream":true,"messages":[{{"role":"user","content":"{}"}}]}}"#,
        "x".repeat(4 * 1024 * 1024)
    );
    let expected = prompt.clone();
    let events = "data: {\"choices\":[]}\r\n\r\ndata: [DONE]\r\n\r\n";
    let url = proxy(Router::new().route(
        "/",
        post(move |body: Bytes| async move {
            assert_eq!(body, expected);
            ([(CONTENT_TYPE, "text/event-stream")], events)
        }),
    ))
    .await;
    let r = reqwest::Client::new()
        .post(url)
        .bearer_auth("test")
        .body(prompt)
        .send()
        .await
        .unwrap();
    assert_eq!(r.headers()[CONTENT_TYPE], "text/event-stream");
    assert!(r.text().await.unwrap().ends_with(events));
}
