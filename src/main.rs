use axum::{
    Router,
    body::{Body, Bytes},
    extract::{DefaultBodyLimit, State},
    http::{HeaderMap, StatusCode, header::*},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use std::{
    env,
    sync::{Arc, Mutex},
    time::{Duration, SystemTime},
};
use tokio::{
    net::TcpListener,
    sync::Semaphore,
    time::{Instant, sleep_until, timeout},
};

const TARKA: &str = "https://tarka.rest/v1/chat/completions";
const SLOTS: usize = 5;

struct Queue {
    client: reqwest::Client,
    upstream: String,
    slots: Arc<Semaphore>,
    resume: Mutex<Instant>,
    heartbeat: Duration,
}

fn retry_after(headers: &HeaderMap) -> Option<Duration> {
    let value = headers.get(RETRY_AFTER)?.to_str().ok()?;
    value.parse().ok().map(Duration::from_secs).or_else(|| {
        httpdate::parse_http_date(value)
            .ok()?
            .duration_since(SystemTime::now())
            .ok()
    })
}

async fn chat(State(queue): State<Arc<Queue>>, headers: HeaderMap, body: Bytes) -> Response {
    let Some(auth) = headers.get(AUTHORIZATION).cloned() else {
        return StatusCode::UNAUTHORIZED.into_response();
    };
    let heartbeat = queue.heartbeat;
    // This future and its permit belong to the downstream HTTP exchange.
    // Disconnecting drops the waiter or cancels the upstream stream.
    let mut pending = Box::pin(async move {
        let permit = queue.slots.clone().acquire_owned().await.unwrap();
        loop {
            let resume = *queue.resume.lock().unwrap();
            if resume <= Instant::now() {
                break;
            }
            sleep_until(resume).await;
        }
        let result = queue
            .client
            .post(&queue.upstream)
            .header(AUTHORIZATION, auth)
            .header(CONTENT_TYPE, "application/json")
            .body(body)
            .send()
            .await;
        if let Ok(r) = &result
            && matches!(r.status().as_u16(), 429 | 503)
            && let Some(until) =
                retry_after(r.headers()).and_then(|d| Instant::now().checked_add(d))
        {
            let mut resume = queue.resume.lock().unwrap();
            *resume = (*resume).max(until);
        }
        (result, permit)
    });

    let mut response = Response::new(Body::empty());
    let first = timeout(heartbeat, &mut pending).await.ok();
    // Preserve real HTTP status until we have to start a waiting SSE stream.
    match &first {
        Some((Ok(r), _)) => {
            *response.status_mut() = r.status();
            for name in [
                CONTENT_TYPE,
                RETRY_AFTER,
                HeaderName::from_static("x-request-id"),
            ] {
                if let Some(value) = r.headers().get(&name) {
                    response.headers_mut().insert(name, value.clone());
                }
            }
        }
        Some((Err(_), _)) => return StatusCode::BAD_GATEWAY.into_response(),
        None => {
            response
                .headers_mut()
                .insert(CONTENT_TYPE, "text/event-stream".parse().unwrap());
        }
    }
    response
        .headers_mut()
        .insert(CACHE_CONTROL, "no-store".parse().unwrap());
    *response.body_mut() = Body::from_stream(async_stream::stream! {
        let started = first.is_none();
        let (result, _permit) = match first {
            Some(pair) => pair,
            None => loop {
                yield Ok::<_, reqwest::Error>(Bytes::from_static(b": waiting\n\n"));
                if let Ok(pair) = timeout(heartbeat, &mut pending).await { break pair; }
            }
        };
        match result {
            Ok(mut r) if !started || r.status().is_success() => {
                loop {
                    match r.chunk().await {
                        Ok(Some(chunk)) => yield Ok(chunk),
                        Ok(None) => break,
                        Err(e) => { yield Err(e); break; }
                    }
                }
            }
            // Once a keepalive commits HTTP 200, report failures inside the stream.
            other => {
                let status = other.map(|r| r.status()).unwrap_or(StatusCode::BAD_GATEWAY);
                let error = serde_json::json!({"error": {"message": format!("Tarka: {status}"), "code": status.as_u16()}});
                yield Ok(Bytes::from(format!("data: {error}\n\n")));
            }
        }
    });
    response
}

fn router(upstream: String, heartbeat: Duration) -> Router {
    let queue = Queue {
        client: reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .retry(reqwest::retry::never())
            .connect_timeout(Duration::from_secs(20))
            .read_timeout(Duration::from_secs(300))
            .build()
            .unwrap(),
        upstream,
        slots: Arc::new(Semaphore::new(SLOTS)),
        resume: Mutex::new(Instant::now()),
        heartbeat,
    };
    Router::new()
        .route("/healthz", get(|| async { "ok" }))
        .route("/v1/chat/completions", post(chat))
        .layer(DefaultBodyLimit::disable())
        .with_state(Arc::new(queue))
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> std::io::Result<()> {
    let port = env::var("PORT").unwrap_or_else(|_| "8787".into());
    let local = TcpListener::bind(format!("127.0.0.1:{port}")).await?;
    let app = router(TARKA.into(), Duration::from_secs(30));
    if let Ok(port) = env::var("EXTRA_PORT") {
        let second = TcpListener::bind(format!("127.0.0.1:{port}")).await?;
        tokio::try_join!(axum::serve(local, app.clone()), axum::serve(second, app))?;
        Ok(())
    } else {
        axum::serve(local, app).await
    }
}

#[cfg(test)]
mod tests;
