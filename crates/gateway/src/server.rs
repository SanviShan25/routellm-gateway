//! HTTP surface and the per-request pipeline.
//!
//! ```text
//! auth -> parse -> plan route -> rate limit + budget -> PII -> cache lookup
//!      -> dispatch (retry / fallback / breaker) -> respond (JSON or SSE)
//!      -> finish: spend, token correction, cache store, usage event
//! ```

use std::{
    sync::Arc,
    time::{Duration, Instant},
};

use axum::{
    body::{Body, Bytes},
    extract::State,
    http::{HeaderMap, HeaderValue, StatusCode},
    response::{IntoResponse, Response},
    routing::{get, post},
    Json,
};
use futures::{stream, StreamExt};
use serde_json::{json, Value};
use tracing::{Instrument, Span};

use crate::{
    api::{ChatRequest, Usage},
    cache::{Hit, Lookup, Pending, SemanticCache},
    config::{Config, Policy},
    error::ApiError,
    keys::{extract_key, KeyStore, Principal, Team},
    limits::{Admission, Limiter},
    pg::PgStore,
    pii::{PiiEngine, PiiError},
    providers::{ChunkStream, ProviderError, Upstream},
    router::{Deployment, Plan, Router},
    telemetry::usage::{UsageEvent, UsageSink},
    util::unix_ms,
};

pub struct AppState {
    pub cfg: Arc<Config>,
    pub router: Router,
    pub keys: Arc<dyn KeyStore>,
    pub limiter: Arc<dyn Limiter>,
    pub pg: Option<Arc<PgStore>>,
    pub static_teams: Vec<Team>,
    pub cache: Option<Arc<SemanticCache>>,
    pub pii: PiiEngine,
    pub usage: UsageSink,
}

pub type Shared = Arc<AppState>;

pub fn app(state: Shared) -> axum::Router {
    axum::Router::new()
        .route("/v1/chat/completions", post(chat_completions))
        .route("/v1/models", get(list_models))
        .route("/healthz", get(|| async { "ok" }))
        .route("/admin/breakers", get(breakers))
        .route("/admin/cache", get(cache_stats))
        .merge(crate::admin::routes())
        .with_state(state)
}

async fn list_models(State(st): State<Shared>) -> Json<Value> {
    let data: Vec<Value> = st
        .router
        .model_names()
        .into_iter()
        .map(|id| {
            let kind = if st.router.routes.contains_key(&id) {
                "route"
            } else {
                "model"
            };
            json!({"id": id, "object": "model", "owned_by": "routellm-gateway", "routellm_kind": kind})
        })
        .collect();
    Json(json!({"object": "list", "data": data}))
}

async fn breakers(State(st): State<Shared>, headers: HeaderMap) -> Result<Json<Value>, ApiError> {
    require_admin(&st, &headers)?;
    Ok(Json(json!({"deployments": st.router.breaker.snapshot()})))
}

async fn cache_stats(State(st): State<Shared>, headers: HeaderMap) -> Result<Json<Value>, ApiError> {
    require_admin(&st, &headers)?;
    Ok(Json(
        st.cache
            .as_ref()
            .map(|c| c.stats())
            .unwrap_or(json!({"enabled": false})),
    ))
}

pub fn require_admin(st: &AppState, headers: &HeaderMap) -> Result<(), ApiError> {
    let admin = &st.cfg.server.admin_key;
    if admin.is_empty() {
        return Err(ApiError::new(
            StatusCode::NOT_FOUND,
            "invalid_request_error",
            "admin_disabled",
            "admin API is disabled",
        ));
    }
    match extract_key(headers) {
        Some(k) if constant_time_eq(k.as_bytes(), admin.as_bytes()) => Ok(()),
        _ => Err(ApiError::unauthorized("invalid admin key")),
    }
}

fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    a.len() == b.len() && a.iter().zip(b).fold(0u8, |acc, (x, y)| acc | (x ^ y)) == 0
}

/// Mutable per-request state shared by the pipeline stages.
struct Ctx {
    started: Instant,
    ev: UsageEvent,
    /// Time spent waiting on providers (and the embedder), excluded from overhead.
    external_wait: Duration,
}

async fn chat_completions(State(st): State<Shared>, headers: HeaderMap, body: Bytes) -> Response {
    let request_id = headers
        .get("x-request-id")
        .and_then(|v| v.to_str().ok())
        .filter(|v| v.len() <= 128)
        .map(String::from)
        .unwrap_or_else(|| uuid::Uuid::new_v4().to_string());
    let span = tracing::info_span!(
        "chat_completions",
        otel.kind = "server",
        request_id = %request_id,
        team = tracing::field::Empty,
        gen_ai.request.model = tracing::field::Empty,
        gen_ai.system = tracing::field::Empty,
        routellm.deployment = tracing::field::Empty,
        routellm.cache = tracing::field::Empty,
        gen_ai.usage.input_tokens = tracing::field::Empty,
        gen_ai.usage.output_tokens = tracing::field::Empty,
    );
    crate::telemetry::otel::set_parent_from_headers(&span, &headers);
    let mut ctx = Ctx {
        started: Instant::now(),
        ev: UsageEvent {
            ts_ms: unix_ms(),
            request_id: request_id.clone(),
            trace_id: crate::telemetry::otel::trace_id(&span),
            ..Default::default()
        },
        external_wait: Duration::ZERO,
    };
    let result = handle(&st, &headers, &body, &mut ctx).instrument(span.clone()).await;
    let mut resp = match result {
        Ok(r) => r,
        Err(e) => {
            ctx.ev.status = match e.code {
                "rate_limit_exceeded" => "rate_limited",
                "budget_exceeded" => "budget_exceeded",
                "pii_detected" => "pii_blocked",
                _ => "error",
            }
            .into();
            ctx.ev.http_status = e.status.as_u16();
            if ctx.ev.error_code.is_empty() {
                ctx.ev.error_code = e.code.into();
            }
            ctx.ev.latency_ms = ctx.started.elapsed().as_millis() as u32;
            ctx.ev.overhead_ms = overhead_ms(&ctx);
            st.usage.emit(ctx.ev);
            e.into_response()
        }
    };
    if let Ok(v) = HeaderValue::from_str(&request_id) {
        resp.headers_mut().insert("x-request-id", v);
    }
    resp
}

fn overhead_ms(ctx: &Ctx) -> f32 {
    ctx.started.elapsed().saturating_sub(ctx.external_wait).as_secs_f32() * 1000.0
}

async fn handle(st: &Shared, headers: &HeaderMap, body: &[u8], ctx: &mut Ctx) -> Result<Response, ApiError> {
    // 1. Authenticate.
    let key = extract_key(headers).ok_or_else(|| ApiError::unauthorized("missing API key"))?;
    let principal = st
        .keys
        .authenticate(&key)
        .await
        .map_err(|e| {
            tracing::error!(error = %e, "key store unavailable");
            ApiError::unavailable("authentication backend unavailable")
        })?
        .ok_or_else(|| ApiError::unauthorized("invalid API key"))?;
    let team = principal.team.clone();
    ctx.ev.team_id = team.id.clone();
    ctx.ev.team_name = team.name.clone();
    ctx.ev.key_id = principal.key_id.clone();
    Span::current().record("team", team.name.as_str());

    // 2. Parse and plan.
    let mut req = ChatRequest::parse(body)?;
    let model = req.model().to_string();
    ctx.ev.requested_model = model.clone();
    ctx.ev.stream = req.stream();
    Span::current().record("gen_ai.request.model", model.as_str());
    if let Some(allowed) = &team.allowed_models {
        if !allowed.iter().any(|m| m == &model) {
            return Err(ApiError::forbidden(format!(
                "team {} may not use model {model}",
                team.name
            )));
        }
    }
    let policy_override = match headers.get("x-routellm-policy").and_then(|v| v.to_str().ok()) {
        Some(p) => Some(
            p.parse::<Policy>()
                .map_err(|_| ApiError::bad_request("x-routellm-policy must be cheapest|best|ordered"))?,
        ),
        None => None,
    };
    let est_in = req.estimate_prompt_tokens();
    let est_out = req.max_tokens().unwrap_or(st.cfg.limits.default_max_tokens);
    let plan = st
        .router
        .plan(&model, policy_override, est_in, est_out)
        .ok_or_else(|| ApiError::not_found(format!("unknown model `{model}`; see GET /v1/models")))?;
    ctx.ev.policy = format!("{:?}", plan.policy).to_lowercase();
    ctx.ev.cache = "disabled".into();

    // 3. Admission: budget, then requests/min and tokens/min. If the limiter backend is
    //    down we fail open (availability over strictness) and log loudly.
    match st.limiter.admit(&team, est_in + est_out, &st.cfg.limits).await {
        Ok(Admission::Ok) => {}
        Ok(Admission::RateLimited { retry_after_ms, limit }) => {
            return Err(ApiError::rate_limited(
                format!("team {} exceeded its {limit}-per-minute limit", team.name),
                retry_after_ms.div_ceil(1000),
            ));
        }
        Ok(Admission::BudgetExceeded { spent_usd, budget_usd }) => {
            return Err(ApiError::budget_exceeded(format!(
                "team {} has spent ${spent_usd:.4} of its ${budget_usd:.2} monthly budget",
                team.name
            )));
        }
        Err(e) => tracing::error!(error = %e, "limiter unavailable; admitting request"),
    }

    // 5. PII: redact (or block) before anything is cached or sent upstream.
    if team.pii_mode != crate::config::PiiMode::Off {
        let span = tracing::info_span!(
            "pii_redaction",
            mode = team.pii_mode.as_str(),
            entities = tracing::field::Empty
        );
        match st.pii.apply(team.pii_mode, &mut req).instrument(span.clone()).await {
            Ok(report) => {
                span.record("entities", report.entities);
                ctx.ev.pii_entities = report.entities.min(u16::MAX as usize) as u16;
                ctx.ev.pii_types = report.types;
            }
            Err(PiiError::Blocked(types)) => {
                ctx.ev.pii_types = types.clone();
                return Err(ApiError::new(
                    StatusCode::BAD_REQUEST,
                    "invalid_request_error",
                    "pii_detected",
                    format!(
                        "request contains personal data ({}) and team policy is to block it",
                        types.join(", ")
                    ),
                ));
            }
            Err(PiiError::DetectorUnavailable(e)) => {
                tracing::error!(error = %e, "PII detector unavailable and fail_open is false");
                return Err(ApiError::unavailable("PII detection unavailable"));
            }
        }
    }

    // 6. Cache: exact match, then semantic match within the namespace.
    let mut cache_pending: Option<Pending> = None;
    if let Some(cache) = &st.cache {
        match cache.bypass_reason(&team, &req, headers) {
            Some(_) => ctx.ev.cache = "bypass".into(),
            None => match cache
                .lookup(&team.id, &req)
                .instrument(tracing::info_span!("cache_lookup"))
                .await
            {
                Lookup::Hit(hit) => {
                    let delta = -((est_in + est_out) as i64);
                    return Ok(respond_hit(st, &principal, *hit, &req, ctx, delta));
                }
                Lookup::Miss(p) => {
                    ctx.ev.cache = "miss".into();
                    cache_pending = Some(p);
                }
                Lookup::Bypass(_) => ctx.ev.cache = "bypass".into(),
            },
        }
    }

    // 7. Dispatch with retries and fallbacks, under the whole-request deadline.
    let deadline = Duration::from_millis(st.cfg.server.request_timeout_ms);
    let wait_start = Instant::now();
    let dispatched = tokio::time::timeout(deadline, dispatch(st, &plan, &req, ctx)).await;
    ctx.external_wait += wait_start.elapsed();
    let (dep, upstream) = match dispatched {
        Ok(r) => r?,
        Err(_) => {
            return Err(ApiError::new(
                StatusCode::GATEWAY_TIMEOUT,
                "server_error",
                "timeout",
                "request deadline exceeded",
            ))
        }
    };
    ctx.ev.deployment = dep.id.clone();
    ctx.ev.provider = dep.provider.name.clone();
    ctx.ev.upstream_model = dep.upstream_model.clone();
    ctx.ev.upstream_latency_ms = wait_start.elapsed().as_millis() as u32;
    Span::current().record("routellm.deployment", dep.id.as_str());
    Span::current().record("gen_ai.system", dep.provider.name.as_str());

    let finish = Finish {
        st: st.clone(),
        principal,
        dep: dep.clone(),
        est_in,
        est_out,
        ev: std::mem::take(&mut ctx.ev),
        started: ctx.started,
        external_wait: ctx.external_wait,
        content: String::new(),
        finish_reason: None,
        usage: None,
        error: None,
        completed: false,
        span: Span::current(),
        cache_pending,
        full_response: None,
    };
    let headers_out = response_headers(&dep, &model, finish.ev.attempts);
    match upstream {
        Upstream::Full(v) => Ok(respond_full(v, finish, headers_out)),
        Upstream::Stream(s) => Ok(respond_stream(s, finish, headers_out, req.wants_stream_usage())),
    }
}

fn response_headers(dep: &Deployment, requested: &str, attempts: u8) -> Vec<(&'static str, String)> {
    vec![
        ("x-routellm-requested-model", requested.to_string()),
        ("x-routellm-deployment", dep.id.clone()),
        ("x-routellm-provider", dep.provider.name.clone()),
        ("x-routellm-attempts", attempts.to_string()),
    ]
}

fn apply_headers(resp: &mut Response, headers: Vec<(&'static str, String)>) {
    for (k, v) in headers {
        if let Ok(v) = HeaderValue::from_str(&v) {
            resp.headers_mut().insert(k, v);
        }
    }
}

/// Tries candidates in order. Retries the same deployment on transient errors, moves
/// to the next deployment otherwise, and stops early on client errors.
async fn dispatch(
    st: &Shared,
    plan: &Plan,
    req: &ChatRequest,
    ctx: &mut Ctx,
) -> Result<(Arc<Deployment>, Upstream), ApiError> {
    let retry = &st.cfg.retry;
    let mut attempts: u32 = 0;
    let mut last_err: Option<ProviderError> = None;
    'candidates: for (idx, dep) in plan.candidates.iter().enumerate() {
        for i in 0..retry.attempts_per_candidate.max(1) {
            if attempts >= retry.max_total_attempts.max(1) {
                break 'candidates;
            }
            attempts += 1;
            if i > 0 {
                tokio::time::sleep(Duration::from_millis(retry.backoff_ms << (i - 1).min(6))).await;
            }
            let span = tracing::info_span!(
                "provider_attempt",
                otel.kind = "client",
                attempt = attempts,
                deployment = %dep.id,
                provider = %dep.provider.name,
                upstream_model = %dep.upstream_model,
                error = tracing::field::Empty,
            );
            let res = async {
                match dep.provider.chat(req, &dep.upstream_model).await {
                    Ok(Upstream::Stream(s)) => peek_first(s).await.map(Upstream::Stream),
                    other => other,
                }
            }
            .instrument(span.clone())
            .await;
            match res {
                Ok(u) => {
                    st.router.breaker.record_success(&dep.id);
                    ctx.ev.attempts = attempts as u8;
                    ctx.ev.fallback = idx > 0;
                    return Ok((dep.clone(), u));
                }
                Err(e) => {
                    span.record("error", tracing::field::display(&e));
                    tracing::warn!(deployment = %dep.id, attempt = attempts, error = %e, "provider attempt failed");
                    if e.counts_against_provider() {
                        st.router.breaker.record_failure(&dep.id);
                    }
                    ctx.ev.error_code = e.code();
                    if !e.should_failover() {
                        ctx.ev.attempts = attempts as u8;
                        return Err(ApiError::upstream(e.client_status(), e.to_string()));
                    }
                    let transient = matches!(&e, ProviderError::Timeout | ProviderError::Network(_))
                        || matches!(&e, ProviderError::Http { status, .. } if *status == 429 || *status >= 500);
                    last_err = Some(e);
                    if !transient {
                        continue 'candidates;
                    }
                }
            }
        }
    }
    ctx.ev.attempts = attempts as u8;
    let e = last_err.unwrap_or(ProviderError::Network("no candidates".into()));
    // Never surface a provider's 429 as-is: clients would read it as their own rate limit.
    let status = if matches!(e, ProviderError::Timeout) {
        StatusCode::GATEWAY_TIMEOUT
    } else {
        StatusCode::BAD_GATEWAY
    };
    Err(ApiError::upstream(
        status,
        format!("all {attempts} attempt(s) failed; last error: {e}"),
    ))
}

/// Waits for the first chunk so that a stream that fails before producing anything can
/// still fail over to another provider (nothing has been sent to the client yet).
async fn peek_first(mut s: ChunkStream) -> Result<ChunkStream, ProviderError> {
    match s.next().await {
        Some(Ok(first)) => Ok(Box::pin(stream::once(async move { Ok(first) }).chain(s))),
        Some(Err(e)) => Err(e),
        None => Err(ProviderError::Protocol("stream closed before the first chunk".into())),
    }
}

fn respond_full(mut v: Value, mut finish: Finish, headers: Vec<(&'static str, String)>) -> Response {
    finish.usage = Usage::from_openai(&v);
    finish.content = v["choices"][0]["message"]["content"]
        .as_str()
        .unwrap_or_default()
        .to_string();
    finish.finish_reason = v["choices"][0]["finish_reason"].as_str().map(String::from);
    finish.completed = true;
    if finish.cache_pending.is_some() {
        finish.full_response = Some(v.clone());
    }
    // Report the name the client asked for, like OpenAI does for aliases.
    v["model"] = Value::String(finish.ev.requested_model.clone());
    let cache_status = finish.ev.cache.clone();
    drop(finish);
    let mut resp = (StatusCode::OK, Json(v)).into_response();
    apply_headers(&mut resp, headers);
    resp.headers_mut().insert(
        "x-routellm-cache",
        HeaderValue::from_str(&cache_status).unwrap_or(HeaderValue::from_static("miss")),
    );
    resp
}

fn sse_bytes(v: &Value) -> Bytes {
    Bytes::from(format!("data: {v}\n\n"))
}

fn respond_stream(
    upstream: ChunkStream,
    mut finish: Finish,
    headers: Vec<(&'static str, String)>,
    client_wants_usage: bool,
) -> Response {
    let cache_status = finish.ev.cache.clone();
    let requested = finish.ev.requested_model.clone();
    let body = async_stream::stream! {
        let mut upstream = upstream;
        let mut first = true;
        loop {
            let t = Instant::now();
            let next = upstream.next().await;
            finish.external_wait += t.elapsed();
            match next {
                Some(Ok(mut chunk)) => {
                    if first {
                        finish.ev.ttft_ms = finish.started.elapsed().as_millis() as u32;
                        first = false;
                    }
                    if let Some(u) = Usage::from_openai(&chunk) {
                        finish.usage = Some(u);
                    }
                    if let Some(c) = chunk["choices"][0]["delta"]["content"].as_str() {
                        finish.content.push_str(c);
                    }
                    if let Some(fr) = chunk["choices"][0]["finish_reason"].as_str() {
                        finish.finish_reason = Some(fr.to_string());
                    }
                    let usage_only = chunk["choices"].as_array().map(|a| a.is_empty()).unwrap_or(false);
                    if usage_only && !client_wants_usage {
                        continue;
                    }
                    chunk["model"] = Value::String(requested.clone());
                    yield Ok::<Bytes, std::convert::Infallible>(sse_bytes(&chunk));
                }
                Some(Err(e)) => {
                    // Too late to fail over: bytes already reached the client.
                    tracing::warn!(error = %e, "stream broke after first chunk");
                    finish.error = Some(e.code());
                    let err = json!({"error": {"message": e.to_string(), "type": "upstream_error", "code": "stream_interrupted"}});
                    yield Ok(sse_bytes(&err));
                    break;
                }
                None => {
                    finish.completed = true;
                    yield Ok(Bytes::from_static(b"data: [DONE]\n\n"));
                    break;
                }
            }
        }
        drop(finish);
    };
    let mut resp = Response::builder()
        .status(StatusCode::OK)
        .header("content-type", "text/event-stream")
        .header("cache-control", "no-cache")
        .header("x-accel-buffering", "no")
        .body(Body::from_stream(body))
        .unwrap();
    apply_headers(&mut resp, headers);
    resp.headers_mut().insert(
        "x-routellm-cache",
        HeaderValue::from_str(&cache_status).unwrap_or(HeaderValue::from_static("miss")),
    );
    resp
}

/// Accounting that runs when a response is finished — or abandoned, because the guard
/// also runs when the client disconnects mid-stream and the body is dropped.
struct Finish {
    st: Shared,
    principal: Principal,
    dep: Arc<Deployment>,
    est_in: u32,
    est_out: u32,
    ev: UsageEvent,
    started: Instant,
    external_wait: Duration,
    content: String,
    finish_reason: Option<String>,
    usage: Option<Usage>,
    error: Option<String>,
    completed: bool,
    span: Span,
    cache_pending: Option<Pending>,
    /// Non-streaming responses are cached as received; streams are reassembled.
    full_response: Option<Value>,
}

impl Drop for Finish {
    fn drop(&mut self) {
        let usage = self.usage.unwrap_or_else(|| Usage {
            // Provider sent no usage (e.g. stream cut short): estimate what we saw.
            prompt_tokens: self.est_in,
            completion_tokens: crate::api::estimate_tokens(&self.content),
        });
        let mut ev = std::mem::take(&mut self.ev);
        ev.prompt_tokens = usage.prompt_tokens;
        ev.completion_tokens = usage.completion_tokens;
        ev.cost_usd = self.dep.cost_usd(usage.prompt_tokens, usage.completion_tokens);
        ev.latency_ms = self.started.elapsed().as_millis() as u32;
        ev.overhead_ms = self.started.elapsed().saturating_sub(self.external_wait).as_secs_f32() * 1000.0;
        ev.http_status = 200;
        ev.status = match (&self.error, self.completed) {
            (Some(_), _) => "error".into(),
            (None, true) => "ok".into(),
            (None, false) => "client_disconnected".into(),
        };
        if let Some(code) = &self.error {
            ev.error_code = code.clone();
        } else if ev.status == "ok" {
            ev.error_code.clear();
        }
        self.span.record("gen_ai.usage.input_tokens", usage.prompt_tokens);
        self.span.record("gen_ai.usage.output_tokens", usage.completion_tokens);
        self.span.record("routellm.cache", ev.cache.as_str());

        // Only clean, complete answers are cached.
        if let (Some(cache), Some(pending)) = (&self.st.cache, self.cache_pending.take()) {
            let clean = ev.status == "ok" && self.finish_reason.as_deref() == Some("stop") && !self.content.is_empty();
            if clean {
                let response = self
                    .full_response
                    .take()
                    .unwrap_or_else(|| completion_from_stream(&self.content, &ev.requested_model, usage));
                cache.store(pending, response, &self.dep.id, ev.cost_usd);
            }
        }

        let st = self.st.clone();
        let team_id = self.principal.team.id.clone();
        let token_delta = (usage.prompt_tokens + usage.completion_tokens) as i64 - (self.est_in + self.est_out) as i64;
        let cost = ev.cost_usd;
        tokio::spawn(async move {
            if cost > 0.0 {
                if let Err(e) = st.limiter.add_spend(&team_id, cost).await {
                    tracing::error!(error = %e, "failed to record spend");
                }
            }
            if let Err(e) = st.limiter.adjust_tokens(&team_id, token_delta).await {
                tracing::warn!(error = %e, "failed to correct token bucket");
            }
            st.usage.emit(ev);
        });
    }
}

fn completion_from_stream(content: &str, model: &str, usage: Usage) -> Value {
    json!({
        "id": format!("chatcmpl-{}", uuid::Uuid::new_v4().simple()),
        "object": "chat.completion",
        "created": crate::util::unix_now(),
        "model": model,
        "choices": [{"index": 0, "message": {"role": "assistant", "content": content}, "finish_reason": "stop"}],
        "usage": usage.to_openai(),
    })
}

/// Serves a cache hit as JSON or as a synthetic SSE stream, and accounts for it.
fn respond_hit(
    st: &Shared,
    principal: &Principal,
    hit: Hit,
    req: &ChatRequest,
    ctx: &mut Ctx,
    token_delta: i64,
) -> Response {
    let mut v = hit.response;
    let id = format!("chatcmpl-cache-{}", uuid::Uuid::new_v4().simple());
    let created = crate::util::unix_now();
    v["id"] = json!(id);
    v["created"] = json!(created);
    v["model"] = json!(req.model());
    let usage = Usage::from_openai(&v).unwrap_or_default();

    let mut ev = std::mem::take(&mut ctx.ev);
    ev.cache = "hit".into();
    ev.cache_similarity = hit.similarity;
    ev.deployment = hit.deployment.clone();
    ev.status = "ok".into();
    ev.http_status = 200;
    ev.prompt_tokens = usage.prompt_tokens;
    ev.completion_tokens = usage.completion_tokens;
    ev.saved_usd = hit.saved_usd;
    ev.latency_ms = ctx.started.elapsed().as_millis() as u32;
    ev.overhead_ms = ctx.started.elapsed().saturating_sub(ctx.external_wait).as_secs_f32() * 1000.0;
    Span::current().record("routellm.cache", "hit");
    let st2 = st.clone();
    let team_id = principal.team.id.clone();
    tokio::spawn(async move {
        let _ = st2.limiter.adjust_tokens(&team_id, token_delta).await;
        st2.usage.emit(ev);
    });

    let mut resp = if req.stream() {
        let content = v["choices"][0]["message"]["content"].clone();
        let finish = v["choices"][0]["finish_reason"].clone();
        let chunk = |delta: Value, finish: Value| {
            sse_bytes(
                &json!({"id": id, "object": "chat.completion.chunk", "created": created, "model": req.model(),
                "choices": [{"index": 0, "delta": delta, "finish_reason": finish}]}),
            )
        };
        let mut parts = vec![
            chunk(json!({"role": "assistant", "content": ""}), Value::Null),
            chunk(json!({"content": content}), Value::Null),
            chunk(json!({}), finish),
        ];
        if req.wants_stream_usage() {
            parts.push(sse_bytes(
                &json!({"id": id, "object": "chat.completion.chunk", "created": created,
                "model": req.model(), "choices": [], "usage": usage.to_openai()}),
            ));
        }
        parts.push(Bytes::from_static(b"data: [DONE]\n\n"));
        Response::builder()
            .status(StatusCode::OK)
            .header("content-type", "text/event-stream")
            .header("cache-control", "no-cache")
            .body(Body::from_stream(stream::iter(
                parts.into_iter().map(Ok::<_, std::convert::Infallible>),
            )))
            .unwrap()
    } else {
        (StatusCode::OK, Json(v)).into_response()
    };
    apply_headers(
        &mut resp,
        vec![
            ("x-routellm-cache", "hit".into()),
            (
                "x-routellm-cache-match",
                if hit.exact { "exact".into() } else { "semantic".into() },
            ),
            ("x-routellm-cache-similarity", format!("{:.4}", hit.similarity)),
            ("x-routellm-deployment", hit.deployment),
            ("x-routellm-requested-model", req.model().to_string()),
        ],
    );
    resp
}
