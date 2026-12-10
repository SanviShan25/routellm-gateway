//! OpenAI-compatible adapter: mostly passthrough.

use futures::{Stream, StreamExt};
use serde_json::{json, Value};

use super::{sse::SseEvent, ProviderError};
use crate::api::ChatRequest;

pub fn build_request(req: &ChatRequest, upstream_model: &str) -> Value {
    let mut body = req.raw.clone();
    body["model"] = Value::String(upstream_model.to_string());
    if req.stream() {
        // Always ask for usage so spend can be metered; the gateway strips the extra
        // chunk if the client did not ask for it.
        body["stream_options"] = json!({"include_usage": true});
    }
    body
}

pub fn normalize_response(v: Value, _upstream_model: &str) -> Result<Value, ProviderError> {
    if v.get("choices").and_then(Value::as_array).is_none() {
        return Err(ProviderError::Protocol("response has no `choices`".into()));
    }
    Ok(v)
}

pub fn chunk_stream<S>(events: S) -> impl Stream<Item = Result<Value, ProviderError>> + Send
where
    S: Stream<Item = Result<SseEvent, ProviderError>> + Send + 'static,
{
    async_stream::stream! {
        let mut events = Box::pin(events);
        let mut done = false;
        while let Some(ev) = events.next().await {
            match ev {
                Err(e) => { yield Err(e); return; }
                Ok(ev) => {
                    if ev.data == "[DONE]" { done = true; break; }
                    match serde_json::from_str::<Value>(&ev.data) {
                        Ok(v) if v.get("error").is_some() => {
                            yield Err(ProviderError::Protocol(format!("error in stream: {}", v["error"])));
                            return;
                        }
                        Ok(v) => yield Ok(v),
                        Err(e) => { yield Err(ProviderError::Protocol(format!("bad chunk: {e}"))); return; }
                    }
                }
            }
        }
        if !done {
            yield Err(ProviderError::Protocol("stream ended without [DONE]".into()));
        }
    }
}
