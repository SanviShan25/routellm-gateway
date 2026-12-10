//! Anthropic Messages API adapter: translates OpenAI requests to Anthropic and
//! Anthropic responses / stream events back to OpenAI.

use futures::{Stream, StreamExt};
use serde_json::{json, Map, Value};

use super::{sse::SseEvent, ProviderError};
use crate::api::ChatRequest;

pub const API_VERSION: &str = "2023-06-01";
const DEFAULT_MAX_TOKENS: u64 = 1024;

fn text_of(content: &Value) -> String {
    match content {
        Value::String(s) => s.clone(),
        Value::Array(parts) => parts
            .iter()
            .filter_map(|p| p.get("text").and_then(Value::as_str))
            .collect::<Vec<_>>()
            .join("\n"),
        _ => String::new(),
    }
}

fn convert_part(p: &Value) -> Result<Value, ProviderError> {
    match p.get("type").and_then(Value::as_str) {
        Some("text") => Ok(json!({"type": "text", "text": p["text"].as_str().unwrap_or_default()})),
        Some("image_url") => {
            let url = p["image_url"]["url"].as_str().unwrap_or_default();
            if let Some(rest) = url.strip_prefix("data:") {
                // data:<media_type>;base64,<data>
                let (meta, data) = rest
                    .split_once(',')
                    .ok_or_else(|| ProviderError::Unsupported("malformed data URL".into()))?;
                let media_type = meta.trim_end_matches(";base64");
                Ok(json!({"type": "image", "source": {"type": "base64", "media_type": media_type, "data": data}}))
            } else {
                Ok(json!({"type": "image", "source": {"type": "url", "url": url}}))
            }
        }
        other => Err(ProviderError::Unsupported(format!("content part type {other:?}"))),
    }
}

/// OpenAI chat request -> Anthropic Messages request.
pub fn build_request(req: &ChatRequest, upstream_model: &str) -> Result<Value, ProviderError> {
    if req.has_tools() {
        return Err(ProviderError::Unsupported(
            "tool calling is not translated for Anthropic yet".into(),
        ));
    }
    let mut system: Vec<String> = Vec::new();
    let mut messages: Vec<Value> = Vec::new();
    for m in req.messages() {
        let role = m["role"].as_str().unwrap_or_default();
        match role {
            "system" | "developer" => system.push(text_of(&m["content"])),
            "user" | "assistant" => {
                let content = match &m["content"] {
                    Value::String(s) => Value::String(s.clone()),
                    Value::Array(parts) => Value::Array(parts.iter().map(convert_part).collect::<Result<_, _>>()?),
                    Value::Null => Value::String(String::new()),
                    other => return Err(ProviderError::Unsupported(format!("content {other}"))),
                };
                messages.push(json!({"role": role, "content": content}));
            }
            other => return Err(ProviderError::Unsupported(format!("message role {other}"))),
        }
    }

    let mut body = Map::new();
    body.insert("model".into(), json!(upstream_model));
    body.insert("messages".into(), Value::Array(messages));
    body.insert(
        "max_tokens".into(),
        json!(req.max_tokens().map(u64::from).unwrap_or(DEFAULT_MAX_TOKENS)),
    );
    if !system.is_empty() {
        body.insert("system".into(), json!(system.join("\n\n")));
    }
    if let Some(t) = req.temperature() {
        // OpenAI accepts 0..2, Anthropic 0..1.
        body.insert("temperature".into(), json!(t.clamp(0.0, 1.0)));
    }
    if let Some(p) = req.raw.get("top_p").filter(|v| !v.is_null()) {
        body.insert("top_p".into(), p.clone());
    }
    match req.raw.get("stop") {
        Some(Value::String(s)) => {
            body.insert("stop_sequences".into(), json!([s]));
        }
        Some(Value::Array(a)) => {
            body.insert("stop_sequences".into(), Value::Array(a.clone()));
        }
        _ => {}
    }
    if let Some(u) = req.raw.get("user").and_then(Value::as_str) {
        body.insert("metadata".into(), json!({"user_id": u}));
    }
    if req.stream() {
        body.insert("stream".into(), json!(true));
    }
    Ok(Value::Object(body))
}

pub fn map_stop_reason(r: Option<&str>) -> Value {
    match r {
        Some("end_turn") | Some("stop_sequence") | Some("pause_turn") => json!("stop"),
        Some("max_tokens") => json!("length"),
        Some("tool_use") => json!("tool_calls"),
        Some("refusal") => json!("content_filter"),
        Some(_) => json!("stop"),
        None => Value::Null,
    }
}

fn input_tokens(usage: &Value) -> u64 {
    ["input_tokens", "cache_creation_input_tokens", "cache_read_input_tokens"]
        .iter()
        .filter_map(|k| usage.get(*k).and_then(Value::as_u64))
        .sum()
}

/// Anthropic Messages response -> OpenAI chat.completion.
pub fn to_openai_response(v: &Value) -> Result<Value, ProviderError> {
    let content = v
        .get("content")
        .and_then(Value::as_array)
        .ok_or_else(|| ProviderError::Protocol("anthropic response has no content".into()))?;
    let text: String = content
        .iter()
        .filter(|b| b["type"] == "text")
        .filter_map(|b| b["text"].as_str())
        .collect::<Vec<_>>()
        .join("");
    let prompt = input_tokens(&v["usage"]);
    let completion = v["usage"]["output_tokens"].as_u64().unwrap_or(0);
    Ok(json!({
        "id": v["id"].as_str().map(|id| format!("chatcmpl-{id}")).unwrap_or_else(|| "chatcmpl-anthropic".into()),
        "object": "chat.completion",
        "created": crate::util::unix_now(),
        "model": v["model"],
        "choices": [{
            "index": 0,
            "message": {"role": "assistant", "content": text},
            "finish_reason": map_stop_reason(v["stop_reason"].as_str()),
        }],
        "usage": {"prompt_tokens": prompt, "completion_tokens": completion, "total_tokens": prompt + completion},
    }))
}

/// Anthropic stream events -> OpenAI chunks. Ends with a usage-only chunk.
pub fn chunk_stream<S>(events: S) -> impl Stream<Item = Result<Value, ProviderError>> + Send
where
    S: Stream<Item = Result<SseEvent, ProviderError>> + Send + 'static,
{
    async_stream::stream! {
        let mut events = Box::pin(events);
        let mut id = String::from("chatcmpl-anthropic");
        let mut model = Value::Null;
        let created = crate::util::unix_now();
        let mut prompt_tokens = 0u64;
        let mut completion_tokens = 0u64;
        let mut finished = false;
        let chunk = |id: &str, model: &Value, delta: Value, finish: Value| json!({
            "id": id, "object": "chat.completion.chunk", "created": created, "model": model,
            "choices": [{"index": 0, "delta": delta, "finish_reason": finish}],
        });
        while let Some(ev) = events.next().await {
            let ev = match ev { Ok(ev) => ev, Err(e) => { yield Err(e); return; } };
            let v: Value = match serde_json::from_str(&ev.data) {
                Ok(v) => v,
                Err(e) => { yield Err(ProviderError::Protocol(format!("bad event: {e}"))); return; }
            };
            match v["type"].as_str().unwrap_or_default() {
                "message_start" => {
                    let m = &v["message"];
                    if let Some(mid) = m["id"].as_str() { id = format!("chatcmpl-{mid}"); }
                    model = m["model"].clone();
                    prompt_tokens = input_tokens(&m["usage"]);
                    completion_tokens = m["usage"]["output_tokens"].as_u64().unwrap_or(0);
                    yield Ok(chunk(&id, &model, json!({"role": "assistant", "content": ""}), Value::Null));
                }
                "content_block_delta" => {
                    if v["delta"]["type"] == "text_delta" {
                        let t = v["delta"]["text"].as_str().unwrap_or_default();
                        yield Ok(chunk(&id, &model, json!({"content": t}), Value::Null));
                    }
                }
                "message_delta" => {
                    if let Some(o) = v["usage"]["output_tokens"].as_u64() { completion_tokens = o; }
                    let fr = map_stop_reason(v["delta"]["stop_reason"].as_str());
                    if !fr.is_null() {
                        yield Ok(chunk(&id, &model, json!({}), fr));
                    }
                }
                "message_stop" => {
                    finished = true;
                    yield Ok(json!({
                        "id": id, "object": "chat.completion.chunk", "created": created, "model": model,
                        "choices": [],
                        "usage": {"prompt_tokens": prompt_tokens, "completion_tokens": completion_tokens,
                                  "total_tokens": prompt_tokens + completion_tokens},
                    }));
                    break;
                }
                "error" => {
                    yield Err(ProviderError::Protocol(format!("error in stream: {}", v["error"])));
                    return;
                }
                _ => {} // ping, content_block_start/stop
            }
        }
        if !finished {
            yield Err(ProviderError::Protocol("stream ended without message_stop".into()));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn req(v: Value) -> ChatRequest {
        ChatRequest::parse(v.to_string().as_bytes()).unwrap()
    }

    #[test]
    fn translates_request() {
        let r = req(json!({
            "model": "claude", "temperature": 1.5, "stop": "END", "max_tokens": 50, "user": "u1",
            "messages": [
                {"role": "system", "content": "be brief"},
                {"role": "user", "content": [{"type": "text", "text": "hi"},
                    {"type": "image_url", "image_url": {"url": "data:image/png;base64,AAAA"}}]},
                {"role": "assistant", "content": "hello"},
                {"role": "user", "content": "again"}
            ]
        }));
        let b = build_request(&r, "claude-3-5-haiku").unwrap();
        assert_eq!(b["model"], "claude-3-5-haiku");
        assert_eq!(b["system"], "be brief");
        assert_eq!(b["max_tokens"], 50);
        assert_eq!(b["temperature"], 1.0);
        assert_eq!(b["stop_sequences"], json!(["END"]));
        assert_eq!(b["metadata"]["user_id"], "u1");
        assert_eq!(b["messages"].as_array().unwrap().len(), 3);
        assert_eq!(b["messages"][0]["content"][1]["source"]["media_type"], "image/png");
        assert!(b.get("stream").is_none());
    }

    #[test]
    fn defaults_max_tokens_and_rejects_tools() {
        let b = build_request(
            &req(json!({"model": "c", "messages": [{"role": "user", "content": "x"}]})),
            "c",
        )
        .unwrap();
        assert_eq!(b["max_tokens"], DEFAULT_MAX_TOKENS);
        let t = req(json!({"model": "c", "tools": [{}], "messages": [{"role": "user", "content": "x"}]}));
        assert!(matches!(build_request(&t, "c"), Err(ProviderError::Unsupported(_))));
    }

    #[test]
    fn translates_response() {
        let v = json!({"id": "msg_1", "model": "claude", "content": [{"type": "text", "text": "a"}, {"type": "text", "text": "b"}],
            "stop_reason": "max_tokens", "usage": {"input_tokens": 10, "cache_read_input_tokens": 5, "output_tokens": 3}});
        let o = to_openai_response(&v).unwrap();
        assert_eq!(o["choices"][0]["message"]["content"], "ab");
        assert_eq!(o["choices"][0]["finish_reason"], "length");
        assert_eq!(o["usage"]["prompt_tokens"], 15);
        assert_eq!(o["usage"]["total_tokens"], 18);
    }

    #[tokio::test]
    async fn translates_stream() {
        let evs = vec![
            json!({"type": "message_start", "message": {"id": "m1", "model": "c", "usage": {"input_tokens": 7, "output_tokens": 1}}}),
            json!({"type": "content_block_start", "index": 0, "content_block": {"type": "text", "text": ""}}),
            json!({"type": "content_block_delta", "index": 0, "delta": {"type": "text_delta", "text": "Hel"}}),
            json!({"type": "content_block_delta", "index": 0, "delta": {"type": "text_delta", "text": "lo"}}),
            json!({"type": "message_delta", "delta": {"stop_reason": "end_turn"}, "usage": {"output_tokens": 2}}),
            json!({"type": "message_stop"}),
        ];
        let s = futures::stream::iter(evs.into_iter().map(|v| {
            Ok(SseEvent {
                event: None,
                data: v.to_string(),
            })
        }));
        let out: Vec<Value> = chunk_stream(s).map(|r| r.unwrap()).collect().await;
        let text: String = out
            .iter()
            .filter_map(|c| c["choices"][0]["delta"]["content"].as_str())
            .collect();
        assert_eq!(text, "Hello");
        assert_eq!(out[0]["id"], "chatcmpl-m1");
        assert_eq!(out[out.len() - 2]["choices"][0]["finish_reason"], "stop");
        assert_eq!(out.last().unwrap()["usage"]["total_tokens"], 9);
    }

    #[tokio::test]
    async fn truncated_stream_is_an_error() {
        let evs = vec![json!({"type": "message_start", "message": {"id": "m1", "model": "c", "usage": {}}})];
        let s = futures::stream::iter(evs.into_iter().map(|v| {
            Ok(SseEvent {
                event: None,
                data: v.to_string(),
            })
        }));
        let out: Vec<_> = chunk_stream(s).collect().await;
        assert!(out.last().unwrap().is_err());
    }
}
