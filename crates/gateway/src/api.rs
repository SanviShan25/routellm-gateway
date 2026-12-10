//! OpenAI Chat Completions request helpers.
//!
//! The request is kept as a `serde_json::Value` so that fields the gateway does not
//! understand (new OpenAI parameters, vendor extensions) pass through untouched.

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::error::ApiError;

#[derive(Debug, Clone)]
pub struct ChatRequest {
    pub raw: Value,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Usage {
    pub prompt_tokens: u32,
    pub completion_tokens: u32,
}

impl Usage {
    pub fn from_openai(v: &Value) -> Option<Usage> {
        let u = v.get("usage")?;
        Some(Usage {
            prompt_tokens: u.get("prompt_tokens")?.as_u64()? as u32,
            completion_tokens: u.get("completion_tokens").and_then(Value::as_u64).unwrap_or(0) as u32,
        })
    }
    pub fn to_openai(self) -> Value {
        serde_json::json!({
            "prompt_tokens": self.prompt_tokens,
            "completion_tokens": self.completion_tokens,
            "total_tokens": self.prompt_tokens + self.completion_tokens,
        })
    }
}

/// Rough token estimate: ~4 characters per token. Only used for admission control
/// (rate limits, budget pre-checks) and routing cost estimates; billing uses the
/// provider-reported usage.
pub fn estimate_tokens(text: &str) -> u32 {
    (text.chars().count() as u32).div_ceil(4)
}

impl ChatRequest {
    pub fn parse(body: &[u8]) -> Result<Self, ApiError> {
        let raw: Value = serde_json::from_slice(body)
            .map_err(|e| ApiError::bad_request(format!("request body is not valid JSON: {e}")))?;
        let obj = raw
            .as_object()
            .ok_or_else(|| ApiError::bad_request("request body must be a JSON object"))?;
        match obj.get("model") {
            Some(Value::String(s)) if !s.is_empty() => {}
            _ => return Err(ApiError::bad_request("`model` is required")),
        }
        match obj.get("messages") {
            Some(Value::Array(a)) if !a.is_empty() => {
                for m in a {
                    if m.get("role").and_then(Value::as_str).is_none() {
                        return Err(ApiError::bad_request("every message needs a `role`"));
                    }
                }
            }
            _ => return Err(ApiError::bad_request("`messages` must be a non-empty array")),
        }
        if let Some(n) = obj.get("n").and_then(Value::as_u64) {
            if n != 1 {
                return Err(ApiError::bad_request("only n=1 is supported by the gateway"));
            }
        }
        Ok(Self { raw })
    }

    pub fn model(&self) -> &str {
        self.raw["model"].as_str().unwrap_or_default()
    }

    pub fn stream(&self) -> bool {
        self.raw.get("stream").and_then(Value::as_bool).unwrap_or(false)
    }

    /// Whether the client asked for the usage chunk at the end of a stream.
    pub fn wants_stream_usage(&self) -> bool {
        self.raw["stream_options"]["include_usage"].as_bool().unwrap_or(false)
    }

    pub fn temperature(&self) -> Option<f64> {
        self.raw.get("temperature").and_then(Value::as_f64)
    }

    pub fn max_tokens(&self) -> Option<u32> {
        self.raw
            .get("max_completion_tokens")
            .or_else(|| self.raw.get("max_tokens"))
            .and_then(Value::as_u64)
            .map(|v| v as u32)
    }

    pub fn has_tools(&self) -> bool {
        self.raw.get("tools").map(|t| !t.is_null()).unwrap_or(false)
            || self.raw.get("functions").map(|t| !t.is_null()).unwrap_or(false)
    }

    pub fn messages(&self) -> &[Value] {
        self.raw["messages"].as_array().map(Vec::as_slice).unwrap_or(&[])
    }

    /// All text the model will read, in order.
    pub fn texts(&self) -> Vec<String> {
        let mut out = Vec::new();
        for m in self.messages() {
            match m.get("content") {
                Some(Value::String(s)) => out.push(s.clone()),
                Some(Value::Array(parts)) => {
                    for p in parts {
                        if let Some(t) = p.get("text").and_then(Value::as_str) {
                            out.push(t.to_string());
                        }
                    }
                }
                _ => {}
            }
        }
        out
    }

    /// Calls `f` on every text segment of every message, allowing in-place edits.
    pub fn for_each_text_mut(&mut self, mut f: impl FnMut(&mut String)) {
        let Some(messages) = self.raw.get_mut("messages").and_then(Value::as_array_mut) else {
            return;
        };
        for m in messages {
            match m.get_mut("content") {
                Some(Value::String(s)) => f(s),
                Some(Value::Array(parts)) => {
                    for p in parts {
                        if let Some(Value::String(t)) = p.get_mut("text") {
                            f(t);
                        }
                    }
                }
                _ => {}
            }
        }
    }

    /// Text of the last user message (what a semantic cache should compare).
    pub fn last_user_text(&self) -> Option<String> {
        let m = self
            .messages()
            .iter()
            .rev()
            .find(|m| m.get("role").and_then(Value::as_str) == Some("user"))?;
        match m.get("content")? {
            Value::String(s) => Some(s.clone()),
            Value::Array(parts) => Some(
                parts
                    .iter()
                    .filter_map(|p| p.get("text").and_then(Value::as_str))
                    .collect::<Vec<_>>()
                    .join("\n"),
            ),
            _ => None,
        }
    }

    pub fn estimate_prompt_tokens(&self) -> u32 {
        self.texts().iter().map(|t| estimate_tokens(t)).sum::<u32>() + 4 * self.messages().len() as u32
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejects_missing_fields() {
        assert!(ChatRequest::parse(b"{}").is_err());
        assert!(ChatRequest::parse(br#"{"model":"m","messages":[]}"#).is_err());
        assert!(ChatRequest::parse(br#"{"model":"m","messages":[{"content":"x"}]}"#).is_err());
        assert!(ChatRequest::parse(br#"{"model":"m","n":2,"messages":[{"role":"user","content":"x"}]}"#).is_err());
        assert!(ChatRequest::parse(b"not json").is_err());
    }

    #[test]
    fn reads_and_edits_text_in_string_and_part_content() {
        let mut r = ChatRequest::parse(
            br#"{"model":"m","stream":true,"max_tokens":7,"messages":[
                {"role":"system","content":"sys"},
                {"role":"user","content":[{"type":"text","text":"hello"},{"type":"image_url","image_url":{"url":"x"}}]}]}"#,
        )
        .unwrap();
        assert!(r.stream());
        assert_eq!(r.max_tokens(), Some(7));
        assert_eq!(r.texts(), vec!["sys", "hello"]);
        assert_eq!(r.last_user_text().unwrap(), "hello");
        r.for_each_text_mut(|t| *t = t.to_uppercase());
        assert_eq!(r.texts(), vec!["SYS", "HELLO"]);
        assert_eq!(r.raw["messages"][1]["content"][1]["image_url"]["url"], "x");
    }
}
