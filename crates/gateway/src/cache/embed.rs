//! Text embedders for the semantic cache.

use std::time::Duration;

use anyhow::Context;
use async_trait::async_trait;
use serde_json::{json, Value};

use crate::config::EmbedderConfig;

#[async_trait]
pub trait Embedder: Send + Sync {
    fn name(&self) -> String;
    /// Returns an L2-normalised vector.
    async fn embed(&self, text: &str) -> anyhow::Result<Vec<f32>>;
}

pub fn build(cfg: &EmbedderConfig) -> anyhow::Result<Box<dyn Embedder>> {
    Ok(match cfg {
        EmbedderConfig::Hash { dims } => Box::new(HashEmbedder::new(*dims)),
        EmbedderConfig::Openai {
            base_url,
            model,
            api_key,
            timeout_ms,
        } => Box::new(OpenAiEmbedder {
            client: reqwest::Client::builder()
                .timeout(Duration::from_millis(*timeout_ms))
                .build()?,
            url: format!("{}/embeddings", base_url.trim_end_matches('/')),
            model: model.clone(),
            api_key: api_key.clone(),
        }),
    })
}

pub fn normalize(v: &mut [f32]) {
    let norm = v.iter().map(|x| x * x).sum::<f32>().sqrt();
    if norm > 0.0 {
        v.iter_mut().for_each(|x| *x /= norm);
    }
}

/// Words that change how a question is phrased, not what it asks.
const FILLER: &[&str] = &[
    "a", "an", "the", "please", "kindly", "could", "would", "can", "you", "me", "i", "we", "us", "my", "our", "tell",
    "show", "give", "get", "want", "need", "know", "like", "to", "of", "for", "hey", "hi", "hello", "just", "quickly",
    "is", "are", "was", "were", "be", "do", "does", "list", "find", "what", "whats", "which", "that", "s",
];

/// Feature-hashing embedder (no model, no network). Captures lexical similarity:
/// case, punctuation, word order, filler words, plurals and small typos. It does NOT
/// understand synonyms ("revenue" vs "sales"); use the `openai` embedder for that.
pub struct HashEmbedder {
    dims: usize,
}

impl HashEmbedder {
    pub fn new(dims: usize) -> Self {
        Self { dims: dims.max(16) }
    }

    fn add(&self, v: &mut [f32], feature: &str, weight: f32) {
        // FNV-1a 64; the top bit picks the sign so collisions cancel out on average.
        let h = feature
            .bytes()
            .fold(0xcbf29ce484222325u64, |h, b| (h ^ b as u64).wrapping_mul(0x100000001b3));
        let idx = (h % self.dims as u64) as usize;
        v[idx] += if h >> 63 == 1 { weight } else { -weight };
    }

    pub fn embed_sync(&self, text: &str) -> Vec<f32> {
        let mut v = vec![0f32; self.dims];
        for word in tokens(text) {
            self.add(&mut v, &format!("w:{word}"), 1.0);
            let padded: Vec<char> = format!("^{word}$").chars().collect();
            for tri in padded.windows(3) {
                self.add(&mut v, &format!("c:{}", tri.iter().collect::<String>()), 0.25);
            }
        }
        normalize(&mut v);
        v
    }
}

/// Lowercased words with fillers removed and naive plural stemming.
pub fn tokens(text: &str) -> Vec<String> {
    text.to_lowercase()
        .replace("'s", "")
        .replace('\'', "")
        .split(|c: char| !c.is_alphanumeric())
        .filter(|w| !w.is_empty() && !FILLER.contains(w))
        .map(|w| {
            if w.len() > 4 && w.ends_with("ies") {
                format!("{}y", &w[..w.len() - 3])
            } else if w.len() > 3 && w.ends_with('s') && !w.ends_with("ss") && !w.chars().all(|c| c.is_ascii_digit()) {
                w[..w.len() - 1].to_string()
            } else {
                w.to_string()
            }
        })
        .collect()
}

#[async_trait]
impl Embedder for HashEmbedder {
    fn name(&self) -> String {
        format!("hash-{}", self.dims)
    }
    async fn embed(&self, text: &str) -> anyhow::Result<Vec<f32>> {
        Ok(self.embed_sync(text))
    }
}

/// Any OpenAI-compatible `/embeddings` endpoint.
pub struct OpenAiEmbedder {
    client: reqwest::Client,
    url: String,
    model: String,
    api_key: String,
}

#[async_trait]
impl Embedder for OpenAiEmbedder {
    fn name(&self) -> String {
        self.model.clone()
    }
    async fn embed(&self, text: &str) -> anyhow::Result<Vec<f32>> {
        let mut req = self
            .client
            .post(&self.url)
            .json(&json!({"model": self.model, "input": text}));
        if !self.api_key.is_empty() {
            req = req.bearer_auth(&self.api_key);
        }
        let resp = req.send().await?.error_for_status()?;
        let v: Value = resp.json().await?;
        let arr = v["data"][0]["embedding"]
            .as_array()
            .context("embedding response has no data[0].embedding")?;
        let mut out: Vec<f32> = arr.iter().filter_map(Value::as_f64).map(|x| x as f32).collect();
        anyhow::ensure!(!out.is_empty(), "empty embedding");
        normalize(&mut out);
        Ok(out)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cos(a: &[f32], b: &[f32]) -> f32 {
        a.iter().zip(b).map(|(x, y)| x * y).sum()
    }

    #[test]
    fn rephrasings_are_close_and_different_questions_are_not() {
        let e = HashEmbedder::new(512);
        let q = e.embed_sync("What are the top customers by revenue?");
        assert!(cos(&q, &e.embed_sync("top customers by revenue")) > 0.99);
        assert!(cos(&q, &e.embed_sync("Can you please show me the TOP customers by revenue")) > 0.99);
        assert!(cos(&q, &e.embed_sync("top customer by revenue")) > 0.99);
        // A typo keeps it related but below the default 0.9 threshold (by design: a
        // misspelling can also be a different word).
        let typo = cos(&q, &e.embed_sync("top custmers by revenue"));
        assert!(typo > 0.5 && typo < 0.9, "{typo}");
        assert!(cos(&q, &e.embed_sync("How many orders shipped late last week?")) < 0.3);
    }

    #[test]
    fn tokens_strip_fillers_and_plurals() {
        assert_eq!(
            tokens("Could you show me the companies' sales?"),
            vec!["company", "sale"]
        );
        assert_eq!(tokens("orders in 2024, class"), vec!["order", "in", "2024", "class"]);
    }
}
