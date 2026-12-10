//! Client for the Microsoft Presidio Analyzer REST API (`POST /analyze`).

use std::time::Duration;

use serde::Deserialize;
use serde_json::json;

use super::Span;

/// Built-in detectors run first and win overlaps.
const PRESIDIO_PRIORITY: u8 = 50;

pub struct Presidio {
    client: reqwest::Client,
    url: String,
    entities: Vec<String>,
    threshold: f64,
}

#[derive(Deserialize)]
struct Finding {
    entity_type: String,
    start: usize,
    end: usize,
    score: f64,
}

impl Presidio {
    pub fn new(base_url: &str, entities: Vec<String>, threshold: f64, timeout_ms: u64) -> anyhow::Result<Self> {
        Ok(Self {
            client: reqwest::Client::builder()
                .timeout(Duration::from_millis(timeout_ms))
                .build()?,
            url: format!("{}/analyze", base_url.trim_end_matches('/')),
            entities,
            threshold,
        })
    }

    pub async fn analyze(&self, text: &str) -> anyhow::Result<Vec<Span>> {
        if text.trim().is_empty() {
            return Ok(Vec::new());
        }
        let body = json!({
            "text": text, "language": "en",
            "entities": self.entities, "score_threshold": self.threshold,
        });
        let resp = self
            .client
            .post(&self.url)
            .json(&body)
            .send()
            .await?
            .error_for_status()?;
        let results: Vec<Finding> = resp.json().await?;
        Ok(to_byte_spans(text, results))
    }
}

/// Presidio is Python: offsets count Unicode code points, not bytes.
fn to_byte_spans(text: &str, results: Vec<Finding>) -> Vec<Span> {
    let mut byte_at: Vec<usize> = text.char_indices().map(|(b, _)| b).collect();
    byte_at.push(text.len());
    results
        .into_iter()
        .filter(|r| r.start < r.end && r.end < byte_at.len())
        .map(|r| Span {
            start: byte_at[r.start],
            end: byte_at[r.end],
            entity: r.entity_type,
            score: r.score,
            priority: PRESIDIO_PRIORITY,
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn converts_code_point_offsets_to_bytes() {
        let text = "Namaste 🙏 Priya Sharma";
        let spans = to_byte_spans(
            text,
            vec![Finding {
                entity_type: "PERSON".into(),
                start: 10,
                end: 22,
                score: 0.85,
            }],
        );
        assert_eq!(&text[spans[0].start..spans[0].end], "Priya Sharma");
    }
}
