//! PII redaction before prompts leave the gateway.
//!
//! Built-in detectors (structured identifiers and secrets) always run; Microsoft
//! Presidio, when configured, adds NER-based entities such as PERSON and LOCATION.
//! Every distinct value gets a stable placeholder within the request (`<EMAIL_ADDRESS_1>`),
//! so the model can still tell two different people apart.

pub mod builtin;
pub mod presidio;

use std::collections::{BTreeSet, HashMap};

use crate::{api::ChatRequest, config::PiiConfig, config::PiiMode};

#[derive(Debug, Clone, PartialEq)]
pub struct Span {
    /// Byte offsets into the text.
    pub start: usize,
    pub end: usize,
    pub entity: String,
    pub score: f64,
    /// Lower wins when spans overlap (built-ins first, then Presidio).
    pub priority: u8,
}

#[derive(Debug, Default, Clone)]
pub struct Report {
    pub entities: usize,
    pub types: Vec<String>,
}

#[derive(Debug)]
pub enum PiiError {
    Blocked(Vec<String>),
    DetectorUnavailable(String),
}

pub struct PiiEngine {
    presidio: Option<presidio::Presidio>,
    fail_open: bool,
}

impl PiiEngine {
    pub fn new(cfg: &PiiConfig) -> anyhow::Result<Self> {
        let presidio = match &cfg.presidio_url {
            Some(url) => Some(presidio::Presidio::new(
                url,
                cfg.presidio_entities.clone(),
                cfg.presidio_score_threshold,
                cfg.presidio_timeout_ms,
            )?),
            None => None,
        };
        Ok(Self {
            presidio,
            fail_open: cfg.fail_open,
        })
    }

    pub fn has_presidio(&self) -> bool {
        self.presidio.is_some()
    }

    /// Detects PII in every text segment; in `redact` mode rewrites the request, in
    /// `block` mode rejects it.
    pub async fn apply(&self, mode: PiiMode, req: &mut ChatRequest) -> Result<Report, PiiError> {
        if mode == PiiMode::Off {
            return Ok(Report::default());
        }
        let texts = req.texts();
        let mut spans: Vec<Vec<Span>> = texts.iter().map(|t| builtin::detect(t)).collect();

        if let Some(p) = &self.presidio {
            let results = futures::future::join_all(texts.iter().map(|t| p.analyze(t))).await;
            for (i, r) in results.into_iter().enumerate() {
                match r {
                    Ok(found) => spans[i].extend(found),
                    Err(e) if self.fail_open => {
                        tracing::warn!(error = %e, "presidio unavailable; built-in detectors only");
                        break;
                    }
                    Err(e) => return Err(PiiError::DetectorUnavailable(e.to_string())),
                }
            }
        }

        let spans: Vec<Vec<Span>> = spans.into_iter().map(resolve_overlaps).collect();
        let total: usize = spans.iter().map(Vec::len).sum();
        let types: Vec<String> = spans
            .iter()
            .flatten()
            .map(|s| s.entity.clone())
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect();
        if total == 0 {
            return Ok(Report::default());
        }
        if mode == PiiMode::Block {
            return Err(PiiError::Blocked(types));
        }

        // Placeholders are numbered per entity type, consistently across the request.
        let mut labels: HashMap<(String, String), String> = HashMap::new();
        let mut counters: HashMap<String, usize> = HashMap::new();
        let mut rewritten: Vec<String> = Vec::with_capacity(texts.len());
        for (text, spans) in texts.iter().zip(&spans) {
            let mut out = String::with_capacity(text.len());
            let mut last = 0;
            for s in spans {
                let value = text[s.start..s.end].to_string();
                let label = labels
                    .entry((s.entity.clone(), value))
                    .or_insert_with(|| {
                        let n = counters.entry(s.entity.clone()).or_insert(0);
                        *n += 1;
                        format!("<{}_{}>", s.entity, n)
                    })
                    .clone();
                out.push_str(&text[last..s.start]);
                out.push_str(&label);
                last = s.end;
            }
            out.push_str(&text[last..]);
            rewritten.push(out);
        }
        let mut i = 0;
        req.for_each_text_mut(|t| {
            if let Some(r) = rewritten.get(i) {
                *t = r.clone();
            }
            i += 1;
        });
        Ok(Report { entities: total, types })
    }
}

/// Keeps a non-overlapping set: earlier start first; on overlap the higher-priority
/// (then longer) span wins.
fn resolve_overlaps(mut spans: Vec<Span>) -> Vec<Span> {
    spans.sort_by(|a, b| {
        a.start
            .cmp(&b.start)
            .then(a.priority.cmp(&b.priority))
            .then((b.end - b.start).cmp(&(a.end - a.start)))
    });
    let mut out: Vec<Span> = Vec::new();
    for s in spans {
        match out.last_mut() {
            Some(prev) if s.start < prev.end => {
                let s_better = s.priority < prev.priority
                    || (s.priority == prev.priority && s.end - s.start > prev.end - prev.start);
                if s_better {
                    *prev = s;
                }
            }
            _ => out.push(s),
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn req(v: serde_json::Value) -> ChatRequest {
        ChatRequest::parse(v.to_string().as_bytes()).unwrap()
    }

    #[tokio::test]
    async fn redacts_consistently_across_messages() {
        let engine = PiiEngine::new(&PiiConfig::default()).unwrap();
        let mut r = req(json!({"model": "m", "messages": [
            {"role": "system", "content": "Support bot. Escalate to ops@acme.io."},
            {"role": "user", "content": [{"type": "text", "text": "I am a@b.com, card 4111111111111111. CC ops@acme.io"}]}
        ]}));
        let rep = engine.apply(PiiMode::Redact, &mut r).await.unwrap();
        assert_eq!(rep.entities, 4);
        assert_eq!(rep.types, vec!["CREDIT_CARD", "EMAIL_ADDRESS"]);
        let t = r.texts();
        assert_eq!(t[0], "Support bot. Escalate to <EMAIL_ADDRESS_1>.");
        assert_eq!(
            t[1],
            "I am <EMAIL_ADDRESS_2>, card <CREDIT_CARD_1>. CC <EMAIL_ADDRESS_1>"
        );
    }

    #[tokio::test]
    async fn block_and_off_modes() {
        let engine = PiiEngine::new(&PiiConfig::default()).unwrap();
        let mut r = req(json!({"model": "m", "messages": [{"role": "user", "content": "ssn 123-45-6789"}]}));
        match engine.apply(PiiMode::Block, &mut r).await {
            Err(PiiError::Blocked(t)) => assert_eq!(t, vec!["US_SSN"]),
            other => panic!("{other:?}"),
        }
        engine.apply(PiiMode::Off, &mut r).await.unwrap();
        assert_eq!(r.texts()[0], "ssn 123-45-6789");
    }

    #[test]
    fn overlap_resolution_prefers_priority_then_length() {
        let s = |start, end, p| Span {
            start,
            end,
            entity: format!("E{p}"),
            score: 1.0,
            priority: p,
        };
        let out = resolve_overlaps(vec![s(0, 10, 5), s(2, 6, 1), s(12, 14, 3)]);
        assert_eq!(out, vec![s(2, 6, 1), s(12, 14, 3)]);
    }
}
