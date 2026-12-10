//! RouteLLM Gateway benchmark.
//!
//! 1. Added latency: the same requests, same concurrency, sent (a) straight to the
//!    provider and (b) through the gateway. Added latency at a percentile is the
//!    difference between the two latency distributions at that percentile.
//! 2. Cache: replays a labelled workload (bench/workload.jsonl) with Zipf-distributed
//!    question popularity and reports hit rate, false-hit rate and the best possible
//!    hit rate for that sequence.

use std::{
    collections::{HashMap, HashSet},
    time::{Duration, Instant},
};

use anyhow::Context;
use clap::Parser;
use futures::{stream, StreamExt};
use hdrhistogram::Histogram;
use serde::Deserialize;
use serde_json::{json, Value};

#[derive(Parser, Debug)]
#[command(about = "Measure gateway overhead and semantic-cache effectiveness")]
struct Args {
    /// Gateway base URL.
    #[arg(long, default_value = "http://127.0.0.1:8080")]
    gateway: String,
    /// Provider base URL hit directly (the mock), without `/v1`.
    #[arg(long, default_value = "http://127.0.0.1:9000")]
    direct: String,
    /// Gateway API key.
    #[arg(long, default_value = "rlg-bench")]
    key: String,
    /// Gateway model for the latency test (should map to the same provider as --direct).
    #[arg(long, default_value = "bench-direct")]
    model: String,
    /// Model (route) for the cache replay.
    #[arg(long, default_value = "auto")]
    cache_model: String,
    #[arg(long, default_value_t = 5000)]
    requests: usize,
    #[arg(long, default_value_t = 32)]
    concurrency: usize,
    #[arg(long, default_value_t = 500)]
    warmup: usize,
    #[arg(long, default_value = "bench/workload.jsonl")]
    workload: String,
    #[arg(long, default_value_t = 2000)]
    cache_requests: usize,
    /// Zipf exponent for question popularity.
    #[arg(long, default_value_t = 1.1)]
    zipf: f64,
    #[arg(long)]
    skip_latency: bool,
    #[arg(long)]
    skip_cache: bool,
    /// Write the JSON report here.
    #[arg(long)]
    out: Option<String>,
}

#[derive(Deserialize, Clone)]
struct Phrase {
    q: String,
    intent: String,
    kind: String,
}

fn body(model: &str, q: &str, system: &str) -> Value {
    json!({"model": model, "max_tokens": 64, "messages": [
        {"role": "system", "content": system},
        {"role": "user", "content": q}]})
}

async fn timed_run(
    client: &reqwest::Client,
    url: &str,
    key: Option<&str>,
    model: &str,
    n: usize,
    offset: usize,
    c: usize,
) -> anyhow::Result<(Histogram<u64>, usize)> {
    let mut hist = Histogram::<u64>::new_with_bounds(1, 60_000_000, 3)?;
    let mut errors = 0;
    let results: Vec<Result<u64, String>> = stream::iter(0..n)
        .map(|i| {
            let client = client.clone();
            let url = url.to_string();
            let key = key.map(String::from);
            // Unique questions: every gateway request is a cache miss and pays the full
            // pipeline (limits, PII scan, embedding, index search, async cache write).
            let b = body(
                model,
                &format!("bench question {} about quarterly revenue by region", offset + i),
                "You are a SQL analyst.",
            );
            async move {
                let t = Instant::now();
                let mut req = client.post(&url).json(&b);
                if let Some(k) = key {
                    req = req.bearer_auth(k);
                }
                let r = req.send().await.map_err(|e| e.to_string())?;
                let ok = r.status().is_success();
                let status = r.status();
                let _ = r.bytes().await.map_err(|e| e.to_string())?;
                if !ok {
                    return Err(format!("HTTP {status}"));
                }
                Ok(t.elapsed().as_micros() as u64)
            }
        })
        .buffer_unordered(c)
        .collect()
        .await;
    for r in results {
        match r {
            Ok(us) => hist.record(us.max(1))?,
            Err(e) => {
                errors += 1;
                if errors <= 3 {
                    eprintln!("request failed: {e}");
                }
            }
        }
    }
    Ok((hist, errors))
}

fn pct(h: &Histogram<u64>, p: f64) -> f64 {
    h.value_at_quantile(p) as f64 / 1000.0
}

async fn latency(args: &Args, client: &reqwest::Client) -> anyhow::Result<Value> {
    let direct = format!("{}/v1/chat/completions", args.direct.trim_end_matches('/'));
    let gw = format!("{}/v1/chat/completions", args.gateway.trim_end_matches('/'));
    eprintln!("warming up ({} requests each)...", args.warmup);
    timed_run(client, &direct, None, &args.model, args.warmup, 0, args.concurrency).await?;
    timed_run(
        client,
        &gw,
        Some(&args.key),
        &args.model,
        args.warmup,
        10_000_000,
        args.concurrency,
    )
    .await?;

    eprintln!(
        "direct:  {} requests at concurrency {}",
        args.requests, args.concurrency
    );
    let t = Instant::now();
    let (d, de) = timed_run(client, &direct, None, &args.model, args.requests, 0, args.concurrency).await?;
    let d_rps = args.requests as f64 / t.elapsed().as_secs_f64();
    eprintln!(
        "gateway: {} requests at concurrency {}",
        args.requests, args.concurrency
    );
    let t = Instant::now();
    let (g, ge) = timed_run(
        client,
        &gw,
        Some(&args.key),
        &args.model,
        args.requests,
        20_000_000,
        args.concurrency,
    )
    .await?;
    let g_rps = args.requests as f64 / t.elapsed().as_secs_f64();

    let mut rows = Vec::new();
    println!("\n| percentile | direct (ms) | via gateway (ms) | added (ms) |\n|---|---|---|---|");
    for (name, p) in [("p50", 0.50), ("p90", 0.90), ("p99", 0.99), ("p99.9", 0.999)] {
        let (a, b) = (pct(&d, p), pct(&g, p));
        println!("| {name} | {a:.2} | {b:.2} | {:.2} |", b - a);
        rows.push(json!({"percentile": name, "direct_ms": a, "gateway_ms": b, "added_ms": b - a}));
    }
    println!("\nthroughput: direct {d_rps:.0} req/s, via gateway {g_rps:.0} req/s; errors: direct {de}, gateway {ge}");
    Ok(json!({
        "requests": args.requests, "concurrency": args.concurrency,
        "percentiles": rows,
        "p99_added_ms": pct(&g, 0.99) - pct(&d, 0.99),
        "throughput_rps": {"direct": d_rps, "gateway": g_rps},
        "errors": {"direct": de, "gateway": ge},
    }))
}

/// Deterministic xorshift so runs are reproducible without a rand dependency.
struct Rng(u64);
impl Rng {
    fn next_f64(&mut self) -> f64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 >> 11) as f64 / (1u64 << 53) as f64
    }
    fn below(&mut self, n: usize) -> usize {
        (self.next_f64() * n as f64) as usize % n
    }
}

async fn cache(args: &Args, client: &reqwest::Client) -> anyhow::Result<Value> {
    let text = std::fs::read_to_string(&args.workload).with_context(|| format!("reading {}", args.workload))?;
    let phrases: Vec<Phrase> = text
        .lines()
        .filter(|l| !l.trim().is_empty())
        .map(serde_json::from_str)
        .collect::<Result<_, _>>()?;
    let mut by_intent: HashMap<String, Vec<Phrase>> = HashMap::new();
    for p in &phrases {
        by_intent.entry(p.intent.clone()).or_default().push(p.clone());
    }
    let mut intents: Vec<String> = by_intent.keys().cloned().collect();
    intents.sort();
    let prefix_to_intent: HashMap<String, String> = phrases
        .iter()
        .map(|p| (p.q.chars().take(80).collect(), p.intent.clone()))
        .collect();

    // Zipf weights over a shuffled intent order.
    let mut rng = Rng(0x9E3779B97F4A7C15);
    for i in (1..intents.len()).rev() {
        intents.swap(i, rng.below(i + 1));
    }
    let weights: Vec<f64> = (1..=intents.len()).map(|r| 1.0 / (r as f64).powf(args.zipf)).collect();
    let total: f64 = weights.iter().sum();

    // A fresh system prompt gives this run its own cache namespace.
    let system = format!(
        "You are a SQL analyst. Benchmark run {}.",
        std::process::id() as u64 * 1_000_003 + Instant::now().elapsed().as_nanos() as u64
    );
    let url = format!("{}/v1/chat/completions", args.gateway.trim_end_matches('/'));
    let (mut hits, mut exact, mut semantic, mut false_hits, mut errors) = (0usize, 0usize, 0usize, 0usize, 0usize);
    let mut by_kind: HashMap<String, (usize, usize)> = HashMap::new();
    let mut seen_intents: HashSet<String> = HashSet::new();
    let mut seen_phrasings: HashSet<String> = HashSet::new();
    // First time this exact wording is sent, for an intent that was already answered:
    // only a semantic match can hit. This is the honest measure of the embedder.
    let mut novel: HashMap<String, (usize, usize)> = HashMap::new();
    let mut ideal_hits = 0usize;
    eprintln!(
        "cache replay: {} requests over {} intents ({} phrasings)",
        args.cache_requests,
        intents.len(),
        phrases.len()
    );
    for _ in 0..args.cache_requests {
        let mut x = rng.next_f64() * total;
        let mut idx = 0;
        while idx + 1 < weights.len() && x > weights[idx] {
            x -= weights[idx];
            idx += 1;
        }
        let intent = &intents[idx];
        let options = &by_intent[intent];
        let p = &options[rng.below(options.len())];
        let normalized = p.q.split_whitespace().collect::<Vec<_>>().join(" ").to_lowercase();
        let intent_seen = !seen_intents.insert(intent.clone());
        let is_novel = intent_seen && seen_phrasings.insert(normalized.clone());
        seen_phrasings.insert(normalized);
        if intent_seen {
            ideal_hits += 1;
        }
        let r = client
            .post(&url)
            .bearer_auth(&args.key)
            .json(&body(&args.cache_model, &p.q, &system))
            .send()
            .await?;
        if !r.status().is_success() {
            errors += 1;
            continue;
        }
        let h = r.headers().clone();
        let v: Value = r.json().await?;
        let k = by_kind.entry(p.kind.clone()).or_default();
        k.0 += 1;
        if is_novel {
            novel.entry(p.kind.clone()).or_default().0 += 1;
        }
        if h.get("x-routellm-cache").map(|v| v == "hit").unwrap_or(false) {
            hits += 1;
            k.1 += 1;
            if is_novel {
                novel.entry(p.kind.clone()).or_default().1 += 1;
            }
            if h.get("x-routellm-cache-match").map(|v| v == "exact").unwrap_or(false) {
                exact += 1;
            } else {
                semantic += 1;
            }
            // The mock echoes the original question: which intent was this answer for?
            let content = v["choices"][0]["message"]["content"].as_str().unwrap_or_default();
            let echoed = content
                .split_once("you asked \"")
                .map(|(_, r)| r.trim_end_matches("\"."))
                .unwrap_or_default();
            if prefix_to_intent.get(echoed) != Some(intent) {
                false_hits += 1;
                eprintln!("FALSE HIT: asked {:?}, got answer for {:?}", p.q, echoed);
            }
        }
        tokio::time::sleep(Duration::from_millis(2)).await; // let the async cache write land
    }
    let n = (args.cache_requests - errors).max(1) as f64;
    println!("\n| metric | value |\n|---|---|");
    println!("| requests | {} |", args.cache_requests);
    println!("| cache hit rate | {:.1}% |", 100.0 * hits as f64 / n);
    println!("| - exact-match hits | {:.1}% |", 100.0 * exact as f64 / n);
    println!("| - semantic hits | {:.1}% |", 100.0 * semantic as f64 / n);
    println!(
        "| false hits (wrong answer served) | {} ({:.2}% of hits) |",
        false_hits,
        100.0 * false_hits as f64 / hits.max(1) as f64
    );
    println!(
        "| best possible hit rate for this sequence | {:.1}% |",
        100.0 * ideal_hits as f64 / n
    );
    let mut kinds: Vec<_> = by_kind.iter().collect();
    kinds.sort();
    let mut novel_rows: Vec<_> = novel.iter().collect();
    novel_rows.sort();
    for (kind, (total, hit)) in &novel_rows {
        println!(
            "| first-seen {kind} rephrasings of an answered question that hit | {:.1}% ({hit}/{total}) |",
            100.0 * *hit as f64 / (*total).max(1) as f64
        );
    }
    Ok(json!({
        "requests": args.cache_requests, "errors": errors,
        "hit_rate": hits as f64 / n, "exact_hit_rate": exact as f64 / n, "semantic_hit_rate": semantic as f64 / n,
        "false_hits": false_hits, "ideal_hit_rate": ideal_hits as f64 / n,
        "by_kind": kinds.iter().map(|(k, (t, h))| json!({"kind": k, "requests": t, "hits": h})).collect::<Vec<_>>(),
        "novel_rephrasings": novel_rows.iter().map(|(k, (t, h))| json!({"kind": k, "requests": t, "hits": h})).collect::<Vec<_>>(),
    }))
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let args = Args::parse();
    let client = reqwest::Client::builder()
        .pool_max_idle_per_host(256)
        .tcp_nodelay(true)
        .build()?;
    let mut report = json!({});
    if !args.skip_latency {
        report["latency"] = latency(&args, &client).await?;
    }
    if !args.skip_cache {
        report["cache"] = cache(&args, &client).await?;
    }
    if let Some(path) = &args.out {
        std::fs::write(path, serde_json::to_string_pretty(&report)?)?;
        eprintln!("\nreport written to {path}");
    }
    Ok(())
}
