//! RouteLLM Gateway: an OpenAI-compatible proxy that routes by cost and quality policy,
//! fails over across providers, caches similar prompts, redacts PII, enforces team
//! budgets and rate limits, and records every request.

pub mod admin;
pub mod api;
pub mod bootstrap;
pub mod cache;
pub mod config;
pub mod error;
pub mod keys;
pub mod limits;
pub mod pg;
pub mod pii;
pub mod providers;
pub mod router;
pub mod server;
pub mod telemetry;
pub mod util;
