.PHONY: up down smoke test test-all lint bench dashboard validate-sql dev demo

up:            ## full stack: gateway, mock LLM, Redis, Postgres, ClickHouse, OTel, Presidio, Grafana
	docker compose up -d --build --wait

down:
	docker compose down

smoke:         ## end-to-end checks against the running stack
	scripts/smoke.sh

test:          ## unit + in-process integration tests (no services needed)
	cargo test --workspace

test-all:      ## also the Redis/Postgres integration tests (starts those two containers)
	eval "$$(scripts/dev-services.sh)" && cargo test --workspace

lint:
	cargo fmt --all -- --check && cargo clippy --all-targets -- -D warnings

bench:         ## headline numbers: p99 added latency + cache hit rate (release build, mock provider)
	scripts/bench.sh

dashboard:
	python3 scripts/build_dashboard.py

validate-sql:  ## needs `pip install chdb`
	python3 scripts/validate_clickhouse.py

dev:           ## single process, no Docker: mock provider + gateway with in-memory backends
	cargo run --release -p mock-llm & sleep 2; cargo run --release -p gateway -- config/gateway.local.yaml

demo:          ## scripted walkthrough against a running gateway
	scripts/demo.sh
