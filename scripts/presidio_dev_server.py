"""Local stand-in for the Presidio Analyzer container (same REST contract).

Docker Compose uses the official image (mcr.microsoft.com/presidio-analyzer). This
script runs the same AnalyzerEngine without Docker, for tests and laptops:

    python3 -m venv .venv && .venv/bin/pip install presidio-analyzer flask
    .venv/bin/python -m spacy download en_core_web_sm
    .venv/bin/python scripts/presidio_dev_server.py      # listens on :5002
"""
import os

from flask import Flask, jsonify, request
from presidio_analyzer import AnalyzerEngine
from presidio_analyzer.nlp_engine import NlpEngineProvider

MODEL = os.environ.get("SPACY_MODEL", "en_core_web_sm")
nlp = NlpEngineProvider(
    nlp_configuration={"nlp_engine_name": "spacy", "models": [{"lang_code": "en", "model_name": MODEL}]}
).create_engine()
analyzer = AnalyzerEngine(nlp_engine=nlp, supported_languages=["en"])
app = Flask(__name__)


@app.get("/health")
def health():
    return "Presidio Analyzer service is up"


@app.post("/analyze")
def analyze():
    body = request.get_json(force=True)
    results = analyzer.analyze(
        text=body["text"],
        language=body.get("language", "en"),
        entities=body.get("entities"),
        score_threshold=body.get("score_threshold"),
    )
    return jsonify([r.to_dict() for r in results])


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=int(os.environ.get("PORT", "5002")))
