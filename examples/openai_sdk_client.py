"""How AskSQL / ReviewCrew call the gateway: the stock OpenAI SDK, two settings changed.

    pip install openai
    ROUTELLM_KEY=rlg-demo-asksql python examples/openai_sdk_client.py
"""
import os

import openai

client = openai.OpenAI(
    base_url=os.environ.get("ROUTELLM_URL", "http://localhost:8080/v1"),
    api_key=os.environ.get("ROUTELLM_KEY", "rlg-demo-asksql"),
)

# 1. Plain call through the `auto` route (cheapest model that meets the quality bar).
raw = client.chat.completions.with_raw_response.create(
    model="auto",
    messages=[{"role": "system", "content": "You translate questions to SQL."},
              {"role": "user", "content": "Top 5 customers by revenue in 2024"}],
    max_tokens=200,
)
resp = raw.parse()
print("answer:", resp.choices[0].message.content)
print("served by:", raw.headers.get("x-routellm-deployment"), "| cache:", raw.headers.get("x-routellm-cache"))
print("usage:", resp.usage.prompt_tokens, "in /", resp.usage.completion_tokens, "out")

# 2. Streaming works unchanged; ask for usage like with OpenAI.
stream = client.chat.completions.create(
    model="auto", stream=True, stream_options={"include_usage": True},
    messages=[{"role": "user", "content": "Explain this query plan"}],
)
text, usage = "", None
for chunk in stream:
    if chunk.choices and chunk.choices[0].delta.content:
        text += chunk.choices[0].delta.content
    if chunk.usage:
        usage = chunk.usage
print("streamed:", text)
print("stream usage:", usage.total_tokens if usage else None)

# 3. Gateway errors arrive as normal SDK exceptions.
try:
    client.chat.completions.create(model="no-such-model", messages=[{"role": "user", "content": "x"}])
except openai.NotFoundError as e:
    print("404 as expected:", e.body["code"])
