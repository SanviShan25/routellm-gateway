"""Generates bench/workload.jsonl: a labelled replay workload for the semantic cache.

Each line is {"q": question, "intent": id, "kind": light|hard|exact}. Questions with
the same intent have the same correct answer. The benchmark samples intents with a
Zipf distribution (popular questions repeat, like real analytics traffic) and picks a
random phrasing each time.

- light: rephrasings a user types differently (case, punctuation, fillers, plurals,
  word order). A good semantic cache should hit these.
- hard: synonyms / restructured sentences. Only a learned embedder can match these;
  the default hash embedder is expected to miss them.
- near-miss intents differ only by a number or a negation and must NEVER share an
  answer (they are separate intents, so any hit between them is a false hit).

    python3 scripts/gen_workload.py
"""
import json
import pathlib
import random

# (base question, hard paraphrase).
BASES = [
    ("What are the top 10 customers by revenue in 2024?", "Which ten clients brought in the most money during 2024?"),
    ("How many orders were shipped late last month?", "Count of delayed shipments in the previous month"),
    ("What is the average order value by region?", "Mean basket size for each geographic area"),
    ("Which products had the most returns last quarter?", "Items with the highest return volume in the prior quarter"),
    ("Show monthly active users for the last 6 months", "MAU trend over the past half year"),
    ("What is the churn rate for premium subscribers?", "How many premium members cancelled, as a percentage?"),
    ("List suppliers with delivery delays over 5 days", "Vendors whose shipments were more than five days late"),
    ("What was total revenue in March 2025?", "How much did we earn in March 2025 overall?"),
    ("Which sales reps closed the most deals this year?", "Top performing salespeople by number of won deals in 2025"),
    ("How many new signups came from organic search?", "Registrations attributed to unpaid search traffic"),
    ("What is the inventory level for each warehouse?", "Stock on hand per distribution center"),
    ("Show conversion rate by marketing channel", "Percentage of visitors who bought, split by acquisition source"),
    ("What are the 5 most viewed product pages?", "Five product pages with the highest page views"),
    ("How many support tickets are still open?", "Count of unresolved customer service requests"),
    ("What is the gross margin by product category?", "Profitability after cost of goods for every category"),
    ("Which cities have the highest average basket size?", "Locations where customers spend the most per order"),
    ("How many customers made a repeat purchase in 2024?", "Number of returning buyers during 2024"),
    ("What is the refund rate for electronics?", "Share of electronics orders that got refunded"),
    ("Show daily revenue for the last 30 days", "Revenue per day over the past month"),
    ("Which payment methods are used most often?", "Most popular ways customers pay"),
    ("What is the average delivery time per courier?", "Mean shipping duration for each logistics partner"),
    ("How many users abandoned their cart this week?", "Checkout drop-offs in the current week"),
    ("List employees hired in the last 90 days", "Staff who joined during the past three months"),
    ("What is the customer lifetime value by cohort?", "LTV for each signup cohort"),
    ("Which discount codes generated the most revenue?", "Coupons that drove the highest sales"),
    ("How many invoices are overdue by more than 30 days?", "Unpaid bills older than a month"),
    ("What is the year over year growth in subscriptions?", "Subscription increase compared with the same period last year"),
    ("Show the top 3 categories by units sold", "Three best selling categories by quantity"),
    ("What percentage of orders used express shipping?", "Share of orders sent with fast delivery"),
    ("Which stores missed their sales target in Q2?", "Branches below quota in the second quarter"),
]

# Same template, different number or negation: distinct intents that must not collide.
NEAR_MISSES = [
    "What are the top 5 customers by revenue in 2024?",
    "What are the top 10 customers by revenue in 2023?",
    "How many orders were not shipped late last month?",
    "Show monthly active users for the last 12 months",
    "List suppliers with delivery delays over 10 days",
    "What was total revenue in April 2025?",
    "What are the 10 most viewed product pages?",
    "How many customers never made a repeat purchase in 2024?",
    "Show daily revenue for the last 7 days",
    "Show the top 5 categories by units sold",
]

FILLER_PREFIX = ["", "Can you show me ", "Please tell me ", "Could you find ", "I want to know ", "Hey, "]
FILLER_SUFFIX = ["", " please", "?", " thanks", "??"]


def light_variants(q, rnd, n=6):
    base = q.rstrip("?").strip()
    out = {q}
    while len(out) < n:
        v = base
        r = rnd.random()
        if r < 0.25:
            v = v.lower()
        elif r < 0.4:
            v = v.upper() if len(v) < 40 else v.title()
        pre, suf = rnd.choice(FILLER_PREFIX), rnd.choice(FILLER_SUFFIX)
        if pre:
            v = pre + v[0].lower() + v[1:]
        v = v + suf
        if rnd.random() < 0.3:
            v = v.replace(" the ", " ")
        if rnd.random() < 0.2:
            v = "  ".join(v.split(" "))  # sloppy spacing
        out.add(v)
    return sorted(out)


def main():
    rnd = random.Random(42)
    rows = []
    for i, (q, hard) in enumerate(BASES):
        for v in light_variants(q, rnd):
            rows.append({"q": v, "intent": f"i{i}", "kind": "exact" if v == q else "light"})
        rows.append({"q": hard, "intent": f"i{i}", "kind": "hard"})
    for j, q in enumerate(NEAR_MISSES):
        rows.append({"q": q, "intent": f"n{j}", "kind": "exact"})
    # The mock echoes the first 80 characters of the question; the benchmark uses that
    # to tell which intent a cached answer belongs to, so prefixes must be unambiguous.
    owner = {}
    for r in rows:
        assert owner.setdefault(r["q"][:80], r["intent"]) == r["intent"], r
    out = pathlib.Path(__file__).resolve().parent.parent / "bench/workload.jsonl"
    out.parent.mkdir(exist_ok=True)
    out.write_text("".join(json.dumps(r) + "\n" for r in rows))
    print(f"wrote {out}: {len(rows)} phrasings, {len(BASES) + len(NEAR_MISSES)} intents")


if __name__ == "__main__":
    main()
