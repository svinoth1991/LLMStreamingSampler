#!/usr/bin/env python3
"""Estimate LLM cost from a JMeter results file (CSV JTL) written with the LLM Stream Sampler.

Cost per request = input tokens x input price + output tokens x output price,
with prices in USD per 1 million tokens. Only successful requests are counted,
because providers do not bill rejected requests (429, config errors).

Examples:
  python llm_cost.py results.jtl --input-price 0.20 --output-price 0.80
  python llm_cost.py results.jtl --input-price 3 --output-price 15 --monthly-requests 1000000
  python llm_cost.py results.jtl --input-price 3 --output-price 15 --label "Chat"

Needs only Python 3 (no extra packages).
"""
import argparse
import csv
import math
import re
import sys

TRANSACTION_MESSAGE = "Number of samples in transaction"


def percentile(sorted_values, p):
    """Nearest-rank percentile of an already sorted list."""
    if not sorted_values:
        return 0.0
    rank = max(1, math.ceil(p / 100.0 * len(sorted_values)))
    return sorted_values[rank - 1]


def number(text):
    try:
        return float(text) if text not in (None, "") else None
    except ValueError:
        return None


def usd(value):
    if value == 0:
        return "$0"
    if value >= 1:
        return f"${value:,.2f}"
    if value >= 0.01:
        return f"${value:.4f}"
    return f"${value:.8f}".rstrip("0")


class Group:
    def __init__(self, name):
        self.name = name
        self.ok = 0
        self.failed = 0
        self.no_counts = 0          # successful, but the server sent no token count
        self.no_input_count = 0     # output counted, input count missing
        self.input_tokens = 0
        self.output_tokens = 0
        self.costs = []

    def add(self, row, in_price, out_price):
        if row.get("success", "").lower() != "true":
            self.failed += 1
            return
        self.ok += 1
        inp = number(row.get("llm_input_tokens"))
        out = number(row.get("llm_output_tokens"))
        if inp is None and out is None:
            self.no_counts += 1
            return
        if inp is None:
            self.no_input_count += 1
            inp = 0
        out = out or 0
        self.input_tokens += inp
        self.output_tokens += out
        self.costs.append((inp * in_price + out * out_price) / 1_000_000)


def report(g, monthly):
    costs = sorted(g.costs)
    priced = len(costs)
    total = sum(costs)
    avg = total / priced if priced else 0.0
    lines = [
        f"== {g.name}",
        f"   Requests          : {g.ok + g.failed} ({g.ok} successful, {g.failed} failed and not billed)",
    ]
    if priced:
        lines += [
            f"   Tokens            : {g.input_tokens:,.0f} input, {g.output_tokens:,.0f} output"
            f"  (per request: {g.input_tokens / priced:,.1f} in, {g.output_tokens / priced:,.1f} out)",
            f"   Cost of this test : {usd(total)}",
            f"   Cost per request  : avg {usd(avg)}  p50 {usd(percentile(costs, 50))}"
            f"  p95 {usd(percentile(costs, 95))}  max {usd(costs[-1])}",
            f"   Per 1,000 requests: {usd(avg * 1000)}",
        ]
        if monthly:
            lines.append(f"   Monthly estimate  : {usd(avg * monthly)} for {monthly:,} requests"
                         f" (p95-based worst case {usd(percentile(costs, 95) * monthly)})")
    if g.no_counts:
        lines.append(f"   Note: {g.no_counts} successful request(s) had no token counts and are not priced.")
    if g.no_input_count:
        lines.append(f"   Note: {g.no_input_count} request(s) had no input token count; only their output is"
                     " priced. Add \"stream_options\": {\"include_usage\": true} to OpenAI-compatible requests.")
    return "\n".join(lines)


def main():
    ap = argparse.ArgumentParser(description="Estimate LLM cost from a LLM Stream Sampler CSV JTL.")
    ap.add_argument("jtl", help="CSV results file (.jtl)")
    ap.add_argument("--input-price", type=float, required=True, help="USD per 1M input tokens")
    ap.add_argument("--output-price", type=float, required=True, help="USD per 1M output tokens")
    ap.add_argument("--monthly-requests", type=int, default=0,
                    help="expected production requests per month, for the monthly estimate")
    ap.add_argument("--label", help="only rows whose label matches this regular expression")
    args = ap.parse_args()

    with open(args.jtl, encoding="utf-8", newline="") as f:
        first = f.readline()
        if first.lstrip().startswith("<"):
            sys.exit("This looks like an XML JTL. Save results as CSV (the JMeter default) and try again.")
        f.seek(0)
        reader = csv.DictReader(f)
        if not reader.fieldnames or "llm_output_tokens" not in reader.fieldnames:
            sys.exit("No llm_input_tokens / llm_output_tokens columns found. Was the file written by a "
                     "test plan that contains the LLM Stream Sampler?")
        label_re = re.compile(args.label) if args.label else None
        groups = {}
        skipped_transactions = 0
        for row in reader:
            # Transaction Controller rows repeat the tokens of their sampler: skip them so
            # nothing is counted twice. They have no data type and the URL "null"; the
            # sampler's rows always have both.
            if (row.get("responseMessage", "").startswith(TRANSACTION_MESSAGE)
                    or (row.get("dataType", "") == "" and row.get("URL", "null") == "null")):
                skipped_transactions += 1
                continue
            label = row.get("label", "")
            if label_re and not label_re.search(label):
                continue
            groups.setdefault(label, Group(label)).add(row, args.input_price, args.output_price)

    if not groups:
        sys.exit("No sampler rows matched.")

    print(f"Prices: {usd(args.input_price)} per 1M input tokens, {usd(args.output_price)} per 1M output tokens")
    if skipped_transactions:
        print(f"Skipped {skipped_transactions} Transaction Controller rows (they repeat their sampler's tokens).")
    print()
    for g in groups.values():
        print(report(g, args.monthly_requests))
        print()
    if len(groups) > 1:
        total = Group("All labels")
        for g in groups.values():
            total.ok += g.ok
            total.failed += g.failed
            total.no_counts += g.no_counts
            total.no_input_count += g.no_input_count
            total.input_tokens += g.input_tokens
            total.output_tokens += g.output_tokens
            total.costs += g.costs
        print(report(total, args.monthly_requests))
        print()
    print("Not included: discounts for cached input tokens, batch or off-peak pricing, and tokens of\n"
          "streams that were cut off before the provider sent its token count.")


if __name__ == "__main__":
    main()
