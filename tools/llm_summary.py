#!/usr/bin/env python3
"""Latency and token-rate percentiles per sampler from a JMeter results file (CSV JTL)
written with the LLM Stream Sampler.

For each sampler label it prints TTFT, ITL, generation time, E2E, tokens/s and the input and
output tokens per request (ISL and OSL) with
average, min, p50, p90, p95, p99 and max. Percentiles use the nearest-rank method.
Blank cells (failed requests, or values that can't be known) are left out.

With targets (--ttft, --itl, --e2e, in ms) it also prints the pass rate: the share of all
requests that succeeded and met every target given, and goodput, the good requests per second.

Examples:
  python llm_summary.py results.jtl
  python llm_summary.py results.jtl --ttft 500 --itl 20 --e2e 1500

Needs only Python 3 (no extra packages).
"""
import argparse
import csv
import math
import sys

METRICS = [
    ("TTFT (ms)", "llm_ttft_ms"),
    ("ITL (ms)", "llm_itl_ms"),
    ("Generation time (ms)", "llm_generation_time_ms"),
    ("E2E (ms)", "llm_e2e_ms"),
    ("Input tokens/s", "llm_input_tps"),
    ("Output tokens/s", "llm_output_tps"),
    ("Total tokens/s", "llm_total_tps"),
    ("ISL (input tokens)", "llm_input_tokens"),
    ("OSL (output tokens)", "llm_output_tokens"),
]
STATS = ["avg", "min", "p50", "p90", "p95", "p99", "max"]
TRANSACTION_MESSAGE = "Number of samples in transaction"


def percentile(sorted_values, p):
    """Nearest-rank percentile of an already sorted list."""
    rank = max(1, math.ceil(p / 100.0 * len(sorted_values)))
    return sorted_values[rank - 1]


def stats(values):
    v = sorted(values)
    return {
        "avg": sum(v) / len(v),
        "min": v[0],
        "p50": percentile(v, 50),
        "p90": percentile(v, 90),
        "p95": percentile(v, 95),
        "p99": percentile(v, 99),
        "max": v[-1],
    }


def is_transaction_row(row):
    # Transaction Controller rows repeat their sampler's values: skip them so nothing is
    # counted twice. They have no data type and the URL "null"; the sampler's rows have both.
    return (row.get("responseMessage", "").startswith(TRANSACTION_MESSAGE)
            or (row.get("dataType", "") == "" and row.get("URL", "null") == "null"))


TARGETS = [("ttft", "TTFT", "llm_ttft_ms"), ("itl", "ITL", "llm_itl_ms"), ("e2e", "E2E", "llm_e2e_ms")]


def value(row, column):
    try:
        return float(row[column]) if row.get(column) not in (None, "") else None
    except ValueError:
        return None


def pass_rate(rows, targets):
    """rows: sampler rows of one label; targets: list of (name, column, limit in ms)."""
    total = len(rows)
    passed = {name: 0 for name, _, _ in targets}
    unknown = {name: 0 for name, _, _ in targets}
    good = 0
    for row in rows:
        if row.get("success", "").lower() != "true":
            continue
        ok = True
        for name, column, limit in targets:
            v = value(row, column)
            if v is None:
                unknown[name] += 1          # e.g. no ITL when only one token came back
            elif v <= limit:
                passed[name] += 1
            else:
                ok = False
        good += ok
    starts = [int(r["timeStamp"]) for r in rows if r.get("timeStamp", "").isdigit()]
    ends = [int(r["timeStamp"]) + int(r.get("elapsed") or 0) for r in rows if r.get("timeStamp", "").isdigit()]
    duration = (max(ends) - min(starts)) / 1000.0 if starts else 0.0

    print("Pass rate (successful and every target met; failed requests count as not good)")
    names = {name: f"{name} <= {limit:g} ms" for name, _, limit in targets}
    width = max([len(n) for n in names.values()] + [len("All targets")])
    for name, column, limit in targets:
        note = f", {unknown[name]} without a value, not checked" if unknown[name] else ""
        print(f"  {names[name]:<{width}} : {passed[name]} of {total} ({100.0 * passed[name] / total:.1f}%){note}")
    print(f"  {'All targets':<{width}} : {good} of {total} = {100.0 * good / total:.1f}% pass rate")
    if duration > 0:
        print(f"  {'Goodput':<{width}} : {good / duration:.2f} good requests/s "
              f"(throughput {total / duration:.2f} requests/s over {duration:.0f} s)")


def main():
    ap = argparse.ArgumentParser(description="Latency and token-rate percentiles per sampler, "
                                             "with an optional pass rate against targets.")
    ap.add_argument("jtl", help="CSV results file (.jtl)")
    ap.add_argument("--ttft", type=float, help="target: TTFT at or below this many ms")
    ap.add_argument("--itl", type=float, help="target: ITL at or below this many ms")
    ap.add_argument("--e2e", type=float, help="target: E2E at or below this many ms")
    args = ap.parse_args()
    targets = [(label, column, getattr(args, key)) for key, label, column in TARGETS
               if getattr(args, key) is not None]
    path = args.jtl
    with open(path, encoding="utf-8", newline="") as f:
        if f.readline().lstrip().startswith("<"):
            sys.exit("This looks like an XML JTL. Save results as CSV (the JMeter default) and try again.")
        f.seek(0)
        reader = csv.DictReader(f)
        if not reader.fieldnames or "llm_ttft_ms" not in reader.fieldnames:
            sys.exit("No llm_* columns found. Was the file written by a test plan that contains "
                     "the LLM Stream Sampler?")
        data = {}   # label -> column -> list of values
        rows_by_label = {}
        for row in reader:
            if is_transaction_row(row):
                continue
            rows_by_label.setdefault(row.get("label", ""), []).append(row)
            columns = data.setdefault(row.get("label", ""), {c: [] for _, c in METRICS})
            for _, column in METRICS:
                text = row.get(column)
                if text not in (None, ""):
                    try:
                        columns[column].append(float(text))
                    except ValueError:
                        pass

    if not data:
        sys.exit("No sampler rows found.")

    name_width = max(len(name) for name, _ in METRICS)
    header = f"{'Metric':<{name_width}}  {'count':>6}" + "".join(f"  {s:>9}" for s in STATS)
    for label, columns in data.items():
        print(f"== {label}")
        print(header)
        print("-" * len(header))
        for name, column in METRICS:
            values = columns[column]
            if not values:
                print(f"{name:<{name_width}}  {0:>6}" + "".join(f"  {'-':>9}" for _ in STATS))
                continue
            s = stats(values)
            print(f"{name:<{name_width}}  {len(values):>6}" + "".join(f"  {s[k]:>9.2f}" for k in STATS))
        if targets:
            print()
            pass_rate(rows_by_label[label], targets)
        print()


if __name__ == "__main__":
    main()
