"""Строит HTML с графиками и таблицей по JSON-выводу k6."""
import argparse
import html
import json
import math
from collections import defaultdict
from datetime import datetime
from pathlib import Path

WINDOW = 5
STAGES = [(10, 30, 20), (40, 60, 50), (70, 110, 100)]


def percentile(values, fraction):
    if not values:
        return None
    ordered = sorted(values)
    return ordered[math.ceil(fraction * len(ordered)) - 1]


def points(path):
    start = None
    samples = []
    with path.open(encoding="utf-8") as file:
        for line in file:
            item = json.loads(line)
            if item.get("type") != "Point":
                continue
            data = item["data"]
            if data.get("tags", {}).get("phase") != "load":
                continue
            timestamp = datetime.fromisoformat(data["time"].replace("Z", "+00:00")).timestamp()
            start = timestamp if start is None else min(start, timestamp)
            if item["metric"] in {"http_req_duration", "http_req_failed"}:
                samples.append((timestamp, item["metric"], data["value"]))
    if not samples:
        raise SystemExit("В файле нет измерений фазы load")
    return [(timestamp - start, metric, value) for timestamp, metric, value in samples]


def stats(samples, seconds):
    durations = [value for _, name, value in samples if name == "http_req_duration"]
    errors = [value for _, name, value in samples if name == "http_req_failed"]
    return (len(durations) / seconds, *(percentile(durations, p) for p in (0.50, 0.95, 0.99)),
            100 * sum(errors) / len(errors) if errors else None)


def graph(title, columns, windows):
    colors = ("#155d91", "#a3540f", "#8c287c")
    peak = max(1, *(row[index] or 0 for row in windows for _, index in columns))
    parts = ['<svg viewBox="0 0 760 235" role="img">',
             f'<title>{html.escape(title)}</title>', '<path d="M56 18 V190 H735" fill="none" stroke="#667"/>']
    for tick in range(5):
        y = 190 - tick * 43
        parts.append(f'<path d="M56 {y} H735" stroke="#dde2e8"/>')
        parts.append(f'<text x="49" y="{y + 4}" text-anchor="end">{peak * tick / 4:.1f}</text>')
    width = 679 / len(windows)
    for index, row in enumerate(windows):
        if index % 4 == 0:
            parts.append(f'<text x="{56 + index * width:.1f}" y="208">{index * WINDOW}</text>')
    parts.append('<text x="735" y="226" text-anchor="end">секунды</text>')
    for series, (name, col) in enumerate(columns):
        values = [f"{56 + (index + 0.5) * width:.1f},{190 - row[col] / peak * 172:.1f}"
                  for index, row in enumerate(windows) if row[col] is not None]
        parts.append(f'<polyline points="{" ".join(values)}" fill="none" stroke="{colors[series]}" stroke-width="2"/>')
        parts.append(f'<text x="{70 + 115 * series}" y="225" fill="{colors[series]}">{name}</text>')
    return f"<h2>{title}</h2>" + "".join(parts) + "</svg>"


def format_value(value):
    return "—" if value is None else f"{value:.2f}"


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("input", type=Path)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    samples = points(args.input)
    buckets = defaultdict(list)
    for sample in samples:
        buckets[int(sample[0] // WINDOW)].append(sample)
    windows = [stats(buckets[index], WINDOW) for index in range(max(buckets) + 1)]
    rows = []
    zero_error_rps = []
    for start, end, users in STAGES:
        values = stats([item for item in samples if start <= item[0] < end], end - start)
        if values[-1] == 0:
            zero_error_rps.append(values[0])
        rows.append(f"<tr><td>{users} VU, {start}–{end} с</td>" +
                    "".join(f"<td>{format_value(value)}</td>" for value in values) + "</tr>")
    best = format_value(max(zero_error_rps)) if zero_error_rps else "плато без ошибок не зафиксировано"
    charts = [graph("HTTP-запросы в секунду", [("RPS", 0)], windows),
              graph("Время ответа, мс", [("p50", 1), ("p95", 2), ("p99", 3)], windows),
              graph("Доля HTTP-ошибок, %", [("Error rate", 4)], windows)]
    args.output.write_text(f"""<!doctype html><html lang="ru"><meta charset="utf-8">
<title>ЛР №9 — результаты k6</title>
<style>body{{font:16px system-ui;max-width:900px;margin:32px auto;padding:0 20px;color:#17283f}}
svg{{width:100%;font-size:12px}} table{{border-collapse:collapse;width:100%}}
th,td{{border:1px solid #d5dde5;padding:8px;text-align:right}}th:first-child,td:first-child{{text-align:left}}</style>
<h1>ЛР №9 — результаты k6</h1><p>Источник: {html.escape(args.input.name)}. Окно графиков: {WINDOW} секунд.</p>
<p>Максимальный средний RPS среди плато с нулевой долей HTTP-ошибок: {best}.</p>
<table><thead><tr><th>Плато</th><th>RPS</th><th>p50, мс</th><th>p95, мс</th><th>p99, мс</th><th>Ошибки, %</th></tr></thead>
<tbody>{''.join(rows)}</tbody></table>{''.join(charts)}</html>""", encoding="utf-8")


if __name__ == "__main__":
    main()
