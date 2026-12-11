import argparse
import json
from collections import defaultdict
from pathlib import Path
from statistics import mean


def summarize_traces(records: list[dict]) -> dict[str, dict]:
    """디바이스 유형별 평균 지연시간, 평균 전력, 에너지 효율 지표를 산출합니다."""
    grouped: dict[str, list[dict]] = defaultdict(list)
    for rec in records:
        dtype = rec["device"]["device_type"]
        grouped[dtype].append(rec)

    summary: dict[str, dict] = {}
    for dtype, items in sorted(grouped.items()):
        durations = [item["metrics"]["duration_us"] for item in items]
        powers = [item["metrics"]["power_watts"] for item in items]
        avg_dur_us = mean(durations)
        avg_power_w = mean(powers)
        avg_energy_mj = (avg_dur_us / 1_000_000.0) * avg_power_w * 1000.0

        summary[dtype] = {
            "count": len(items),
            "avg_duration_us": round(avg_dur_us, 2),
            "avg_power_watts": round(avg_power_w, 2),
            "avg_energy_mj": round(avg_energy_mj, 3),
        }
    return summary


def main() -> None:
    parser = argparse.ArgumentParser(description="Summarize unified profiler trace JSON.")
    parser.add_argument("trace_file", type=Path, help="Path to trace JSON file")
    args = parser.parse_args()

    records = json.loads(args.trace_file.read_text(encoding="utf-8"))
    summary = summarize_traces(records)

    for dtype, stats in summary.items():
        print(
            f"[{dtype}] count={stats['count']} | "
            f"avg_duration_us={stats['avg_duration_us']} | "
            f"avg_power_w={stats['avg_power_watts']} | "
            f"avg_energy_mj={stats['avg_energy_mj']}"
        )


if __name__ == "__main__":
    main()