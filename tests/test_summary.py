import json
from pathlib import Path
from scripts.summarize_metrics import summarize_traces


def test_summarize_sample_trace_file() -> None:
    sample_path = Path("examples/sample_trace.json")
    records = json.loads(sample_path.read_text(encoding="utf-8"))
    summary = summarize_traces(records)

    assert set(summary.keys()) == {"GPU", "LPU", "NPU"}
    assert summary["LPU"]["count"] == 2
    assert summary["LPU"]["avg_duration_us"] == 14125.25
    assert summary["NPU"]["avg_power_watts"] == 38.5
    assert summary["GPU"]["avg_energy_mj"] > 0


def test_summarize_single_batch(sample_trace_batch: list[dict]) -> None:
    summary = summarize_traces(sample_trace_batch)
    assert summary["LPU"]["count"] == 1
    assert summary["NPU"]["count"] == 1