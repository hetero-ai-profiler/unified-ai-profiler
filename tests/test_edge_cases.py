import json
from pathlib import Path
import pytest
from tests.test_schema import validate_profile_record


def load_and_validate_trace_file(file_path: Path) -> list[dict]:
    """JSON 트레이스 파일을 읽어 각 레코드의 스키마 정합성을 검증합니다."""
    if not file_path.exists() or file_path.stat().st_size == 0:
        raise ValueError("Trace file is missing or empty.")

    raw_data = json.loads(file_path.read_text(encoding="utf-8"))
    if not isinstance(raw_data, list) or len(raw_data) == 0:
        raise ValueError("Trace payload must be a non-empty list of records.")

    for item in raw_data:
        validate_profile_record(item)
    return raw_data


def test_empty_file_raises(tmp_path: Path) -> None:
    empty_file = tmp_path / "empty_trace.json"
    empty_file.write_text("", encoding="utf-8")
    with pytest.raises(ValueError, match="missing or empty"):
        load_and_validate_trace_file(empty_file)


def test_malformed_json_raises(tmp_path: Path) -> None:
    corrupt_file = tmp_path / "corrupt_trace.json"
    corrupt_file.write_text('{"trace_id": "broken_json", ', encoding="utf-8")
    with pytest.raises(json.JSONDecodeError):
        load_and_validate_trace_file(corrupt_file)


def test_valid_batch_file_loads(tmp_path: Path, sample_trace_batch: list[dict]) -> None:
    trace_file = tmp_path / "valid_batch.json"
    trace_file.write_text(json.dumps(sample_trace_batch), encoding="utf-8")
    loaded = load_and_validate_trace_file(trace_file)
    assert len(loaded) == 2
    assert {item["device"]["device_type"] for item in loaded} == {"LPU", "NPU"}