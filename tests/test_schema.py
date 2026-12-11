import copy
import pytest

REQUIRED_TOP_KEYS = {"schema_version", "trace_id", "device", "workload", "metrics"}
ALLOWED_DEVICE_TYPES = {"GPU", "NPU", "LPU", "CPU"}
REQUIRED_METRIC_KEYS = {"timestamp_ns", "duration_us", "power_watts"}


def validate_profile_record(record: dict) -> bool:
    """통합 프로파일링 스키마의 필수 필드, 디바이스 타입, 수치 범위를 검증합니다."""
    if not isinstance(record, dict):
        raise TypeError("Record must be a dictionary.")

    missing_top = REQUIRED_TOP_KEYS - record.keys()
    if missing_top:
        raise ValueError(f"Missing required top-level fields: {sorted(missing_top)}")

    device = record["device"]
    if device.get("device_type") not in ALLOWED_DEVICE_TYPES:
        raise ValueError(f"Unsupported device_type: {device.get('device_type')}")

    metrics = record["metrics"]
    missing_metrics = REQUIRED_METRIC_KEYS - metrics.keys()
    if missing_metrics:
        raise ValueError(f"Missing required metric fields: {sorted(missing_metrics)}")

    if metrics["duration_us"] <= 0:
        raise ValueError("duration_us must be strictly positive.")

    if metrics["power_watts"] < 0:
        raise ValueError("power_watts cannot be negative.")

    return True


def test_valid_record_passes_schema(valid_trace_record: dict) -> None:
    assert validate_profile_record(valid_trace_record) is True


@pytest.mark.parametrize("missing_key", ["schema_version", "trace_id", "device", "metrics"])
def test_missing_required_top_field_raises(valid_trace_record: dict, missing_key: str) -> None:
    broken = copy.deepcopy(valid_trace_record)
    del broken[missing_key]
    with pytest.raises(ValueError, match="Missing required top-level fields"):
        validate_profile_record(broken)


def test_invalid_device_type_raises(valid_trace_record: dict) -> None:
    broken = copy.deepcopy(valid_trace_record)
    broken["device"]["device_type"] = "FPGA_UNKNOWN"
    with pytest.raises(ValueError, match="Unsupported device_type"):
        validate_profile_record(broken)


@pytest.mark.parametrize("invalid_duration", [0, -10.5])
def test_non_positive_duration_raises(valid_trace_record: dict, invalid_duration: float) -> None:
    broken = copy.deepcopy(valid_trace_record)
    broken["metrics"]["duration_us"] = invalid_duration
    with pytest.raises(ValueError, match="duration_us must be strictly positive"):
        validate_profile_record(broken)


def test_negative_power_raises(valid_trace_record: dict) -> None:
    broken = copy.deepcopy(valid_trace_record)
    broken["metrics"]["power_watts"] = -1.0
    with pytest.raises(ValueError, match="power_watts cannot be negative"):
        validate_profile_record(broken)