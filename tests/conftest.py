import pytest


@pytest.fixture
def valid_trace_record() -> dict:
    """정상적인 이종 AI 가속기 프로파일링 단일 레코드 샘플."""
    return {
        "schema_version": "1.0.0",
        "trace_id": "trace-20261211-0001",
        "device": {
            "vendor": "HyperAccel",
            "model": "LPU-Gen1",
            "device_type": "LPU",
            "device_id": 0,
        },
        "workload": {
            "model_name": "Qwen3-4B",
            "precision": "INT8",
            "batch_size": 1,
            "input_tokens": 512,
            "output_tokens": 128,
        },
        "metrics": {
            "timestamp_ns": 1733900000000000000,
            "duration_us": 14250.5,
            "ttft_ms": 18.4,
            "tpot_ms": 6.2,
            "power_watts": 42.8,
            "memory_used_mb": 4820.0,
        },
    }


@pytest.fixture
def sample_trace_batch(valid_trace_record: dict) -> list[dict]:
    """다중 디바이스 통합 프로파일링 배치 샘플."""
    record_npu = {
        **valid_trace_record,
        "trace_id": "trace-20261211-0002",
        "device": {
            "vendor": "FuriosaAI",
            "model": "RNGD",
            "device_type": "NPU",
            "device_id": 1,
        },
        "metrics": {
            **valid_trace_record["metrics"],
            "timestamp_ns": 1733900000015000000,
            "duration_us": 15810.2,
            "power_watts": 38.5,
        },
    }
    return [valid_trace_record, record_npu]