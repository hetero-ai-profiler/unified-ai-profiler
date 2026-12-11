def sort_traces_by_timestamp(records: list[dict]) -> list[dict]:
    """다중 가속기 트레이스 레코드를 timestamp_ns 오름차순으로 정렬합니다."""
    return sorted(records, key=lambda r: r["metrics"]["timestamp_ns"])


def filter_by_device_type(records: list[dict], device_type: str) -> list[dict]:
    """특정 가속기 유형(NPU, LPU, GPU) 레코드만 필터링합니다."""
    return [r for r in records if r["device"]["device_type"] == device_type]


def test_timestamp_sorting_order(sample_trace_batch: list[dict]) -> None:
    reversed_batch = list(reversed(sample_trace_batch))
    sorted_batch = sort_traces_by_timestamp(reversed_batch)
    timestamps = [r["metrics"]["timestamp_ns"] for r in sorted_batch]
    assert timestamps == sorted(timestamps)


def test_filter_by_device_type(sample_trace_batch: list[dict]) -> None:
    npu_only = filter_by_device_type(sample_trace_batch, "NPU")
    assert len(npu_only) == 1
    assert npu_only[0]["device"]["vendor"] == "FuriosaAI"