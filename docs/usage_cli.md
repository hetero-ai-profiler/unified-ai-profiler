# CLI Usage Guide

## Summarizing Trace Files
`scripts/summarize_metrics.py`를 사용하면 단일 또는 다중 가속기 트레이스 JSON 파일을 읽어 디바이스 유형별 평균 지연시간, 평균 소비전력, 에너지 효율을 출력합니다.

```bash
python scripts/summarize_metrics.py examples/sample_trace.json
```

### Example Output
```text
[GPU] count=1 | avg_duration_us=11200.0 | avg_power_w=215.0 | avg_energy_mj=2408.0
[LPU] count=2 | avg_duration_us=14125.25 | avg_power_w=42.4 | avg_energy_mj=598.871
[NPU] count=1 | avg_duration_us=15810.2 | avg_power_w=38.5 | avg_energy_mj=608.693
```