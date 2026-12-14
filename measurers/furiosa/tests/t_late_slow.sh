#!/bin/bash
K=$(cd "$(dirname "$0")/.." && pwd)
chk(){ python3 - "$1" <<'PY'
import json,glob,sys
f=glob.glob(sys.argv[1]+'/store/*.ndjson')[0]; seqs=[json.loads(l)['seq'] for l in open(f)]
print(f'    저장 파일: 행 {len(seqs)} · 고유 {len(set(seqs))} · 최대 seq {max(seqs)} · 빠진 번호 {max(seqs)-len(set(seqs))} · 중복 {len(seqs)-len(set(seqs))}')
PY
}
echo "=== 시험 3: 측정기 먼저, 수집기는 2초 뒤 ==="
D=$(mktemp -d); cd $D
python3 $K/example_measurer.py 127.0.0.1 15413 60 nodeA --kinds poll,file --interval 0.05 --reconnect 0.5 --trace /home/pmj1409/RNGD/2_measurer/measurer-kit/profile_Llama_1102_3req.json > m.log 2>&1 & MP=$!
sleep 2; python3 $K/collector_stub_v10.py 15413 5 --max 0 > stub.log 2>&1 & SP=$!
wait $MP; sleep 0.5; kill $SP 2>/dev/null
grep -E "연결 \(|측정 " m.log; sed -n "/=== 요약/,\$p" stub.log; chk $D

echo "=== 시험 4: 느린 수집기 (레코드마다 20 ms 지연) — 측정이 늦어지지 않는지 ==="
D=$(mktemp -d); cd $D
python3 $K/collector_stub_v10.py 15414 5 --max 0 --slow 20 > stub.log 2>&1 & SP=$!
sleep 0.5
python3 $K/example_measurer.py 127.0.0.1 15414 40 nodeA --kinds poll,file --interval 0.05 --linger 30 --trace /home/pmj1409/RNGD/2_measurer/measurer-kit/profile_Llama_1102_3req.json > m.log 2>&1
sleep 0.5; kill $SP 2>/dev/null
grep -E "측정 " m.log; sed -n "/=== 요약/,\$p" stub.log; chk $D

