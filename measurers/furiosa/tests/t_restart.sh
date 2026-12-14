#!/bin/bash
# 시험 2: 측정 중 수집기 강제 종료(kill -9) → 2초 뒤 다시 켬 (같은 store)
K=$(cd "$(dirname "$0")/.." && pwd); D=$(mktemp -d); cd $D
python3 $K/collector_stub_v10.py 15412 5 --max 0 > stub1.log 2>&1 & SP=$!
sleep 0.5
python3 $K/example_measurer.py 127.0.0.1 15412 100 nodeA --kinds poll,file --interval 0.05 --reconnect 1 --trace /home/pmj1409/RNGD/2_measurer/measurer-kit/profile_Llama_1102_3req.json > m.log 2>&1 & MP=$!
sleep 1.5; kill -9 $SP; echo "[시험] 1.5초에 수집기 kill -9"
sleep 2
python3 $K/collector_stub_v10.py 15412 5 --max 0 > stub2.log 2>&1 & SP=$!; echo "[시험] 3.5초에 수집기 다시 켬"
wait $MP; sleep 0.5; kill $SP 2>/dev/null
echo "--- 측정기"; grep -E "연결|측정 |⚠" m.log
echo "--- 수집기(재기동 후)"; grep -E "resume" stub2.log; sed -n "/=== 요약/,\$p" stub2.log
echo "--- 저장 파일 검사"; python3 - <<'PY'
import json,glob
f=glob.glob('store/*.ndjson')[0]; seqs=[json.loads(l)['seq'] for l in open(f)]
print(f'행 {len(seqs)} · 고유 seq {len(set(seqs))} · 최소 {min(seqs)} · 최대 {max(seqs)} · 빠진 번호 {max(seqs)-len(set(seqs))} · 중복 {len(seqs)-len(set(seqs))}')
PY
