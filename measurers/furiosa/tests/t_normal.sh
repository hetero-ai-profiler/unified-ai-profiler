#!/bin/bash
# 시험 1: 정상 — 처음부터 끝까지 연결 유지
K=$(cd "$(dirname "$0")/.." && pwd); D=$(mktemp -d); cd $D
python3 $K/collector_stub_v10.py 15411 5 --max 0 > stub.log 2>&1 & SP=$!
sleep 0.5
s=$(date +%s%N)
python3 $K/example_measurer.py 127.0.0.1 15411 30 nodeA --kinds poll,file --interval 0.05 --trace /home/pmj1409/RNGD/2_measurer/measurer-kit/profile_Llama_1102_3req.json > m.log 2>&1
e=$(date +%s%N); echo "측정기 전체 $(( (e-s)/1000000 )) ms"
sleep 0.5; kill $SP 2>/dev/null
tail -2 m.log; sed -n "/=== 요약/,\$p" stub.log
