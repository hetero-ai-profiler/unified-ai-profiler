#!/bin/bash
# 시험 5 (10-30): 반쯤 죽은 연결 — 수집기가 연결은 쥐고 있는데 읽지도 ack 하지도 않음
#   수집기 프로세스를 SIGSTOP 으로 6초 멈춤 (터널 · 프록시가 연결을 쥐고 있는 것과 같은 상태)
#   기대: 측정기가 ack 정체(--ack-stall 2초)로 알아채고 끊고 다시 붙음 → 수집기가 깨어나면 이어 받음 → 빠짐 0
#   (10-27 실측: 이 감지가 없던 측정기는 17분 동안 끊긴 줄 모르고 보냄)
K=$(cd "$(dirname "$0")/.." && pwd); D=$(mktemp -d); cd $D
python3 $K/collector_stub_v10.py 15415 5 --max 0 --runs 0 > stub.log 2>&1 & SP=$!
sleep 0.5
python3 $K/example_measurer.py 127.0.0.1 15415 200 nodeA --kinds poll,file --interval 0.05 --reconnect 0.5 --ack-stall 2 --send-timeout 2 --trace /home/pmj1409/RNGD/2_measurer/measurer-kit/profile_Llama_1102_3req.json > m.log 2>&1 & MP=$!
sleep 1.5; kill -STOP $SP; echo "[시험] 1.5초에 수집기 멈춤 (SIGSTOP)"
sleep 6;   kill -CONT $SP; echo "[시험] 7.5초에 수집기 다시 움직임 (SIGCONT)"
wait $MP; RC=$?; sleep 1; kill $SP 2>/dev/null
echo "--- 측정기 (종료 코드 $RC)"; grep -E "연결|끊김|멈춤|측정 |⚠|✗" m.log
echo "--- 수집기"; grep -E "resume" stub.log; sed -n "/=== seq/,\$p" stub.log | tail -4
echo "--- 저장 파일 검사"; python3 - <<'PY'
import json,glob
f=glob.glob('store/*.ndjson')[0]; seqs=[json.loads(l)['seq'] for l in open(f)]
print(f'행 {len(seqs)} · 고유 seq {len(set(seqs))} · 최대 {max(seqs)} · 빠진 번호 {max(seqs)-len(set(seqs))} · 중복 {len(seqs)-len(set(seqs))}')
PY
grep -q "멈춤 — 연결이 죽은 것으로 봄" m.log && echo "✓ ack 정체를 알아채고 다시 붙음" || echo "✗ ack 정체를 알아채지 못함"
