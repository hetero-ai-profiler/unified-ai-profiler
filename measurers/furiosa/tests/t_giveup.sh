#!/bin/bash
# 시험 6 (10-30): 수집 끊김 선언 (종료 마감) — 수집기가 죽고 한참 뒤에 돌아옴
#   기대: ack 가 --giveup 4초 동안 전진하지 않으면 측정기가 '수집 끊김 선언' 을 남김 (측정 · 재연결은 계속)
#         → 10초에 수집기를 다시 켜면 측정기가 다시 붙어 '수집 재개' · 밀린 것을 채움 →
#           측정 600회를 다 돎(30초 이상) · 수집기 저장 파일 1번부터 빠짐 없음 · 종료 코드 0
K=$(cd "$(dirname "$0")/.." && pwd); D=$(mktemp -d); cd $D
python3 $K/collector_stub_v10.py 15416 5 --max 0 > stub.log 2>&1 & SP=$!
sleep 0.5
T0=$(date +%s.%N)
python3 $K/example_measurer.py 127.0.0.1 15416 600 nodeA --kinds poll,file --interval 0.05 --reconnect 0.5 --ack-stall 2 --send-timeout 2 --giveup 4 --trace /home/pmj1409/RNGD/2_measurer/measurer-kit/profile_Llama_1102_3req.json > m.log 2>&1 & MP=$!
sleep 1.5; kill -9 $SP; echo "[시험] 1.5초에 수집기 kill -9 (측정은 600회 × 0.05초 = 30초 이상 예정)"
sleep 8.5; python3 $K/collector_stub_v10.py 15416 5 --max 0 > stub2.log 2>&1 & SP2=$!
echo "[시험] 10초에 수집기를 다시 켬 — 수집 끊김 선언 뒤라도 측정기가 다시 붙어야 함"
wait $MP; RC=$?; sleep 1; kill -INT $SP2 2>/dev/null; sleep 1
TOOK=$(python3 -c "import time;print(round(time.time()-$T0,1))")
echo "--- 측정기 (종료 코드 $RC, ${TOOK}초 만에 끝남)"; grep -E "연결 \(|끊김|재개|측정 |✗" m.log | cut -c1-200
python3 - <<'PY'
import json,glob
f=glob.glob('store/*.ndjson')[0]; seqs=set()
for l in open(f):
    try: seqs.add(json.loads(l)['seq'])
    except (ValueError, KeyError): pass
print(f'--- 수집기 저장 파일: 고유 seq {len(seqs)} · 마지막 {max(seqs)} · 빠진 번호 {max(seqs)-len(seqs)}')
open('holes','w').write(str(max(seqs)-len(seqs)))
PY
CONN=$(grep -c "수집기 연결 (" m.log)
[ "$RC" = 0 ] && grep -q "수집 끊김 선언" m.log && grep -q "수집 재개" m.log && [ "$CONN" -ge 2 ] && [ "$(cat holes)" = 0 ] \
  && python3 -c "import sys; sys.exit(0 if $TOOK >= 30 else 1)" \
  && echo "✓ 수집 끊김 선언 → 수집기가 돌아오자 다시 붙어 빠짐 없이 채움 (종료 코드 0)" || echo "✗ 수집 끊김 선언 · 재개가 기대대로 동작하지 않음"
