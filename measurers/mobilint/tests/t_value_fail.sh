#!/bin/bash
# 시험 8 (11-05, 계약 §6d R1): 값 하나만 매 회차 실패 — 그 값만 빠지고 나머지는 매 회차 들어와야 함
#   XSC_FAKE_FAIL=value 로 accel.memory.usage 읽기를 매번 실패시킴
#   기대: 종료 코드 0 · accel.memory.usage 0건 · 다른 값은 장치마다 회차마다 (power.draw 장치당 30, 11-12) · 측정기 로그 '읽기 실패 시작' 1줄(회차마다 찍지 않음) ·
#         profiler.poll.errors 마지막 값 = 회차 수
K=$(cd "$(dirname "$0")/.." && pwd); D=$(mktemp -d); cd $D
python3 $K/collector_stub_v10.py 15419 5 --max 0 > stub.log 2>&1 & SP=$!
sleep 0.5
XSC_FAKE_FAIL=value python3 $K/mobilint_measurer.py 127.0.0.1 15419 30 nodeA --interval 0.05 --kinds poll > m.log 2>&1; RC=$?
sleep 0.5; kill $SP 2>/dev/null; sleep 0.3
echo "--- 측정기 (종료 코드 $RC)"; grep -E "실패|측정 " m.log
python3 - "$RC" "$(grep -c '읽기 실패 시작' m.log)" <<'PY'
import json, glob, sys, collections
rc, nlog = int(sys.argv[1]), int(sys.argv[2])
recs = [json.loads(l) for l in open(glob.glob('store/*.ndjson')[0])]; recs = [r for r in recs if 'seq' in r]
c = collections.Counter(r['metric'] for r in recs)
err = [r['value'] for r in recs if r['metric'] == 'profiler.poll.errors']
pd = collections.Counter(r.get('device.id') for r in recs if r['metric'] == 'accel.power.draw')   # 장치마다 회차 수 (11-12: 카드 여러 장)
print(f"memory.usage {c['accel.memory.usage']} · power.draw 장치별 {dict(pd)} · temperature {c['accel.temperature']} · "
      f"poll.errors 마지막 {err[-1] if err else None} · 로그 '실패 시작' {nlog}줄")
ok = rc == 0 and c['accel.memory.usage'] == 0 and pd and all(v == 30 for v in pd.values()) and err and err[-1] == 30 and nlog == 1
print('✓ 값 하나 실패 — 그 값만 빼고 계속, 누계 알림' if ok else '✗ 값 하나 실패 처리 기대와 다름')
PY
sed -n "/=== 검수/,/^$/p" stub.log | head -4
