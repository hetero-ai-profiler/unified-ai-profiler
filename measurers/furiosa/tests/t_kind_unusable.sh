#!/bin/bash
# 시험 9 (11-05, 계약 §6d S5): 고른 Kind 를 이 환경에서 못 씀 — 그 Kind 만 끄고 나머지는 정상이어야 함
#   XSC_FAKE_FAIL=<Kind> 로 그 Kind 준비를 실패시킴 (실제 예: callback 주입기 폴더를 다른 계정이 먼저 만들어 쓸 수 없음 ·
#   file 결과 파일 경로가 없거나 읽을 수 없음). 어느 Kind 로 시험할지는 XSC_TEST_KIND (기본 callback, 예: file)
#   기대: 종료 코드 0 · 봉투 disabled 의 <Kind> 사유에 '못 씀' · poll 값은 회차마다 (callback 이면 kernel · request.* 0건)
KIND=${XSC_TEST_KIND:-file}      # 퓨리오사 측정기는 callback 미지원 → file 로 시험
K=$(cd "$(dirname "$0")/.." && pwd); D=$(mktemp -d); cd $D
python3 $K/collector_stub_v10.py 15420 5 --max 0 > stub.log 2>&1 & SP=$!
sleep 0.5
XSC_FAKE_FAIL=$KIND python3 $K/example_measurer.py 127.0.0.1 15420 30 nodeA --kinds poll,$KIND --interval 0.05 --trace /home/pmj1409/RNGD/2_measurer/measurer-kit/profile_Llama_1102_3req.json > m.log 2>&1; RC=$?
sleep 0.5; kill $SP 2>/dev/null; sleep 0.3
echo "--- 측정기 (종료 코드 $RC · 시험 Kind $KIND)"; grep -E "kind|측정 |⚠" m.log
python3 - "$RC" "$KIND" <<'PY'
import json, glob, sys, collections   # 봉투는 측정기 스풀 첫 줄
rc, kind = int(sys.argv[1]), sys.argv[2]; L = [json.loads(l) for l in open(glob.glob('store/*.ndjson')[0])]
env = json.loads(open(glob.glob('spool/*')[0]).readline()); recs = [r for r in L if 'seq' in r]
c = collections.Counter(r['metric'] for r in recs); why = {d['adapter']: d['reason'] for d in env['adapters.disabled']}
kw = [v for k, v in why.items() if k.endswith('/' + kind)]
print(f"disabled {kind} 사유: {kw} · power.draw {c['accel.power.draw']} · kernel {c['kernel']} · request.phase {c['request.phase']}")
ok = rc == 0 and kw and '못 씀' in kw[0] and c['accel.power.draw'] == 30
if kind == 'callback':
    ok = ok and c['kernel'] == 0 and c['request.phase'] == 0
print(f'✓ 못 쓰는 Kind({kind})만 끄고 계속' if ok else f'✗ Kind({kind}) 못 씀 처리 기대와 다름')
PY
sed -n "/=== 검수/,/^$/p" stub.log | head -4
