#!/bin/bash
# 시험 9 (11-05, 계약 §6d S5): 고른 Kind 를 이 환경에서 못 씀 — 그 Kind 만 끄고 나머지는 정상이어야 함
#   XSC_FAKE_FAIL=<Kind> 로 그 Kind 준비를 실패시킴 (실제 예: callback 주입기 폴더를 다른 계정이 먼저 만들어 쓸 수 없음 ·
#   file 결과 파일이 생길 폴더가 없거나 읽을 수 없음 — 파일 자체가 아직 없는 건 정상, 계약 §6d S5). 어느 Kind 로 시험할지는 XSC_TEST_KIND (기본 callback, 예: file)
#   기대: 종료 코드 0 · 봉투 disabled 의 <Kind> 사유에 '못 씀' · poll 값은 장치마다 회차마다 (power.draw 장치당 30, 11-12) (callback 이면 kernel · request.* 0건)
KIND=${XSC_TEST_KIND:-callback}
#   스풀이 zstd(.ndjson.zst)여도 봉투를 읽음 (11-12, python zstandard 또는 zstd 명령) — XSC_SPOOL_COMPRESS=none 으로 돌리지 않아도 됨
K=$(cd "$(dirname "$0")/.." && pwd); D=$(mktemp -d); cd $D
python3 $K/collector_stub_v10.py 15420 5 --max 0 > stub.log 2>&1 & SP=$!
sleep 0.5
XSC_FAKE_FAIL=$KIND python3 $K/mobilint_measurer.py 127.0.0.1 15420 30 nodeA --kinds poll,$KIND --interval 0.05 > m.log 2>&1; RC=$?
sleep 0.5; kill $SP 2>/dev/null; sleep 0.3
echo "--- 측정기 (종료 코드 $RC · 시험 Kind $KIND)"; grep -E "kind|측정 |⚠" m.log
python3 - "$RC" "$KIND" <<'PY'
import json, glob, sys, collections   # 봉투는 측정기 스풀 첫 줄
def first_line(p):   # 측정기 스풀 첫 줄(봉투) — 압축 안 함(.ndjson)이든 zstd(.ndjson.zst)든 (11-12)
    if p.endswith('.zst'):
        try:
            import zstandard
            with open(p, 'rb') as f, zstandard.ZstdDecompressor().stream_reader(f) as r:
                b = b''
                while b'\n' not in b:
                    x = r.read(65536)
                    if not x:
                        break
                    b += x
                return b.split(b'\n', 1)[0]
        except ImportError:
            import subprocess
            return subprocess.run(['zstd', '-dc', p], capture_output=True).stdout.split(b'\n', 1)[0]
    return open(p, 'rb').readline()
def spool_envelope():
    fs = sorted(glob.glob('spool/*.ndjson') + glob.glob('spool/*.ndjson.zst')) or sorted(glob.glob('spool/*'))
    return json.loads(first_line(fs[0]))
rc, kind = int(sys.argv[1]), sys.argv[2]; L = [json.loads(l) for l in open(glob.glob('store/*.ndjson')[0])]
env = spool_envelope(); recs = [r for r in L if 'seq' in r]
c = collections.Counter(r['metric'] for r in recs); why = {d['adapter']: d['reason'] for d in env['adapters.disabled']}
kw = [v for k, v in why.items() if k.endswith('/' + kind)]
pd = collections.Counter(r.get('device.id') for r in recs if r['metric'] == 'accel.power.draw')   # 장치마다 회차 수 (11-12: 카드 여러 장)
print(f"disabled {kind} 사유: {kw} · power.draw 장치별 {dict(pd)} · kernel {c['kernel']} · request.phase {c['request.phase']}")
ok = rc == 0 and kw and '못 씀' in kw[0] and pd and all(v == 30 for v in pd.values())
if kind == 'callback':
    ok = ok and c['kernel'] == 0 and c['request.phase'] == 0
print(f'✓ 못 쓰는 Kind({kind})만 끄고 계속' if ok else f'✗ Kind({kind}) 못 씀 처리 기대와 다름')
PY
sed -n "/=== 검수/,/^$/p" stub.log | head -4
