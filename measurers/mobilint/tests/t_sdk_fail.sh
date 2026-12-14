#!/bin/bash
# 시험 7 (11-05, 계약 §6d S1 · S2): SDK 열기 실패 — 측정기가 끝나지 않고 끝까지 돌아야 함
#   XSC_FAKE_FAIL=sdk 로 SDK 열기를 일부러 실패시킴 (자기 측정기는 SDK 를 못 찾게 하는 방법으로 같은 상황을 만들 것)
#   기대: 회수 끝까지 돌고 종료 코드 0 · 봉투 adapters.disabled 에 'SDK 사용 불가' 사유 · 수집기 seq 빠짐 0 ·
#         검수 위반 0 (빈 devices[] 는 사유가 있으면 경고)
#   스풀이 zstd(.ndjson.zst)여도 봉투를 읽음 (11-12, python zstandard 또는 zstd 명령) — XSC_SPOOL_COMPRESS=none 으로 돌리지 않아도 됨
K=$(cd "$(dirname "$0")/.." && pwd); D=$(mktemp -d); cd $D
python3 $K/collector_stub_v10.py 15418 5 --max 0 > stub.log 2>&1 & SP=$!
sleep 0.5
XSC_FAKE_FAIL=sdk python3 $K/mobilint_measurer.py 127.0.0.1 15418 40 nodeA --kinds poll --interval 0.05 > m.log 2>&1; RC=$?
sleep 0.5; kill $SP 2>/dev/null; sleep 0.3
echo "--- 측정기 (종료 코드 $RC)"; grep -E "SDK|측정 |⚠|✗" m.log
python3 - "$RC" <<'PY'
import json, glob, sys   # 봉투는 측정기 스풀 첫 줄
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
rc = int(sys.argv[1]); f = glob.glob('store/*.ndjson')[0]; L = [json.loads(l) for l in open(f)]
env = [spool_envelope()]; recs = [x for x in L if 'seq' in x]
seqs = [r['seq'] for r in recs]; why = [d['reason'] for d in (env[0].get('adapters.disabled', []) if env else [])]
rounds = sum(1 for r in recs if r['metric'] == 'profiler.clock.offset')
print(f'봉투 disabled 사유: {why}')
print(f'레코드 {len(recs)} · profiler.clock.offset {rounds}회 · 빠진 번호 {max(seqs) - len(set(seqs)) if seqs else "?"}')
ok = rc == 0 and any('SDK 사용 불가' in w for w in why) and rounds == 40 and seqs and max(seqs) == len(set(seqs))
print('✓ SDK 실패에도 끝까지 돌고 사유를 알림 (종료 코드 0)' if ok else '✗ SDK 실패 처리 기대와 다름')
PY
sed -n "/=== 검수/,/^$/p" stub.log | head -6
