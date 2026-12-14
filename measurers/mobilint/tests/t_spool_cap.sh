#!/bin/bash
# 시험 7 (10-30): 스풀 크기 상한 — 측정을 멈추는 측정기 쪽 사유
#   기대: 수집기 없이 돌리다 스풀이 --spool-disk-max-mb 0.05 --spool-compress none (약 52 KB)를 넘으면 측정을 끝냄 → 종료 코드 4 · 스풀 번호 빠짐 없음
#   옵션 이름은 측정기마다 다를 수 있음 — '스풀 전체 상한' 옵션으로 바꿔 돌릴 것 (예: 모빌린트 측정기는 --spool-max-mb 가 파일 나눔 크기, 전체 상한은 --spool-disk-max-mb, 11-12)
K=$(cd "$(dirname "$0")/.." && pwd); D=$(mktemp -d); cd $D
python3 $K/mobilint_measurer.py 127.0.0.1 15417 100000 nodeA --interval 0.01 --reconnect 0.5 --linger 0 --spool-disk-max-mb 0.05 --spool-compress none > m.log 2>&1; RC=$?
echo "--- 측정기 (종료 코드 $RC)"; grep -E "측정 |✗" m.log
python3 - <<'PY'
import json,glob,os
f=glob.glob('spool/*.ndjson')[0]; lines=open(f).read().splitlines()[1:]
seqs=[json.loads(l)['seq'] for l in lines]
print(f'--- 스풀: {os.path.getsize(f)} 바이트 · 레코드 {len(seqs)} · 마지막 seq {max(seqs)} · 빠진 번호 {max(seqs)-len(set(seqs))}')
PY
[ "$RC" = 4 ] && grep -q "상한 --spool-disk-max-mb" m.log && echo "✓ 스풀 상한에서 측정을 끝냄 (종료 코드 4)" || echo "✗ 스풀 상한이 동작하지 않음"
