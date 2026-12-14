#!/usr/bin/env python3
"""수집기 스텁 v10 — v9 + 재전송 규칙 (10-20, 계약 §1·§6b).

   v10 에서 더한 것
     - 받은 레코드를 --store 폴더에 (node.id, run.id) 별 파일로 저장하고 주기적으로 디스크에 내린다(fsync)
     - 봉투를 받으면 {"type":"resume","seq":N} — "이 run 은 N번까지 갖고 있다" 를 먼저 알려준다
       → 측정기는 N+1 번부터 스풀에서 보낸다. 스텁을 껐다 켜도 --store 를 읽어 N 을 이어 간다
     - 디스크에 내린 뒤 {"type":"ack","seq":M} — "M번까지 저장했다"
     - 같은 seq 가 다시 오면(재전송 겹침) 버리고 센다. seq 가 건너뛰면 검수기가 위반으로 잡는다
     - --slow ms : 레코드마다 일부러 늦게 처리 (수집기가 느릴 때 측정기가 멈추지 않는지 보는 시험용)
     - request.* 묶음 검사 (10-20 공지) — 줄 하나씩의 검수에 더해, 끝날 때 (request.id, ts) 로 묶어
       요청마다 prefill·decode 묶음이 왔는지, 묶음에 phase·arrival·first_token·last_token 이 다 있는지,
       시각 순서(arrival ≤ first_token ≤ last_token)·process.id 일치를 보고 TTFT·TPOT 중앙값을 찍는다

   (아래는 v9 설명)
   여러 run 을 연속으로 받아 offset_b 추이를 본다.

   측정기가 붙었다 끊길 때마다 한 run 으로 세고, 회차별 offset_b 를 모아
   마지막에 표로 보여준다. 시계 드리프트(한 방향으로 서서히 이동)와
   경로 비대칭(무작위로 튐)을 구분하는 데 쓴다.

   v3 와 같은 검수를 하되, 받은 레코드를 **한 줄도 빠짐없이** 그대로 찍는다.
   개수 요약만으로는 값이 맞는지 볼 수 없기 때문이다.

   측정기를 이 스텁에 연결하면 봉투·레코드 형식과 시계 핸드셰이크가 그대로 검사된다.
   출력에 offset_b 와 앵커 잔차가 표시되면 시계 규약까지 맞은 것이다.

   봉투를 받으면 time_probe 를 N번 보내 offset_b(호스트 간 시계 차이)를 잰다.
     T1 = 송신(수집기 realtime), T2 = 측정기가 답한 realtime, T3 = 수신(수집기 realtime)
     offset_b = T2 − (T1+T3)/2,  오차 ≤ RTT/2.  N번 중 RTT 최소인 것을 쓴다 (지터 제거).
   monotonic 오프셋도 같이 계산한다: 측정기 monotonic − 수집기 monotonic. 레코드 ts 를 수집기 monotonic 으로
   바로 옮길 수 있다 (봉투 앵커를 거치지 않음).
   사용: collector_stub_v10.py [port] [probes] [bind] [--max N] [--raw] [--runs N] [--store 폴더] [--slow ms]
           --max N   앞에서 N 줄만 찍는다 (기본: 전량)
           --raw     원본 JSON 을 그대로 찍는다
           --runs N  N 개의 연결을 받고 종료 (기본 1, 0 이면 Ctrl+C 까지 계속)
           --store D 받은 레코드 저장 폴더 (기본 ./store)
           --slow ms 레코드 하나마다 ms 만큼 늦게 처리
           --req-rows N  request.* 요청별 표에 정상 요청을 앞 N개만 (기본 10, 문제 있는 요청은 전부)
           --req-show N  끝에 request.* 원본 줄을 다시 보여줄 요청 수 (기본 1, 문제 있는 요청은 전부)
"""
import json, re, socket, sys, collections, time

port   = int(sys.argv[1]) if len(sys.argv) > 1 else 15317
NPROBE = int(sys.argv[2]) if len(sys.argv) > 2 else 5
BIND   = sys.argv[3] if len(sys.argv) > 3 and not sys.argv[3].startswith('-') else '127.0.0.1'
MAXLINE = None
if '--max' in sys.argv:
    MAXLINE = int(sys.argv[sys.argv.index('--max') + 1])
RAW = '--raw' in sys.argv
RUNS = 1
if '--runs' in sys.argv:
    RUNS = int(sys.argv[sys.argv.index('--runs') + 1])
STORE = sys.argv[sys.argv.index('--store') + 1] if '--store' in sys.argv else 'store'
SLOW = float(sys.argv[sys.argv.index('--slow') + 1]) / 1000 if '--slow' in sys.argv else 0.0
REQ_ROWS = int(sys.argv[sys.argv.index('--req-rows') + 1]) if '--req-rows' in sys.argv else 10   # 요청별 표에 찍을 정상 요청 수
REQ_SHOW = int(sys.argv[sys.argv.index('--req-show') + 1]) if '--req-show' in sys.argv else 1    # 원본 줄을 다시 보여줄 요청 수
ACK_EVERY = 0.2          # 초 — 이만큼마다 디스크에 내리고 ack

import os as _os0
_os0.makedirs(STORE, exist_ok=True)


class Stream:
    """(node.id, run.id) 하나의 저장 파일과 마지막 seq."""
    def __init__(self, node, run):
        safe = lambda x: ''.join(c if c.isalnum() or c in '-_.' else '_' for c in str(x))
        self.path = _os0.path.join(STORE, f'{safe(node)}__{safe(run)}.ndjson')
        self.last = 0; self.n = 0; self.dup = 0; self.gap = 0
        if _os0.path.exists(self.path):          # 스텁을 다시 켠 경우 — 이어 받는다
            with open(self.path, 'rb') as f:
                for line in f:
                    try:
                        q = json.loads(line).get('seq')
                    except ValueError:
                        continue
                    if isinstance(q, int):
                        self.last = max(self.last, q); self.n += 1
        self.f = open(self.path, 'ab')
        self.dirty = False

    def flush(self):
        if self.dirty:
            self.f.flush(); _os0.fsync(self.f.fileno()); self.dirty = False


streams = {}          # (node, run) → Stream
cur = None            # 지금 연결의 Stream
last_ack_t = 0.0
srv = socket.socket(); srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
srv.bind((BIND, port)); srv.listen(1)
print(f'[collector] listening on {BIND}:{port}', flush=True)

conn = None
buf = b''; env = None
by_metric = collections.Counter(); by_source = collections.Counter(); n = 0
ext_metrics = collections.Counter()
results = []           # (rtt, offset_b_real, offset_mono, t3_real - t3_mono)
pending = []           # 핸드셰이크 중 도착한 일반 레코드 줄 (나중에 처리)
req_raw = collections.defaultdict(list)   # request.id → [(번호, 레코드, 위반)] — 끝에 원본 줄로 다시 보여줌

def recv_line():
    """소켓에서 한 줄. 내부 버퍼 사용. 한동안 아무것도 안 오면 그사이 저장분을 ack 한다 (v10)."""
    global buf
    while b'\n' not in buf:
        try:
            chunk = conn.recv(65536)
        except socket.timeout:
            if cur is not None and cur.dirty:
                send_ack(force=True)
            continue
        if not chunk: return None
        buf += chunk
    line, buf = buf.split(b'\n', 1)
    return line

def handshake():
    """probe 하나 보내고 그 echo 를 받을 때까지 기다린 뒤 다음 — RTT 가 겹치지 않게."""
    for i in range(NPROBE):
        t1_real = time.clock_gettime_ns(time.CLOCK_REALTIME); t1_mono = time.clock_gettime_ns(time.CLOCK_MONOTONIC)
        conn.sendall(json.dumps({"type": "time_probe", "id": i}).encode() + b'\n')
        while True:
            line = recv_line()
            if line is None: return
            t3_real = time.clock_gettime_ns(time.CLOCK_REALTIME); t3_mono = time.clock_gettime_ns(time.CLOCK_MONOTONIC)
            if not line.strip(): continue
            obj = json.loads(line)
            if obj.get('type') != 'time_echo': pending.append(obj); continue
            if obj.get('id') != i: continue
            rtt = t3_real - t1_real
            off_real = obj['realtime_ns'] - (t1_real + t3_real) // 2
            off_mono = obj['monotonic_ns'] - (t1_mono + t3_mono) // 2
            results.append((rtt, off_real, off_mono, t3_real - t3_mono))
            print(f'  probe {i}: RTT {rtt/1e6:.3f} ms  offset_b(realtime) {off_real/1e6:+.3f} ms  offset(monotonic) {off_mono/1e6:+.3f} ms  echo 읽기오차 {obj.get("read_uncertainty_ns")} ns')
            break

# ── 검수 (tools/xsc_validate.py 로 분리 — 테스트 가능하게, 수집기와 공용) ──────
import os as _os, sys as _sys
_here = _os.path.dirname(_os.path.abspath(__file__))
_sys.path.insert(0, _here)
from validate import Validator, REQUIRED, DIM_KEYS, RequestBundles      # noqa: E402

_schema_path = _os.path.join(_here, 'schema.json')
validator = Validator(schema_path=_schema_path)
reqs = RequestBundles()        # request.* 묶음 검사 (run 마다 새로)
if validator.schema:
    print(f'[collector] schema.json 로드 — metric {len(validator.schema)}종')
else:
    print('[collector] schema.json 없음 — metric·unit 대조는 건너뜀')

def check_record(obj):
    return validator.check_record(obj)

def check_envelope(e):
    return validator.set_envelope(e)

def fmt_value(v):
    if isinstance(v, float):
        return f'{v:.6g}'
    if isinstance(v, int):
        return f'{v:,}'
    return str(v)[:40]


def dump_record(idx, obj, bad, force=False):
    """레코드 한 줄. 검수 결과를 앞에 표시하고, 위반이면 사유를 아래에 붙인다."""
    if not force and MAXLINE is not None and idx > MAXLINE:
        return
    if RAW:
        print(f'[{idx:5d}] {"✗" if bad else "✓"} {json.dumps(obj, ensure_ascii=False)}')
        return
    mark = '✗' if bad else '✓'
    m = obj.get('metric', '(없음)')
    val = fmt_value(obj.get('value'))
    unit = obj.get('unit', '')
    ts = obj.get('ts', '')
    dims = []
    for k in DIM_KEYS:
        if k in obj:
            dims.append(f'{k.replace(".id", "")}={obj[k]}')
    extra = []
    for k, v in obj.items():
        if k in REQUIRED or k in DIM_KEYS or k == 'ext':
            continue
        extra.append(f'{k}={fmt_value(v)}')
    ext_mark = ' [ext]' if obj.get('ext') else ''
    print(f'[{idx:5d}] {mark} {m:34s} {val:>16s} {unit:8s} ts={ts}'
          f'  {" ".join(dims)}{ext_mark}'
          + (f'  | {" ".join(extra)}' if extra else ''))
    for r in bad:
        print(f'         └ {r}')


def send_ack(force=False):
    global last_ack_t
    if cur is None:
        return
    now = time.monotonic()
    if force or now - last_ack_t >= ACK_EVERY:
        cur.flush()                                  # 디스크에 내린 **뒤에** ack
        try:
            conn.sendall(json.dumps({"type": "ack", "seq": cur.last}).encode() + b'\n')
        except OSError:
            pass
        last_ack_t = now


def handle(obj):
    global n
    sq = obj.get('seq')
    if cur is not None and isinstance(sq, int):
        if sq <= cur.last:                           # 재전송 겹침 — 이미 저장한 번호
            cur.dup += 1
            return
        if sq > cur.last + 1:
            cur.gap += sq - cur.last - 1
        cur.last = sq
    if cur is not None:
        cur.f.write(json.dumps(obj, ensure_ascii=False).encode() + b'\n'); cur.dirty = True; cur.n += 1
    if SLOW:
        time.sleep(SLOW)
    send_ack()
    n += 1
    by_metric[obj['metric']] += 1; by_source[obj.get('source', '?')] += 1
    if obj.get('ext'):
        ext_metrics[obj['metric']] += 1
    bad = check_record(obj)
    reqs.add(obj)
    m = obj.get('metric')
    if isinstance(m, str) and m.startswith('request.') and obj.get('request.id') is not None:
        req_raw[obj['request.id']].append((n, obj, bad))     # 끝에 요청별 원본 줄을 다시 보여주려고
    dump_record(n, obj, bad)


def request_report():
    """request.* 묶음 요약 · 요청별 표 · 원본 줄 — 요약의 마지막에 (시험 스크립트가 이 절부터 끝까지 보여준다)."""
    print('\n=== request.* 묶음 (요청마다 prefill·decode, 계약 §3b) ===')
    for line in reqs.summary_lines():
        print(line)
    if reqs.lines:
        if getattr(cur, 'resume_at', 0):
            print('  (이전 연결분은 저장 파일에서 읽어 합쳐 검사함 — 끊김에 걸친 요청도 요청 단위로 봄)')
        print(f'\n=== request.* 요청별 (줄마다 ✓ 왔음 · ✗ 빠짐, 정상 요청은 앞 {REQ_ROWS}개만 · --req-rows N) ===')
        for line in reqs.table_lines(REQ_ROWS):
            print(line)
        # 원본 줄 — 측정기가 실제로 보낸 request.* 줄을 요청 단위로 묶어서 다시 보여준다 (grep 없이 바로 보게, 10-20)
        #   앞 REQ_SHOW 개 요청 + 문제 있는 요청 전부
        bad_ids = reqs.problem_ids()
        order = list(req_raw.keys())
        show = order[:REQ_SHOW] + [r for r in order[REQ_SHOW:] if r in bad_ids]
        print(f'\n=== request.* 원본 줄 — 측정기가 보낸 그대로 (앞 {REQ_SHOW}개 요청 + 문제 있는 요청 · --req-show N) ===')
        first = True
        for rid in show:
            lines = req_raw[rid]
            tag = '✗ 문제 있음' if rid in bad_ids else '✓'
            note = '  (이번 연결에서 받은 첫 요청)' if first and getattr(cur, 'resume_at', 0) else ''
            first = False
            print(f'  ── request.id={rid}  {len(lines)}줄  {tag}{note}')
            cur_ts = None
            for idx, o, b in lines:
                if o.get('ts') != cur_ts:
                    cur_ts = o.get('ts')
                    ph = reqs.b.get((rid, cur_ts), {}).get('request.phase')
                    print(f'     ({"prefill" if ph == 0 else "decode" if ph == 1 else "phase ?"} 묶음 — ts={cur_ts})')
                dump_record(idx, o, b, force=True)


history = []          # (run, 시각, RTT최소, 최소표본, 중앙값, 하위25%중앙)


def report(run_no):
    import statistics as _st
    print(f'\n=== 요약: 레코드 {n}건 ===  소스별: {dict(by_source)}  메트릭 종류: {len(by_metric)}')
    for m, c in sorted(by_metric.items()):
        print(f'    {c:6d}  {m}')
    if ext_metrics:
        print(f'\n  확장(ext) {sum(ext_metrics.values())}건 — 스키마 밖이므로 이름 대조 제외')
        for m, c in ext_metrics.most_common():
            print(f'    {c:6d}  {m}')

    print('\n=== 검수 ===')
    violations = validator.violations
    samples = validator.samples
    if violations:
        print(f'  위반 {sum(violations.values())}건 / {len(violations)}종')
        for reason, cnt in violations.most_common():
            print(f'\n  ✗ {reason}   ({cnt}건)')
            print(f'      예: {json.dumps(samples[reason], ensure_ascii=False)[:220]}')
    else:
        print('  ✓ 레코드·envelope 형식 위반 없음')
    for reason, cnt in getattr(validator, 'warnings', {}).items():     # 11-05: 위반은 아님
        print(f'  ⚠ {reason}   ({cnt}건)')

    if not results:
        print('\n[!] time_echo 없음 — 측정기가 핸드셰이크를 지원하지 않음')
        request_report()
        return

    # ── 이상치 제거 ──────────────────────────────────────────────────
    # RTT 가 그 세션 최소의 OUTLIER_X 배를 넘으면 버린다. 그 순간 망이 막힌 것이고,
    # 왕복이 비대칭이 되어 offset 이 크게 틀어진다 (실측: RTT 4배일 때 offset 3배 이탈).
    # 절대값이 아니라 비율로 잡아야 LAN 과 터널에 같은 규칙이 통한다.
    OUTLIER_X = 2.0
    all_rtt_min = min(r[0] for r in results)
    kept = [r for r in results if r[0] <= all_rtt_min * OUTLIER_X]
    dropped = len(results) - len(kept)

    rtts  = [r[0] / 1e6 for r in kept]
    reals = [r[1] / 1e6 for r in kept]
    monos = [r[2] / 1e6 for r in kept]
    pairs = sorted(kept)
    min_rtt, min_real = pairs[0][0] / 1e6, pairs[0][1] / 1e6

    print('\n=== offset_b ===')
    print(f'  표본 {len(results)}개 중 {len(kept)}개 채택  '
          f'(RTT > 최소×{OUTLIER_X:g} 인 {dropped}개 제외)')
    print(f'  RTT {min(rtts):.2f} ~ {max(rtts):.2f} ms')
    if dropped:
        out = [r[0] / 1e6 for r in results if r[0] > all_rtt_min * OUTLIER_X]
        print(f'  제외된 RTT: {[round(x, 2) for x in sorted(out)]} ms')

    print(f'\n  [RTT 최소 표본]      offset_b = {min_real:+.3f} ms   오차 상한 ±{min_rtt/2:.3f} ms')
    med = q_med = None
    if len(kept) >= 3:
        med = _st.median(reals); sd = _st.stdev(reals)
        print(f'  [중앙값]             offset_b = {med:+.3f} ms   표준편차 {sd:.3f} ms'
              f' → 평균의 오차 ±{sd/len(kept)**0.5:.3f} ms')
        k = max(3, len(kept) // 4)
        q_med = _st.median([p[1] / 1e6 for p in pairs[:k]])
        print(f'  [RTT 하위 {k}개 중앙값] offset_b = {q_med:+.3f} ms   ← 권장')
        print(f'                       산포 {max(reals)-min(reals):.3f} ms')

    print(f'\n  offset(monotonic)  = {_st.median(monos):+.3f} ms   (레코드 ts 환산용, 중앙값)')
    if env:
        c = env['clock']; env_rm = c['realtime_ns'] - c['monotonic_ns']
        resid = env_rm - (pairs[0][3] + (pairs[0][1] - pairs[0][2]))
        print(f'  envelope 앵커 정합 잔차: {resid/1e6:+.3f} ms')

    history.append((run_no, time.strftime('%H:%M:%S'), min(rtts), min_real, med, q_med, dropped))

    request_report()


def run_once(run_no):
    """측정기 한 대를 받아 끝날 때까지 처리한다."""
    global conn, buf, env, n, results, pending, cur, last_ack_t
    global by_metric, by_source, ext_metrics, reqs, req_raw
    cur = None
    reqs = RequestBundles()
    req_raw = collections.defaultdict(list)

    conn, peer = srv.accept()
    conn.settimeout(ACK_EVERY)
    print(f'\n{"="*70}\n[run {run_no}] 측정기 연결: {peer[0]}:{peer[1]}', flush=True)

    buf = b''; env = None; n = 0
    results = []; pending = []
    validator.violations.clear(); validator.samples.clear(); validator.warnings.clear()
    validator.metric_units.clear(); validator.declared_devices.clear()
    validator.enabled_sources.clear(); validator.env = None
    by_metric = collections.Counter(); by_source = collections.Counter()
    ext_metrics = collections.Counter()

    while True:
        line = recv_line()
        if line is None:
            break
        if not line.strip():
            continue
        obj = json.loads(line)
        if obj.get('type') == 'envelope':
            env = obj
            print('\n=== envelope 수신 ===  run.id', env.get('run.id'),
                  ' node', env.get('node.id'),
                  ' host', env.get('host', {}).get('hostname'),
                  ' machine', (env.get('host', {}).get('machine_id') or '')[:8],
                  ' measurer', env.get('measurer.version'))
            check_envelope(env)
            key = (env.get('node.id'), env.get('run.id'))
            if key not in streams:
                streams[key] = Stream(*key)
            cur = streams[key]
            cur.resume_at = cur.last                       # 이번 연결은 여기 다음부터 받는다
            cur.dup = 0
            validator.last_seq[env.get('run.id')] = cur.last
            if cur.last and not reqs.lines:              # 스텁을 다시 켠 경우 — 저장 파일의 request.* 줄도 묶음 검사에 넣는다 (묶음이 끊김 전후로 갈려도 요청 단위로 본다)
                with open(cur.path, 'rb') as f:
                    for line in f:
                        try:
                            reqs.add(json.loads(line))
                        except ValueError:
                            pass
            handshake()                                  # 시계 핸드셰이크 먼저 — 측정기는 resume 전에는 레코드를 안 보낸다
            conn.sendall(json.dumps({"type": "resume", "seq": cur.last}).encode() + b'\n')
            print(f'  → resume {cur.last} (이 run 을 {cur.last}번까지 보유, 저장 {cur.path})', flush=True)
            if MAXLINE != 0:
                print(f'\n=== 레코드 (전량 출력{"" if MAXLINE is None else f", 앞 {MAXLINE}줄"}) ===')
            for o in pending:
                handle(o)
            pending.clear()
            continue
        if obj.get('type') == 'time_echo':
            continue
        handle(obj)

    if cur is not None:
        send_ack(force=True)
    conn.close()
    report(run_no)
    if cur is not None:
        r0 = getattr(cur, 'resume_at', 0)
        got = cur.last - r0
        nv = sum(validator.violations.values())
        print(f'\n=== seq ===')
        if r0:
            print(f'  이번 연결에서 받음: {r0 + 1} ~ {cur.last} ({got}건, 검수 위반 {nv}건, 재전송 겹침 버림 {cur.dup}건)'
                  f'  ← 끊긴 동안 측정기 스풀에 있던 것부터 이어 받음')
            print(f'  이전 연결까지: 1 ~ {r0} ({r0}건) — 저장 파일에서 이어 봄')
        else:
            print(f'  이번 연결에서 받음: 1 ~ {cur.last} ({got}건, 검수 위반 {nv}건)')
        print(f'  합쳐서 (저장 파일 기준): 저장 {cur.n}건 · 마지막 seq {cur.last} · 빠진 번호 {cur.gap}개'
              + ('  ✓ 1번부터 빠짐 없음' if cur.gap == 0 and cur.n == cur.last else '  ✗ 빠짐 또는 중복 있음'))
        print(f'  받은 레코드 전체는 여기에 (한 줄 = 레코드 하나, JSON): {_os0.path.abspath(cur.path)}', flush=True)


_i = 0
while RUNS == 0 or _i < RUNS:
    _i += 1
    try:
        run_once(_i)
    except (ConnectionError, OSError) as e:
        print(f'[run {_i}] 연결 오류: {e}')
    except KeyboardInterrupt:
        break

if len(history) > 1:
    import statistics as _st
    print(f'\n\n{"="*70}\n=== 회차별 offset_b 추이 ===')
    print(f'  {"run":>4}  {"시각":>8}  {"RTT최소":>9}  {"최소표본":>10}  {"중앙값":>10}  {"하위25%":>10}  {"제외":>4}')
    for h in history:
        med = f'{h[4]:+.3f}ms' if h[4] is not None else '-'
        qmd = f'{h[5]:+.3f}ms' if h[5] is not None else '-'
        print(f'  {h[0]:>4}  {h[1]:>8}  {h[2]:>7.2f}ms  {h[3]:>+9.3f}ms  {med:>10}  {qmd:>10}  {h[6]:>4}')
    meds = [h[4] for h in history if h[4] is not None]
    if len(meds) > 1:
        print(f'\n  중앙값 기준 회차 간 범위: {max(meds)-min(meds):.3f} ms')
        print(f'  첫 회차 → 마지막 회차: {meds[-1]-meds[0]:+.3f} ms')
        mins = [h[3] for h in history]
        print(f'  최소표본 기준 범위: {max(mins)-min(mins):.3f} ms,  표준편차 {_st.stdev(mins):.3f} ms'
              if len(mins) > 1 else '')
        print('  → 한 방향으로 움직이면 시계 드리프트, 무작위로 튀면 경로 비대칭')
