#!/usr/bin/env python3
"""validate — 레코드·envelope 규격 검수 (수집기 스텁과 진짜 수집기가 함께 쓴다)

   검수를 스크립트에서 떼어낸 이유: 검사가 고장나도 아무도 모르기 때문이다.
   위반이 있어도 "통과"라고 나오니 조용히 틀린다. 모듈로 분리해야 테스트할 수 있고,
   나중에 수집기가 같은 코드를 쓴다.

   사용:
     v = Validator(schema_path="schema.json")
     v.set_envelope(env_obj)                 # devices[]·adapters.enabled 를 학습
     bad = v.check_record(rec)               # 위반 사유 리스트 (없으면 빈 리스트)
     print(v.violations, v.samples)          # 누적 집계
"""
import collections
import json
import os
import re

REQUIRED = ['metric', 'value', 'unit', 'ts', 'run.id', 'source', 'seq']   # seq: 10-20 추가 (계약 §1·§6b)
DIM_KEYS = ['device.id', 'cpu.id', 'core.id', 'socket.id', 'process.id', 'thread.id', 'request.id',
            'queue.id', 'correlation.id']
EVENT_METRICS = {'kernel', 'copy', 'api', 'alloc', 'sync'}
# 흔한 오타 — 점(.) 대신 밑줄(_) 을 쓰면 수집기가 못 읽는다
TYPO = {'device_id': 'device.id', 'process_id': 'process.id', 'core_id': 'core.id',
        'run_id': 'run.id', 'queue_id': 'queue.id', 'correlation_id': 'correlation.id',
        'timestamp': 'ts', 'time': 'ts', 'metric_name': 'metric'}
# monotonic 은 부팅 후 경과(ns) — 1e17 을 넘으면 realtime 을 넣은 것
REALTIME_LIKE = 10 ** 17
DEVICE_KINDS = {'gpu', 'npu', 'cpu'}


def load_schema(path):
    """schema.json → (metric → {unit, kind, units}, metric → 허용 키 집합). 없으면 빈 dict.

       폴링형(Gauge)은 metric 당 unit 이 하나다.
       사건형(Event)은 **필드마다 다르다** — alloc.start=ns / alloc.size=By.
       레코드의 unit 은 그 레코드 value 가 무엇인지를 말하므로 하나로 고정할 수 없고,
       **그 metric 의 필드들이 쓰는 unit 집합 안에** 있어야 한다(`units`).
       첫 필드의 unit 만 남기면 alloc 처럼 첫 필드가 ns 인 metric 에서 By 가 틀린
       것으로 걸린다 (sglang 실측 2,575건).
    """
    schema, keys = {}, {}
    if not path or not os.path.exists(path):
        return schema, keys
    for f in json.load(open(path, encoding='utf-8')):
        m = f['metric']
        schema.setdefault(m, {'unit': f['unit'], 'kind': f['kind'], 'units': set(), 'required': set()})
        # 10-20: 시트 '함께 넣어야 하는 키' 열 → 레코드마다 이 키들이 있어야 한다 (계약 §3)
        schema[m]['required'] |= set(f.get('required_keys') or [])
        keys.setdefault(m, set()).add(f['key'])
        if f['unit']:
            schema[m]['units'].add(f['unit'])
        if f['kind'] == 'Gauge':
            schema[m]['unit'] = f['unit']
    return schema, keys


class Validator:
    def __init__(self, schema_path=None, schema=None, schema_keys=None):
        if schema is not None:
            self.schema, self.schema_keys = schema, (schema_keys or {})
        else:
            self.schema, self.schema_keys = load_schema(schema_path)
        self.violations = collections.Counter()
        self.samples = {}
        self.warnings = collections.Counter()   # 11-05: 위반은 아니지만 알려야 하는 것 (예: SDK 실패로 빈 devices[])
        self.metric_units = {}
        self.declared_devices = set()
        self.enabled_sources = set()
        self.node_id = None
        self.machine_id = None
        self.env = None
        self._cur = []
        self.last_seq = {}          # run.id → 마지막으로 받은 seq (재연결에도 이어짐)

    # ── 내부 ────────────────────────────────────────────────────────────
    def _flag(self, reason, obj):
        self.violations[reason] += 1
        self.samples.setdefault(reason, obj)
        self._cur.append(reason)

    def _warn(self, reason, obj):
        self.warnings[reason] += 1
        self.samples.setdefault(reason, obj)

    # ── envelope ────────────────────────────────────────────────────────
    def set_envelope(self, e):
        """envelope 을 검사하고 devices[]·adapters.enabled 를 학습한다."""
        self._cur = []
        self.env = e
        for k in ['type', 'schema', 'run.id', 'node.id', 'measurer.version', 'host', 'clock', 'devices']:
            if k not in e:
                self._flag(f'envelope 필수 키 없음: {k}', e)
        # 노드 식별 — 다중 노드에서 수집기는 (node.id, run.id) 로 세션을 구분하고,
        # device.id 는 노드 안에서만 유일하므로 노드 축이 없으면 디바이스가 섞인다.
        if 'node.id' in e and not (isinstance(e['node.id'], str) and e['node.id'].strip()):
            self._flag('envelope node.id 가 비어 있음 — 노드 라벨(비우면 hostname)', e)
        h = e.get('host', {})
        for k in ['hostname', 'kernel', 'timezone', 'boot_id', 'machine_id']:
            if not h.get(k):
                self._flag(f'envelope host.{k} 가 비어 있음', e)
        c = e.get('clock', {})
        for k in ['monotonic_ns', 'realtime_ns', 'read_uncertainty_ns', 'offset_a']:
            if k not in c:
                self._flag(f'envelope clock.{k} 없음', e)
        if isinstance(c.get('monotonic_ns'), int) and c['monotonic_ns'] > REALTIME_LIKE:
            self._flag('envelope clock.monotonic_ns 가 realtime 으로 보임', e)
        if isinstance(c.get('realtime_ns'), int) and c['realtime_ns'] < REALTIME_LIKE:
            self._flag('envelope clock.realtime_ns 가 monotonic 으로 보임', e)
        if isinstance(c.get('read_uncertainty_ns'), int) and c['read_uncertainty_ns'] > 1_000_000:
            self._flag(f'envelope 앵커 읽기 오차가 1ms 초과: {c["read_uncertainty_ns"]} ns '
                       f'— 두 값을 같은 순간에 읽지 않은 것', e)
        devs = e.get('devices', [])
        if not devs:
            # 11-05 (계약 §6d S2): SDK 가 안 열려 장치를 못 찾았고 그 사유가 봉투에 있으면 위반이 아니라 경고 —
            # 측정기는 계속 돌며 '왜 값이 없는지' 를 알리고 있는 것. 사유 없이 비어 있으면 그대로 위반
            sdk_down = [d for d in e.get('adapters.disabled', [])
                        if isinstance(d, dict) and 'SDK 사용 불가' in str(d.get('reason', ''))]
            if sdk_down:
                self._warn('envelope devices[] 가 비어 있음 — SDK 사용 불가 사유 있음 (경고)', e)
            else:
                self._flag('envelope devices[] 가 비어 있음', e)
        for d in devs:
            if isinstance(d.get('device.id'), int):
                self.declared_devices.add(d['device.id'])
            kind = d.get('kind')
            if kind not in DEVICE_KINDS:
                self._flag(f'envelope devices[] 에 디바이스가 아닌 항목: kind="{kind}" '
                           f'— 소스 설정은 adapters.diagnostics 로', d)
                continue
            for k in ['device.id', 'kind', 'vendor', 'model']:
                if k not in d:
                    self._flag(f'envelope devices[] 에 {k} 없음  [kind={kind}]', d)
            # CPU 는 호스트에 하나뿐이고 device.id 가 고정이라 uuid 가 필요 없다.
            # 카드 형태(gpu·npu)만 요구한다 — 그쪽은 벤더 번호가 문맥마다 달라진다.
            if kind in ('gpu', 'npu') and not d.get('uuid') and not d.get('bdf'):
                self._flag(f'envelope devices[] 에 uuid(또는 bdf) 없음 '
                           f'— 번호로는 조인할 수 없다  [kind={kind}]', d)
        for s in e.get('adapters.enabled', []):
            self.enabled_sources.add(s)
        self.node_id = e.get('node.id')
        self.machine_id = h.get('machine_id')
        return list(self._cur)

    # ── 레코드 ──────────────────────────────────────────────────────────
    def check_record(self, obj):
        """이 레코드의 위반 사유 리스트를 돌려준다 (없으면 빈 리스트)."""
        self._cur = []
        m = obj.get('metric', '(metric 없음)')

        # 1) 필수 키
        for k in REQUIRED:
            if k not in obj:
                self._flag(f'필수 키 없음: {k}  [{m}]', obj)

        # 2) 오타로 보이는 키
        for k in obj:
            if k in TYPO:
                self._flag(f'키 이름 오류: "{k}" → "{TYPO[k]}" 여야 함  [{m}]', obj)

        # 3) 타입
        if 'ts' in obj and not isinstance(obj['ts'], int):
            self._flag(f'ts 가 정수가 아님: {type(obj["ts"]).__name__}  [{m}]', obj)
        # None 은 아래 5) 에서 더 구체적으로 잡는다 — 같은 문제를 두 번 세면
        # 위반 집계가 부풀려지고, 고칠 곳이 둘인 것처럼 보인다.
        if 'value' in obj and obj['value'] is not None \
                and not isinstance(obj['value'], (int, float, str)):
            self._flag(f'value 가 스칼라가 아님: {type(obj["value"]).__name__}  [{m}]', obj)
        if 'unit' in obj and not isinstance(obj['unit'], str):
            self._flag(f'unit 이 문자열이 아님  [{m}]', obj)

        # 3b) seq — run 안에서 1부터 1씩 증가하는 레코드 번호 (계약 §1 재전송, 10-20)
        #     수집기는 같은 seq 를 두 번 받으면 버리고(재전송 중복), 건너뛰면 빠진 구간이 있는 것
        sq = obj.get('seq')
        if 'seq' in obj:
            if not isinstance(sq, int) or isinstance(sq, bool) or sq < 1:
                self._flag(f'seq 가 1 이상의 정수가 아님: {sq!r}  [{m}]', obj)
            else:
                run = obj.get('run.id')
                prev = self.last_seq.get(run, 0)
                if sq > prev + 1:
                    self._flag(f'seq 건너뜀 — 빠진 구간 있음 ({prev} 다음에 {sq})', obj)
                elif sq <= prev:
                    self._flag(f'seq 가 이전 이하 — 중복 또는 역행 ({prev} 다음에 {sq})', obj)
                self.last_seq[run] = max(prev, sq)

        # 4) ts 가 monotonic 인가
        if isinstance(obj.get('ts'), int) and not isinstance(obj.get('ts'), bool):
            if obj['ts'] > REALTIME_LIKE:
                self._flag(f'ts 가 monotonic 이 아님 (realtime 으로 보임): {obj["ts"]}  [{m}]', obj)
            elif obj['ts'] <= 0:
                self._flag(f'ts 가 0 이하: {obj["ts"]}  [{m}]', obj)

        # 5) value 가 비었는가 — 값이 없으면 레코드를 만들지 않아야 한다
        if obj.get('value') is None:
            self._flag(f'value 가 null — 값이 없으면 레코드를 만들지 않는다  [{m}]', obj)

        # 6) unit 일관성 — 같은 metric 이 다른 unit 으로 오면 둘 중 하나가 틀린 것
        if 'unit' in obj and 'metric' in obj:
            prev = self.metric_units.setdefault(m, obj['unit'])
            if prev != obj['unit']:
                self._flag(f'같은 metric 에 unit 이 두 가지: "{prev}" vs "{obj["unit"]}"  [{m}]', obj)

        # 6b) 스키마 대조 — ext:true 는 스키마 밖 확장이므로 이름 대조에서 제외한다
        if self.schema and isinstance(m, str) and not obj.get('ext'):
            if m not in self.schema:
                self._flag(f'스키마에 없는 metric: "{m}" — 시트의 이름을 그대로 써야 함', obj)
            else:
                got = obj.get('unit')
                if self.schema[m]['kind'] == 'Event':
                    # 사건형: 그 metric 의 필드들이 쓰는 unit 중 하나여야 한다.
                    # 계약 §7 — value 는 구간(ns) 또는 크기(By). 둘 다 허용하되
                    # 엉뚱한 단위(sec 등)는 잡는다
                    ok = self.schema[m].get('units') or set()
                    if got and ok and got not in ok:
                        self._flag(f'unit 이 스키마에 없는 값: "{got}" — '
                                   f'{sorted(ok)} 중 하나여야 함  [{m}]', obj)
                else:
                    want = self.schema[m]['unit']
                    if want and got is not None and got != want:
                        self._flag(f'unit 이 스키마와 다름: "{got}" → "{want}" 여야 함  [{m}]', obj)
                # 함께 넣어야 하는 키 (10-20) — 없으면 수집기가 레코드끼리 잇지 못한다
                #   api↔kernel 은 (process.id, correlation.id), request.* 묶음은 (process.id, request.id)
                for k in sorted(self.schema[m].get('required') or ()):
                    if k not in obj:
                        self._flag(f'함께 넣어야 하는 키 없음: {k}  [{m}]', obj)
                if self.schema[m]['kind'] == 'Event':
                    known = self.schema_keys.get(m, set()) | set(REQUIRED) | {'ext'}
                    for k in obj:
                        if k not in known and k not in DIM_KEYS and not k.startswith('xsc.'):
                            self._flag(f'스키마에 없는 키: "{k}"  [{m}]', obj)

        # 6c) request.phase 는 열거값 — prefill = 0, decode = 1 (10-20 확정)
        if m == 'request.phase' and obj.get('value') not in (0, 1):
            self._flag(f'request.phase 는 0(prefill) 또는 1(decode) 이어야 함: {obj.get("value")!r}', obj)

        # 7) 차원이 이름에 박혀 있는가
        if isinstance(m, str) and re.search(r'\.(core|cpu|socket|device|gpu|npu)\d+\.', m):
            self._flag(f'차원이 metric 이름에 들어감 — 별도 키로 내야 함  [{m}]', obj)

        # 8) device.id (envelope 선언과 대조)
        d = obj.get('device.id')
        if d is not None:
            if not isinstance(d, int) or isinstance(d, bool):
                self._flag(f'device.id 가 정수가 아님  [{m}]', obj)
            elif self.declared_devices and d not in self.declared_devices:
                self._flag(f'device.id {d} 가 envelope devices[] 에 없음  [{m}]', obj)

        # 9) run.id 일치
        if self.env and obj.get('run.id') != self.env.get('run.id'):
            self._flag(f'run.id 가 envelope 과 다름  [{m}]', obj)

        # 10) source 가 adapters.enabled 에 있는가
        #     "daemon" 은 예외 — profiler.* 는 어댑터가 아니라 측정기 자신이 내는 값이다
        src = obj.get('source')
        if self.enabled_sources and src not in self.enabled_sources and src != 'daemon':
            self._flag(f'source "{src}" 가 adapters.enabled 에 없음  [{m}]', obj)

        # 11) 사건 기록 필수 항목
        if m in EVENT_METRICS:
            st, en = obj.get(f'{m}.start'), obj.get(f'{m}.end')
            if st is None: self._flag(f'사건 기록에 {m}.start 없음', obj)
            if en is None: self._flag(f'사건 기록에 {m}.end 없음', obj)
            if 'process.id' not in obj: self._flag(f'사건 기록에 process.id 없음  [{m}]', obj)
            if isinstance(st, int) and isinstance(en, int):
                if en < st:
                    self._flag(f'{m}.end < {m}.start  [{m}]', obj)
                if 'ts' in obj and obj['ts'] != st:
                    self._flag(f'ts 가 {m}.start 와 다름 — 사건 기록의 ts 는 시작 시각  [{m}]', obj)

        return list(self._cur)


# ── request.* 묶음 검사 (10-20, 계약 §3b) ──────────────────────────────────
# 줄 하나의 검수(check_record)로는 "묶음이 제대로 왔는가"를 볼 수 없다.
#   묶음 = 같은 (request.id, ts) 의 request.* 줄들. phase 마다 묶음 하나 (0=prefill, 1=decode).
#   요청 하나 = prefill 묶음 (필수) + decode 묶음 (출력 토큰이 2개 이상일 때)
REQ_LINES = ('request.phase', 'request.arrival', 'request.first_token', 'request.last_token')


class RequestBundles:
    """request.* 줄을 모아 묶음·요청 단위로 검사한다. add() 로 넣고 check() 로 결과를 받는다."""

    def __init__(self):
        self.lines = 0
        self.b = collections.defaultdict(dict)           # (request.id, ts) → {metric: value}
        self.pids = collections.defaultdict(set)         # (request.id, ts) → {process.id}
        self.dup_line = collections.Counter()            # 같은 묶음에 같은 metric 이 두 번

    def add(self, obj):
        m = obj.get('metric')
        if not isinstance(m, str) or not m.startswith('request.'):
            return
        rid, ts = obj.get('request.id'), obj.get('ts')
        if rid is None or not isinstance(ts, int):
            return                                       # 키 없음은 check_record 가 이미 잡는다
        self.lines += 1
        k = (rid, ts)
        if m in self.b[k]:
            self.dup_line[k] += 1
        self.b[k][m] = obj.get('value')
        self.pids[k].add(obj.get('process.id'))

    def check(self):
        """반환 dict: requests·bundles·prefill·decode·both·decode_없음·ttft_ms·tpot_ms·problems(Counter)·samples"""
        problems = collections.Counter()
        samples = {}

        def flag(reason, k):
            problems[reason] += 1
            samples.setdefault(reason, {'request.id': k[0], 'ts': k[1], **self.b[k]})

        per_req = collections.defaultdict(list)          # request.id → [(ts, phase, bundle)]
        for k, b in self.b.items():
            ph = b.get('request.phase')
            if ph not in (0, 1):
                flag('묶음에 request.phase 줄 없음(또는 0/1 아님) — phase 를 모르면 묶음을 쓸 수 없음', k)
            for m in REQ_LINES:
                if m not in b and m != 'request.phase':
                    flag(f'묶음에 {m} 줄 없음', k)
            if len(self.pids[k]) > 1:
                flag('한 묶음 안에서 process.id 가 다름 — 같은 요청의 줄은 process.id 가 같아야 함', k)
            if self.dup_line.get(k):
                flag('한 묶음에 같은 metric 줄이 두 번', k)
            a, f, l = b.get('request.arrival'), b.get('request.first_token'), b.get('request.last_token')
            if all(isinstance(x, int) for x in (a, f, l)):
                if not a <= f <= l:
                    flag('시각 순서 어긋남 — arrival ≤ first_token ≤ last_token 이어야 함', k)
                if ph == 0 and not a <= k[1] <= f:
                    flag('prefill 묶음의 ts 는 prefill 시작 — arrival ≤ ts ≤ first_token 이어야 함', k)
                if ph == 1 and k[1] != f:
                    flag('decode 묶음의 ts 는 decode 시작(= first_token) 이어야 함', k)
                q = b.get('request.queue.duration')
                if ph == 0 and isinstance(q, int) and not 0 <= q <= k[1] - a:
                    flag('queue.duration 이 (prefill 시작 − arrival) 보다 큼', k)
            tc = b.get('request.token.count')
            if tc is not None and (not isinstance(tc, int) or isinstance(tc, bool) or tc < 0):
                flag('token.count 가 0 이상의 정수가 아님', k)
            per_req[k[0]].append((k[1], ph, b))

        ttft, tpot = [], []
        both = pre = dec = no_dec = 0
        for rid, lst in per_req.items():
            phases = [p for _, p, _ in lst]
            p0 = [b for _, p, b in lst if p == 0]
            p1 = [b for _, p, b in lst if p == 1]
            pre += len(p0); dec += len(p1)
            if not p0:
                flag('요청에 prefill 묶음(phase 0) 없음', (rid, lst[0][0]))
            if len(p0) > 1 or len(p1) > 1:
                flag('같은 요청에 같은 phase 묶음이 둘 이상', (rid, lst[0][0]))
            if p0 and p1:
                both += 1
                a, b = p0[0], p1[0]
                for m in ('request.arrival', 'request.first_token', 'request.last_token'):
                    if a.get(m) != b.get(m):
                        flag(f'prefill·decode 묶음의 {m} 값이 서로 다름 — 같은 요청이면 같아야 함', (rid, lst[0][0]))
                        break
            elif p0:
                no_dec += 1
            if p0:
                a, f, l = p0[0].get('request.arrival'), p0[0].get('request.first_token'), p0[0].get('request.last_token')
                if isinstance(a, int) and isinstance(f, int):
                    ttft.append((f - a) / 1e6)
            if p1:
                f, l, tc = p1[0].get('request.first_token'), p1[0].get('request.last_token'), p1[0].get('request.token.count')
                if isinstance(f, int) and isinstance(l, int) and isinstance(tc, int) and tc > 0:
                    tpot.append((l - f) / tc / 1e6)

        def med(v):
            return sorted(v)[len(v) // 2] if v else None
        return {'lines': self.lines, 'requests': len(per_req), 'bundles': len(self.b),
                'prefill': pre, 'decode': dec, 'both': both, 'decode_없음': no_dec,
                'ttft_ms': med(ttft), 'tpot_ms': med(tpot), 'problems': problems, 'samples': samples}

    def problem_ids(self):
        """문제가 하나라도 있는 request.id 집합 (table_lines 와 같은 기준)."""
        self.table_lines(max_ok=0)
        return set(self._bad_ids)

    def table_lines(self, max_ok=10):
        """요청별 표 — 줄 하나하나가 왔는지 ✓/✗ 로. 문제 있는 요청은 전부, 정상 요청은 앞 max_ok 개만.
           (서울대가 자기 측정기의 어느 줄이 빠졌는지 바로 보게 — 10-20)"""
        per = collections.defaultdict(list)                 # request.id → [(ts, bundle, pids)]
        for k, b in self.b.items():
            per[k[0]].append((k[1], b, self.pids[k]))
        if not per:
            return []
        OPT = ('request.queue.duration', 'request.token.count')
        rows, n_ok, n_bad, hidden = [], 0, 0, 0
        self._bad_ids = set()
        order = list(per.items())                            # 받은 순서 (dict 삽입 순서)
        for rid, lst in order:
            lst.sort()
            lines, bad = [], []
            byph = {0: [], 1: []}
            for ts, b, pids in lst:
                byph.setdefault(b.get('request.phase'), []).append((ts, b, pids))
            for ph, name in ((0, 'P'), (1, 'D')):
                got = byph.get(ph) or []
                if not got:
                    if ph == 0:
                        lines.append(f'  {"":12s} {name}   (묶음 없음)'); bad.append('prefill 묶음 없음')
                    else:
                        lines.append(f'  {"":12s} {name}   (묶음 없음 — 출력 토큰 1개 이하면 정상)')
                    continue
                if len(got) > 1:
                    bad.append(f'{name} 묶음 {len(got)}개 (하나여야 함)')
                ts, b, pids = got[0]
                cells = []
                for m in REQ_LINES[1:] + OPT:
                    if m in b:
                        v = b[m]
                        cells.append(f'✓({v})' if m == 'request.token.count' else '✓')
                    elif m in OPT:
                        cells.append('-')
                    else:
                        cells.append('✗'); bad.append(f'{name} {m.split(".", 1)[1]} 줄 없음')
                a, f, l = b.get('request.arrival'), b.get('request.first_token'), b.get('request.last_token')
                if all(isinstance(x, int) for x in (a, f, l)):
                    ok = a <= f <= l and (a <= ts <= f if ph == 0 else ts == f)
                    cells.append('✓' if ok else '✗')
                    if not ok:
                        bad.append(f'{name} 시각 순서/ts 어긋남')
                else:
                    cells.append('-')
                if len(pids) > 1:
                    bad.append(f'{name} process.id 둘 이상 {sorted(pids)}')
                lat = ''
                if ph == 0 and isinstance(a, int) and isinstance(f, int):
                    lat = f'TTFT {(f - a) / 1e6:.2f} ms'
                tc = b.get('request.token.count')
                if ph == 1 and isinstance(f, int) and isinstance(l, int) and isinstance(tc, int) and tc > 0:
                    lat = f'TPOT {(l - f) / tc / 1e6:.2f} ms'
                lines.append(f'  {"":12s} {name}   ' + '  '.join(f'{c:>9s}' for c in cells) + f'   {lat}')
            p0, p1 = byph.get(0) or [], byph.get(1) or []
            if p0 and p1:
                for m in ('request.arrival', 'request.first_token', 'request.last_token'):
                    if p0[0][1].get(m) != p1[0][1].get(m):
                        bad.append(f'P·D 의 {m.split(".", 1)[1]} 값 다름'); break
                if p0[0][2] != p1[0][2]:
                    bad.append('P·D 의 process.id 다름')
            if bad:
                n_bad += 1
                self._bad_ids.add(rid)
            else:
                n_ok += 1
                if n_ok > max_ok:
                    hidden += 1
                    continue
            head = f'  {str(rid)[:12]:12s}' + ('   ✗ ' + ' · '.join(bad) if bad else '   ✓')
            rows.append(head)
            rows.extend(lines)
        hdr = ('  ' + ' ' * 12 + ' ph  ' + '  '.join(f'{c:>9s}' for c in ('arrival', 'first_tok', 'last_tok', 'queue.dur', 'token.cnt', 'ts 순서'))
               + '   (queue.dur · token.cnt 는 선택 — 없으면 -)')
        out = [hdr] + rows
        if hidden:
            out.append(f'  … 정상 요청 {hidden:,}개 더 (앞 {max_ok}개만 표시) · 문제 있는 요청은 전부 표시함')
        out.append(f'  요청 {n_ok + n_bad:,}개 중 정상 {n_ok:,} · 문제 {n_bad:,}')
        return out

    def summary_lines(self):
        """사람이 읽는 요약 (스텁·수집기 공용)."""
        r = self.check()
        if not r['lines']:
            return ['  request.* 줄 없음 — 서빙 요청 기록이 오지 않음 (서빙을 재지 않는 측정기면 정상)']
        out = [f'  request.* {r["lines"]:,}줄 → 묶음 {r["bundles"]:,}개 (prefill {r["prefill"]:,} · decode {r["decode"]:,}) → 요청 {r["requests"]:,}개',
               f'  prefill+decode 둘 다 온 요청 {r["both"]:,}개 · decode 없는 요청 {r["decode_없음"]:,}개 (출력 토큰 1개 이하면 정상)']
        if r['ttft_ms'] is not None:
            out.append(f'  TTFT 중앙값 {r["ttft_ms"]:.2f} ms' + (f' · TPOT 중앙값 {r["tpot_ms"]:.2f} ms' if r['tpot_ms'] is not None else ''))
        if r['problems']:
            out.append(f'  ✗ 묶음 위반 {sum(r["problems"].values()):,}건 / {len(r["problems"])}종')
            for reason, cnt in r['problems'].most_common():
                out.append(f'    ✗ {reason}   ({cnt}건)')
                out.append(f'        예: {json.dumps(r["samples"][reason], ensure_ascii=False)[:200]}')
        else:
            out.append('  ✓ 묶음 위반 없음 — 묶음마다 phase·arrival·first_token·last_token 있음 · 시각 순서 맞음 · 같은 요청의 process.id 일치')
        return out
