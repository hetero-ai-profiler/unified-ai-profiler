"""Mobilint 서빙 주입기 — 서빙 프로세스(vLLM-mblt 등) 코드 수정 없이 두 가지를 꺼낸다.
     ① qbruntime trace 조각  (<pid>-<seq>.json)      → 측정기가 kernel · copy · sync · api 레코드로
     ② vLLM 요청 기록        (<pid>-r<seq>.req.jsonl) → 측정기가 request.* 묶음 레코드로 (10-20, 계약 §3b)

   사용 (서빙 기동 전에 측정기를 먼저 띄울 필요는 없다 — 아래 "켜고 끄기"):
     export PYTHONPATH=<measurer-kit>/mblt_inject:$PYTHONPATH
     export XSC_MBLT_TRACE_DIR=/tmp/xsc-mblt        # 측정기 --trace-dir 와 같은 경로
     export XSC_MBLT_TRACE_ROTATE_S=1.0             # 조각 주기(초). 기본 1초
     vllm serve ...

   켜고 끄기 (기본 꺼짐)
     - qbruntime trace 의 stop 이 서빙 프로세스 안에서 파일을 써서 그 순간 추론이 기다린다
       (2026-10-20 실측: yolov8s 약 30 ms, vLLM-mblt 토큰당 0.1~0.2 ms). 그래서 평소에는 끄고,
       측정기가 callback 을 모을 때만 켠다 — 측정기가 <TRACE_DIR>/.xsc_enable 을 만들고 끝나면 지운다.
       이 스레드는 주기마다 그 파일을 보고 trace · 요청 기록을 켜거나 끈다 (반영 지연 ≤ 회전 주기).
     - XSC_MBLT_TRACE_ALWAYS=1 이면 파일과 무관하게 항상 켠다.

   ① trace 조각
     - start_tracing_events / stop_tracing_events 는 stop 시점에만 파일을 쓴다(실측) → 켜져 있는 동안 주기마다
       stop → 새 파일로 start. 쓰는 중은 .json.part, 완성되면 .json 으로 이름을 바꾼다.

   ② 요청 기록 (vLLM)
     - 걸리는 곳: vllm.v1.engine.output_processor.OutputProcessor._update_stats_from_finished
       (API 서버 프로세스, 요청이 끝날 때 한 번). 제노스 tools/xsc_vllm_req.py 와 같은 지점·같은 변환.
       vLLM 0.11.2 에서 이름 확인. 모듈이 import 되면 그때 감싼다 (0.5초마다 확인).
     - 훅 안에서는 값을 계산해 메모리 큐에 넣기만 한다 — 파일 I/O · 락 대기 금지(계약 원칙 3).
       회전 스레드가 주기마다 큐를 비워 파일로 쓴다.
     - 시각: vLLM 의 arrival_time 은 벽시계(time.time()) → (벽시계 − monotonic) 차를 그 자리에서 다시 읽어 뺀다.
       queued_ts · scheduled_ts · first_token_ts · last_token_ts 는 monotonic → ×1e9.
     - process.id = API 서버 pid (요청 id 를 발급한 프로세스 — 제노스 구현과 같음).

   서빙을 절대 막지 않는다: 모든 예외를 삼킨다. XSC_MBLT_TRACE_DIR 가 없으면 아무것도 하지 않는다.
"""
import os

_DIR = os.environ.get('XSC_MBLT_TRACE_DIR')
ENABLE_FILE = '.xsc_enable'


def _dev_no_hint():
    """서빙 실행 인자 --model-loader-extra-config 의 dev_no (11-09, request.* 의 device.id 보조 단서).
       측정기는 먼저 이 API 서버의 자식 EngineCore 가 실제로 연 카드로 정하고, 못 정할 때만 이 값을 쓴다.
       인자에 없거나 접두어가 붙은 dev_no(vision_/text_ 등 — 카드를 여럿 쓸 수 있음)만 있으면 None."""
    import json, sys
    argv = list(sys.argv)
    for i, a in enumerate(argv):
        v = None
        if a == '--model-loader-extra-config' and i + 1 < len(argv):
            v = argv[i + 1]
        elif a.startswith('--model-loader-extra-config='):
            v = a.split('=', 1)[1]
        if v is None:
            continue
        try:
            cfg = json.loads(v)
            d = cfg.get('dev_no') if isinstance(cfg, dict) else None
            return int(d) if d is not None and not isinstance(d, bool) else None
        except Exception:
            return None
    return None


_DEV_NO = None
try:
    _DEV_NO = _dev_no_hint()
except Exception:
    pass


def _request_rows(req_state, pid):
    """끝난 요청 하나 → request.* 묶음 줄들 (dict). 값이 없으면 그 줄을 만들지 않는다.
       묶음 규칙(계약 §3b): prefill(0) ts = prefill 시작 · token.count = 입력 − 캐시 적중 · queue.duration 포함
                           decode(1)  ts = first_token   · token.count = 출력 − 1 (출력 1개 이하면 decode 묶음 없음)
                           첫 토큰이 없으면(첫 토큰 전에 중단) 묶음 없음"""
    import time
    st = getattr(req_state, 'stats', None)
    if st is None or not st.first_token_ts or not st.last_token_ts:
        return []
    ns = lambda s: int(s * 1e9)
    first, last = ns(st.first_token_ts), ns(st.last_token_ts)
    arrival = None
    if st.arrival_time:
        d = time.time_ns() - time.monotonic_ns()            # 벽시계 − monotonic, 지금 다시 읽는다 (NTP 보정 반영)
        arrival = int(st.arrival_time * 1e9) - d
    sched = ns(st.scheduled_ts) if st.scheduled_ts else None
    queue = (ns(st.scheduled_ts) - ns(st.queued_ts)) if (st.scheduled_ts and st.queued_ts) else None
    prompt = getattr(req_state, 'prompt_len', None)
    cached = getattr(req_state, 'num_cached_tokens', 0) or 0
    out_tok = getattr(st, 'num_generation_tokens', None)
    rid = str(getattr(req_state, 'external_req_id', None) or req_state.request_id)
    rows = []

    def bundle(phase, ts, count, q):
        base = {"ts": ts, "process.id": pid, "request.id": rid}
        if _DEV_NO is not None:
            base["xsc.dev_no"] = _DEV_NO         # 측정기가 device.id 를 정하는 보조 단서 — 측정기가 떼고 낸다
        rows.append({"metric": "request.phase", "value": phase, "unit": "1", **base})
        if arrival is not None:
            rows.append({"metric": "request.arrival", "value": arrival, "unit": "ns", **base})
        rows.append({"metric": "request.first_token", "value": first, "unit": "ns", **base})
        rows.append({"metric": "request.last_token", "value": last, "unit": "ns", **base})
        if q is not None and q >= 0:
            rows.append({"metric": "request.queue.duration", "value": q, "unit": "ns", **base})
        if count is not None and count >= 0:
            rows.append({"metric": "request.token.count", "value": count, "unit": "{token}", **base})

    bundle(0, sched or arrival or first, (prompt - cached) if prompt is not None else None, queue)
    if out_tok is not None and out_tok > 1:
        bundle(1, first, out_tok - 1, None)
    return rows


def _start():
    import atexit, collections, json, sys, threading
    try:
        from qbruntime.type import start_tracing_events, stop_tracing_events
    except Exception:
        start_tracing_events = stop_tracing_events = None   # qbruntime 없는 프로세스 — 요청 기록만
    try:
        period = float(os.environ.get('XSC_MBLT_TRACE_ROTATE_S', '1.0'))
    except ValueError:
        period = 1.0
    always = os.environ.get('XSC_MBLT_TRACE_ALWAYS', '0') in ('1', 'true', 'True')
    os.makedirs(_DIR, exist_ok=True)
    flag = os.path.join(_DIR, ENABLE_FILE)
    pid = os.getpid()
    state = {'seq': 0, 'cur': None, 'on': False, 'rseq': 0, 'hooked': False, 'req_errors': 0}
    reqs = collections.deque()                             # 훅 → 회전 스레드 (append/popleft 는 잠금 없이 안전)
    lock = threading.Lock()
    stop_ev = threading.Event()

    def _wanted():
        return always or os.path.exists(flag)

    # ── ① trace 조각 ────────────────────────────────────────────────
    def _begin():
        if start_tracing_events is None:
            return
        state['seq'] += 1
        state['cur'] = os.path.join(_DIR, f'{pid}-{state["seq"]:08d}.json.part')
        start_tracing_events(state['cur'])

    def _end():
        cur = state['cur']
        if cur is None:
            return
        stop_tracing_events()
        state['cur'] = None
        try:
            if os.path.getsize(cur) > 0:
                os.rename(cur, cur[:-5])
            else:
                os.unlink(cur)
        except OSError:
            pass

    # ── ② 요청 기록 ────────────────────────────────────────────────
    def _flush_reqs():
        rows = []
        while reqs:
            rows.extend(reqs.popleft())
        if not rows:
            return
        state['rseq'] += 1
        part = os.path.join(_DIR, f'{pid}-r{state["rseq"]:08d}.req.jsonl.part')
        try:
            with open(part, 'w') as f:
                f.write(''.join(json.dumps(r) + '\n' for r in rows))
            os.rename(part, part[:-5])
        except OSError:
            pass

    def _try_hook():
        mod = sys.modules.get('vllm.v1.engine.output_processor')
        if mod is None:
            return False
        cls = getattr(mod, 'OutputProcessor', None)
        orig = getattr(cls, '_update_stats_from_finished', None) if cls else None
        if orig is None:
            return True                                   # 이 버전엔 없음 — 더 찾지 않는다
        if getattr(orig, '_xsc_mblt', False):
            return True

        def wrapped(self, req_state, *a, **k):
            r = orig(self, req_state, *a, **k)
            if state['on']:
                try:
                    rows = _request_rows(req_state, pid)
                    if rows:
                        reqs.append(rows)                 # 큐에 넣기만 — 파일은 회전 스레드가
                except Exception:
                    state['req_errors'] += 1
            return r

        wrapped._xsc_mblt = True
        cls._update_stats_from_finished = wrapped
        state['hooked'] = True
        return True

    def _tick():
        on = _wanted()
        if state['cur'] is not None:
            _end()                       # 켜져 있었으면 조각을 닫는다 (끄거나 회전)
        if on:
            _begin()
        _flush_reqs()                    # 켜져 있던 동안 모인 요청 기록을 파일로
        if not on:
            reqs.clear()
        state['on'] = on

    def _loop():
        while not stop_ev.wait(period):
            with lock:
                try:
                    _tick()
                except Exception:
                    return

    def _hook_loop():
        """vLLM 모듈이 import 될 때까지 0.5초마다 확인해 감싼다. vLLM 이 아닌 프로세스는 10분 뒤 그만 본다."""
        for _ in range(1200):
            try:
                if _try_hook():
                    return
            except Exception:
                return
            if stop_ev.wait(0.5):
                return

    def _final():
        stop_ev.set()
        with lock:
            try:
                _end()
                _flush_reqs()
            except Exception:
                pass

    try:
        state['on'] = _wanted()
        if state['on']:
            _begin()
    except Exception:
        return
    threading.Thread(target=_loop, name='xsc-mblt-inject', daemon=True).start()
    threading.Thread(target=_hook_loop, name='xsc-mblt-hook', daemon=True).start()
    atexit.register(_final)


if _DIR:
    try:
        _start()
    except Exception:
        pass
