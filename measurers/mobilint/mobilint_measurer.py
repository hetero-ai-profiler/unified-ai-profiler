#!/usr/bin/env python3
"""Mobilint NPU 측정기 — example_measurer.py 를 Mobilint SDK(mbltml · qbruntime)로 바꾼 것.

   Kind 셋 모두 지원한다.
     poll     : mbltml(SMI) — 온도 · 전력 · 클럭 · 메모리 · 코어/전체 활용률 · 프로세스별 NPU 시간
     callback : 서빙 프로세스(vLLM-mblt 등) 안 qbruntime trace 를 mblt_inject/sitecustomize.py 가
                주기마다 세그먼트 파일로 떨구고, 측정기가 주기마다 드레인 → kernel/copy/sync/api 사건
     file     : qbruntime start_tracing_events() 로 만든 세션 trace JSON (run 끝에 한 번)

   시계: qbruntime trace 의 ts 는 호스트 CLOCK_MONOTONIC µs 다 (2026-10-13 실측 — 같은 프로세스에서
         clock_gettime(MONOTONIC) 구간 안에 trace ts 가 들어감). 따라서 offset_a = 0, ns 로 ×1000 만 한다.
   식별: mbltml 에 uuid 가 없으므로 /sys/class/aries/ariesN/device 의 PCIe BDF 를 싣는다.
   사건의 device.id: trace 에는 디바이스 번호가 없다. 폴링 때 mbltmlGetProcessInfos 로 본 pid→디바이스,
         그것으로 안 정해지면 /proc/<pid>/fd 의 /dev/ariesN 으로 찾아 하나로 정해질 때만 싣는다
         (추정으로 채우지 않는다 — 못 정하면 profiler.device.unresolved).

   실패 처리(11-05, 계약 §6d): 측정할 수 있는 동안 끝나지 않는다. 안 되는 부분만 끄고 사유를 남기고 센다.
         SDK 열기 실패 → SDK 가 필요한 poll 만 끄고 계속(봉투 · 시계 응답 · 회차마다 profiler.clock.offset) ·
         고른 Kind 를 이 환경에서 못 씀(trace 폴더에 못 씀 등) → 그 Kind 만 끔 · 값 하나 실패 → 그 값만 빼고
         profiler.poll.errors 로 누계. 종료 코드 0 정상 · 1 뼈대 오류 · 2 인자 잘못 · 3 수집 끊김 뒤 다 못 보냄 · 4 스풀 상한.
         시험용 스위치: XSC_FAKE_FAIL=sdk|value|callback|file|spool (tests/t_sdk_fail · t_value_fail · t_kind_unusable).

   요청 기록: vLLM-mblt 서빙이면 주입기가 요청마다 request.* 묶음을 남기고 callback 이 함께 낸다 (10-20, 계약 §3b).
   전송(10-20, 계약 §1·§6b): 레코드마다 seq 를 붙여 스풀에 먼저 쓰고, 전송 스레드가 스풀을 읽어 보낸다.
         연결마다 봉투 → 시계 측정 → resume N → N+1 번부터. 끊기면 --reconnect 초마다 다시 붙는다.

   사용:
     터미널 1) python3 collector_stub_v10.py 15317 20
     터미널 2) python3 mobilint_measurer.py 127.0.0.1 15317 [rounds] [node.id]
                 [--interval 초] [--kinds poll,callback,file]
                 [--trace-dir DIR]      callback 조각 디렉터리 (기본 /tmp/xsc-mblt, 환경변수 XSC_MBLT_TRACE_DIR)
                 [--trace-file A,B]     file Kind 로 읽을 trace JSON (글롭 허용, 환경변수 XSC_MBLT_TRACE_FILE)
                 [--spool 폴더]         스풀 폴더 (기본 ./spool, 환경변수 XSC_SPOOL). 레코드는 항상 여기에 먼저 쓴다
                 [--reconnect 초]       수집기 연결이 없거나 끊기면 몇 초마다 다시 붙을지 (기본 2)
                 [--linger 초]          측정이 끝난 뒤 수집기의 ack 를 기다리는 최대 시간 (기본 10)
                 [--spool-max-mb MB]    스풀 파일 하나 상한, 넘으면 다음 파일 (기본 1024, 0 = 분할 안 함, XSC_SPOOL_MAX_MB)
                 [--spool-keep N]       남길 스풀 파일 수 — 넘으면 수집기가 ack 한 파일만 오래된 것부터 지움 (기본 10, 0 = 전부)
                 [--spool-compress zstd|none]  스풀 압축 (기본 zstd — 시스템 libzstd, 없으면 압축 없이)
              rounds 가 음수면 Ctrl+C · SIGTERM 까지 계속.
     서빙 쪽) PYTHONPATH=<measurer-kit>/mblt_inject XSC_MBLT_TRACE_DIR=/tmp/xsc-mblt <서빙 명령>
              주입만 해 두면 trace 는 꺼져 있다. 측정기가 callback 을 모으는 동안만 켜진다 (<trace-dir>/.xsc_enable).
"""
import bisect, ctypes, ctypes.util, glob, json, os, re, socket, sys, time, traceback, uuid, platform, threading, zlib
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from xsc_transport import Sender          # 10-30: 전송(연결 · 재연결 · 재전송 · 시간 제약)은 제노스 전송 모듈 — 이 파일은 고치지 않음

# ── Mobilint SDK ───────────────────────────────────────────────────────────
#   mbltml   : SMI 라이브러리 (pip mbltml). 일반 사용자 권한으로 조회 가능 (/dev/aries* 0666)
#   qbruntime: 런타임. 측정기는 import 하지 않는다 — trace 는 서빙 프로세스 안에서 켜진다.
try:
    import mbltml.mbltml as m
    _SDK_ERR = None
except Exception as _e:                      # SDK 가 없어도 측정기는 죽지 않고 사유만 남긴다
    m = None
    _SDK_ERR = f'mbltml import 실패: {_e}'


def _arg_error(msg):
    """계약 §6d S6 — 인자 · 설정이 잘못되면 측정 전이라 바로 종료 (종료 코드 2)."""
    print(msg, file=sys.stderr)
    sys.exit(2)


def _pop_opt(name, default):
    if name in sys.argv:
        i = sys.argv.index(name)
        if i + 1 >= len(sys.argv):
            _arg_error(f'{name} 뒤에 값이 없음')
        v = sys.argv[i + 1]; del sys.argv[i:i + 2]
        return v
    return default


# 폴링 주기(초). 계약 §1 — --interval 0.5 또는 환경변수 XSC_INTERVAL
# 시험용 실패 스위치 (11-05, 계약 §6d) — 실패 상황을 일부러 만든다. 평소에는 비어 있어 아무 일도 하지 않는다.
#   sdk      SDK 열기 실패            value  accel.memory.usage 읽기만 매 회차 실패
#   callback callback 준비 실패        file   file 준비 실패
#   spool    측정 중 스풀 쓰기 실패 (뼈대 오류 → 종료 코드 1)
FAKE_FAIL = {x.strip() for x in os.environ.get('XSC_FAKE_FAIL', '').split(',') if x.strip()}


def _num(name, v, typ=float):
    try:
        return typ(v)
    except (TypeError, ValueError):
        _arg_error(f'{name} 에 숫자가 아닌 값: {v!r}')


INTERVAL = _num('--interval', _pop_opt('--interval', os.environ.get('XSC_INTERVAL', '1.0')))
if INTERVAL <= 0:
    _arg_error('--interval 은 양수(초)')
# 수집 범위 (Kind). 계약 §1
KINDS = {'poll', 'callback', 'file'}
_k = _pop_opt('--kinds', None)
if _k is not None:
    KINDS = {k.strip() for k in _k.split(',') if k.strip()}
    _bad = KINDS - {'poll', 'callback', 'file'}
    if _bad:
        _arg_error(f'--kinds 에 모르는 값: {sorted(_bad)}  (poll,callback,file 중)')
TRACE_DIR = _pop_opt('--trace-dir', os.environ.get('XSC_MBLT_TRACE_DIR', '/tmp/xsc-mblt'))
TRACE_FILES = _pop_opt('--trace-file', os.environ.get('XSC_MBLT_TRACE_FILE', ''))
ROTATE_WAIT = float(os.environ.get('XSC_MBLT_TRACE_ROTATE_S', '1.0')) + 0.5   # 종료 시 마지막 세그먼트 대기
SPOOL_DIR = _pop_opt('--spool', os.environ.get('XSC_SPOOL', 'spool'))   # 스풀 폴더 — 레코드는 항상 여기에 먼저
RECONNECT_SEC = _num('--reconnect', _pop_opt('--reconnect', '2.0'))   # 수집기 재연결 간격 (10-20, 계약 §6b)
LINGER_SEC = _num('--linger', _pop_opt('--linger', '30.0'))         # 측정 끝난 뒤 ack 를 기다리는 시간 — ack 가 멈춘 뒤부터 셈 (10-30, 계약 §6c)
ACK_STALL_SEC = _num('--ack-stall', _pop_opt('--ack-stall', '30'))      # 10-30 규칙 1: ack 가 이만큼 멈추면 끊고 다시 연결
SEND_TIMEOUT_SEC = _num('--send-timeout', _pop_opt('--send-timeout', '15'))  # 10-30 규칙 2: 보내기 한 번 시간 제한
GIVEUP_SEC = _num('--giveup', _pop_opt('--giveup', '300'))           # 10-30 규칙 3: ack 가 이만큼 멈추면 '수집 끊김' 선언 (0 = 끔)
SPOOL_DISK_MAX_MB = _num('--spool-disk-max-mb', _pop_opt('--spool-disk-max-mb', os.environ.get('XSC_SPOOL_DISK_MAX_MB', '51200')))   # 10-30 규칙 5: 스풀 파일 합 상한 → 측정 종료 (0 = 없음)
# 스풀 분할 · 보관 · 압축 (계약 §1 경로 B "로테이션은 측정기 몫" · §7 zstd 권장). 기본값은 xsc 데몬(xsc.conf.example)과 같다.
SPOOL_MAX_MB = _num('--spool-max-mb', _pop_opt('--spool-max-mb', os.environ.get('XSC_SPOOL_MAX_MB', '1024')))   # 파일 하나 상한. 0 = 분할 안 함
SPOOL_KEEP = _num('--spool-keep', _pop_opt('--spool-keep', os.environ.get('XSC_SPOOL_KEEP', '10')), int)           # 남길 파일 수. 0 = 전부
SPOOL_ZSTD = _pop_opt('--spool-compress', os.environ.get('XSC_SPOOL_COMPRESS', 'zstd')) != 'none'   # zstd | none

HOST = sys.argv[1] if len(sys.argv) > 1 else '127.0.0.1'
PORT = _num('port', sys.argv[2], int) if len(sys.argv) > 2 else 15317
ROUNDS = _num('rounds', sys.argv[3], int) if len(sys.argv) > 3 else 5

RUN_ID = str(uuid.uuid4())
NODE_ID = sys.argv[4] if len(sys.argv) > 4 else platform.node()   # 노드 라벨. 비우면 hostname
DEVICE_BASE = 100                    # NPU 대역: 100~199. device.id = 100 + mbltml 인덱스
SOURCE = "mobilint"                  # 어느 어댑터가 낸 값인지


def mono_ns():
    return time.clock_gettime_ns(time.CLOCK_MONOTONIC)


# ══════════════════════════════════════════════════════════════════════════
#  1 — SDK 초기화
# ══════════════════════════════════════════════════════════════════════════
class Handle:
    def __init__(self, count, nodes=None):
        """count: mbltml 디바이스 수. nodes 를 주면 SDK 없이 sysfs 로 만든 핸들 (sdk=False, count=0)."""
        self.sdk = nodes is None
        self.count = count                         # mbltml 디바이스 수 (sysfs 핸들은 0 — SDK 조회를 돌리지 않음)
        self.pid_devs = {}                         # pid → {device.id} (mbltml ProcessInfos · /proc fd 로 본 것)
        self.node_dev = dict(nodes or {})          # "/dev/aries0" → 100
        for i in range(count if self.sdk else 0):
            node = _try(m.mbltmlGetNodeName, i)
            if node:
                self.node_dev[node] = DEVICE_BASE + i
        self.unresolved = 0                        # device.id 를 정하지 못한 사건 수 (diagnostics)
        self.pnpu_skip = {}                        # (device.id, 사유) → 내지 않은 accel.power.npu 수
        self.pnpu_probe = {}                       # device.id → 시작 시 확인 결과 (봉투 diagnostics)
        self.board = {}                            # device.id → {"chips", "on"} 칩 여러 개 보드 (11-17, _board_groups)

    def devs_of(self, pid):
        """pid 가 연 /dev/ariesN 으로 디바이스를 찾는다 (2026-10-13 vLLM-mblt 3카드 실측:
           EngineCore 하나가 dev_no 로 지정한 카드 한 장만 연다). 측정기와 같은 사용자거나 root 여야 읽힌다."""
        found = set()
        try:
            for fd in os.listdir(f"/proc/{pid}/fd"):
                try:
                    dev = self.node_dev.get(os.readlink(f"/proc/{pid}/fd/{fd}"))
                except OSError:
                    continue
                if dev is not None:
                    found.add(dev)
        except OSError:
            pass
        if found:
            self.pid_devs.setdefault(pid, set()).update(found)
        return self.pid_devs.get(pid, set())


def open_device():
    """mbltml 초기화 + 기능 probe. 디바이스가 없거나 SDK 가 없으면 예외 → 측정기는 사유만 남긴다."""
    if 'sdk' in FAKE_FAIL:
        raise RuntimeError('시험: SDK 열기 실패 (XSC_FAKE_FAIL=sdk)')
    if m is None:
        raise RuntimeError(_SDK_ERR)
    try:
        m.mbltmlInit()                             # 0.0.0 바인딩은 인자 없음
    except TypeError:
        m.mbltmlInit({getattr(m, n) for n in
                      ("MBLTML_DEVICE_ARIES", "MBLTML_DEVICE_REGULUS", "MBLTML_DEVICE_REGULUS_USB")
                      if hasattr(m, n)})
    n = m.mbltmlGetDeviceCount()
    if not n:
        m.mbltmlShutdown()
        raise RuntimeError("mbltml: 디바이스 없음")
    m.mbltmlGetTemperature(0)                      # probe — 드라이버 접근 확인
    h = Handle(n)
    try:
        h.board = _board_groups(h)
    except Exception as e:                         # 묶음을 못 정하면 예전처럼 칩마다 그대로 낸다
        h.board = {}
        print(f'[measurer] ⚠ 보드 묶음 확인 실패 — {type(e).__name__}: {e} (보드 전력을 칩마다 그대로 냄)', flush=True)
    for i in range(n):                             # accel.power.npu 를 낼 수 있는지 시작 시 확인 → 봉투에
        w, v, a, why = read_npu_power(i)
        h.pnpu_probe[DEVICE_BASE + i] = (f"사용 (NPU 라인 {v} V, {w} W)" if why is None else f"미발행 — {why}")
    return h


def sysfs_handle():
    """SDK 를 열 수 없을 때 — 드라이버가 만든 /sys/class/aries/ariesN 으로 카드 목록만 얻는다.
       봉투 devices[] 를 실제 카드로 채우고(빈 목록 위반 방지), callback · file 사건의 pid → 카드 대응(/proc fd)에 쓴다.
       드라이버도 카드도 없으면 None."""
    nodes = {}
    for p in glob.glob("/sys/class/aries/aries*") + glob.glob("/sys/class/regulus/regulus*"):
        mm = re.search(r"(\d+)$", p)
        if mm:
            nodes[f"/dev/{os.path.basename(p)}"] = DEVICE_BASE + int(mm.group(1))
    return Handle(0, nodes) if nodes else None


def close_device(handle):
    if handle is not None and handle.sdk and m is not None:
        try:
            m.mbltmlShutdown()
        except Exception:
            pass


def _try(fn, *a):
    try:
        return fn(*a)
    except Exception:
        return None


# ══════════════════════════════════════════════════════════════════════════
#  2 — 디바이스 정보 (envelope 에 실린다)
# ══════════════════════════════════════════════════════════════════════════
_HW = {1: "ARIES", 2: "REGULUS", 3: "ARIES2", 4: "REGULUS2"}

# accel.power.npu — mbltmlGetExtraPmicPower 는 보드 측정 칩이 재는 전원 라인 중 "선택된" 하나의 값이다
# (MBLTML_EXTRA_PMIC_ID_NPU=0 · DDR=1 · PMIC=2 · GOLDFINGER=3). 선택은 다른 도구가 바꿀 수 있는 공유 상태이고,
# 펌웨어 1.2 에서는 ID=NPU 인데도 12.15 V 라인(2.1 W)이 읽혔다(2026-10-13). 1.2.7 에서는 0.657 V · 0.5 W 로
# 드라이버 sysfs power_npu(500 mW)와 일치(2026-10-20). 그래서 읽을 때마다 ① 선택 ID 가 NPU 인지
# ② 함께 읽은 전압이 NPU 코어 전압 범위인지 확인하고, 어긋나면 레코드를 내지 않고 사유를 센다.
NPU_PMIC_ID = int(getattr(m, "MBLTML_EXTRA_PMIC_ID_NPU", 0)) if m is not None else 0
NPU_CORE_V = (0.3, 1.2)              # V — 실측 0.657 V 기준의 보수적 범위. Mobilint 사양 확인 필요


def read_npu_power(i):
    """(값 W, 전압 V, 전류 A, None) 또는 (None, None, None, 사유)."""
    try:
        pid = int(m.mbltmlGetExtraPmicId(i))
        w = m.mbltmlGetExtraPmicPower(i)
        v = m.mbltmlGetExtraPmicVoltage(i)
        a = m.mbltmlGetExtraPmicCurrent(i)
    except Exception as e:
        return None, None, None, f"읽기 실패 ({type(e).__name__})"
    if pid != NPU_PMIC_ID:
        return None, None, None, f"선택 ID {pid} ≠ NPU({NPU_PMIC_ID}) — 다른 전원 라인이 선택됨"
    if v is None or not (NPU_CORE_V[0] <= v <= NPU_CORE_V[1]):
        return None, None, None, f"전압 {v} V 가 NPU 코어 범위 {NPU_CORE_V[0]}~{NPU_CORE_V[1]} V 밖 — NPU 라인이 아님"
    return w, v, a, None


# 보드 전력 (11-17) — MLA400 은 카드 한 장에 칩 4개(PCIe 스위치 하나 아래)이고, 보드 전력 · 전압 · 전류
# (mbltmlGetTotalPower · Voltage · Current = sysfs power_total)는 그중 칩 하나(mario: aries2)에만 보드 전체 값이 찍히고
# 나머지 칩은 0 이다 (2026-11-10 실측: aries3 에만 부하 → aries2 의 power_total 이 23.6 → 33.5 W, aries3 은 0 그대로).
# 0 을 내면 '그 칩이 0 W 를 썼다' 로 읽히므로, 나머지 칩은 이 세 값을 내지 않고 사유를 봉투에 남기며,
# 값이 찍히는 칩의 레코드에는 '칩 N개 보드 합' 표시(xsc.board_sum · xsc.board_chips)를 붙인다.
BOARD_METRICS = ("accel.power.draw", "accel.voltage", "accel.current")


def _board_groups(handle):
    """같은 PCIe 스위치(상위 브리지) 아래 칩끼리 한 보드로 묶는다. 칩 하나짜리 카드는 묶지 않는다.
       그 보드에서 보드 값이 찍히는 칩은 시작 때 보드 전압이 0 보다 큰 칩 (MLA400: 12 V · 나머지 0 V).
       → {device.id: {"chips": [...], "on": 대표 device.id}} — 칩이 2개 이상인 보드의 칩만 들어간다."""
    groups = {}
    for i in range(handle.count):
        node = _try(m.mbltmlGetNodeName, i)
        if not node:
            continue
        p = f"/sys/class/{re.sub(r'[0-9]+$', '', os.path.basename(node))}/{os.path.basename(node)}/device"
        if not os.path.exists(p):
            continue
        key = os.path.dirname(os.path.dirname(os.path.realpath(p)))   # 칩 → 스위치 하위 포트 → 스위치 상위 포트
        groups.setdefault(key, []).append(DEVICE_BASE + i)
    out = {}
    for chips in groups.values():
        if len(chips) < 2:
            continue
        on = [d for d in chips if (_try(m.mbltmlGetTotalVoltage, d - DEVICE_BASE) or 0) > 0]
        if len(on) != 1:                           # 보드 값이 찍히는 칩이 하나로 정해질 때만 — 아니면 손대지 않음
            continue
        for d in chips:
            out[d] = {"chips": sorted(chips), "on": on[0]}
    return out


def _bdf(node_name):
    """/dev/aries0 → /sys/class/aries/aries0/device → 0000:3d:00.0"""
    if not node_name:
        return None
    base = os.path.basename(node_name)
    for cls in ("aries", "regulus"):
        p = f"/sys/class/{cls}/{base}/device"
        if os.path.exists(p):
            return os.path.basename(os.path.realpath(p))
    return None


def _sysfs_read(path):
    try:
        with open(path) as f:
            return f.read().strip()
    except OSError:
        return None


def read_inventory(handle):
    if handle is None:
        return []
    if not handle.sdk:                             # SDK 없음 — sysfs 로 실제 카드만. model 은 SDK 로만 알 수 있어 PCI id 로 대신
        devs = []
        for node, dev in sorted(handle.node_dev.items(), key=lambda kv: kv[1]):
            base = f"/sys/class/{re.sub(r'[0-9]+$', '', os.path.basename(node))}/{os.path.basename(node)}/device"
            ven, did = _sysfs_read(base + "/vendor"), _sysfs_read(base + "/device")
            d = {"device.id": dev, "kind": "npu", "vendor": "Mobilint",
                 "model": f"pci {ven}:{did} (SDK 미사용 — 모델명 미확인)" if ven and did else "unknown (SDK 미사용)",
                 "node": node, "xsc.inventory_source": "sysfs"}
            bdf = _bdf(node)
            if bdf:
                d["bdf"] = bdf
            devs.append(d)
        return devs
    devs = []
    for i in range(handle.count):
        node = _try(m.mbltmlGetNodeName, i)
        hw = _try(m.mbltmlGetHardwareVersion, i)
        d = {"device.id": DEVICE_BASE + i, "kind": "npu", "vendor": "Mobilint",
             "model": _HW.get(int(hw), f"hw{hw}") if hw is not None else "unknown",
             "node": node}
        bdf = _bdf(node)
        if bdf:
            d["bdf"] = bdf
        for k, fn in (("firmware", m.mbltmlGetFirmwareVersion), ("memory_total", m.mbltmlGetMemoryTotal),
                      ("pcie_gen", m.mbltmlGetPcieGen), ("pcie_lanes", m.mbltmlGetPcieLanes)):
            v = _try(fn, i)
            if v is not None:
                d[k] = v
        bd = handle.board.get(DEVICE_BASE + i)
        if bd:                                     # 11-17: 칩 여러 개 보드 (MLA400) — 보드 값이 찍히는 칩
            d["xsc.board_chips"] = bd["chips"]
            d["xsc.board_power_on"] = bd["on"]
        cores = _try(m.mbltmlGetCoreInfos, i)      # SDK 가 주는 코어 목록에서 로컬 코어 수를 센다 (global 제외)
        if cores:
            kinds = [_core_id(c.core_id)[1] for c in cores]
            if kinds.count("local"):
                d["cores"] = kinds.count("local")           # 계산 코어 (local)
            if kinds.count("global"):
                d["clusters"] = kinds.count("global")       # 클러스터 (GlobalCore 하나씩)
        devs.append(d)
    return devs


# ══════════════════════════════════════════════════════════════════════════
#  3 — 실제 측정
# ══════════════════════════════════════════════════════════════════════════
def track_pids(handle):
    """pid → device.id 대응. 사건 레코드에 device.id 를 붙이는 데만 쓰고 직접 내보내지 않는다.
       --kinds 에 poll 이 없어도 callback/file 을 위해 돈다."""
    out = {}
    for i in range(handle.count if handle.sdk else 0):
        for p in (_try(m.mbltmlGetProcessInfos, i) or []):
            handle.pid_devs.setdefault(p.pid, set()).add(DEVICE_BASE + i)
            out[(i, p.pid)] = p
    return out


def _core_id(cid):
    """mbltmlCoreId_t(cluster=65536|131072, core=1..4|65534=GLOBAL) → (번호, 종류).
       로컬 코어 0..7 (클러스터0 0~3, 클러스터1 4~7) · 클러스터 GlobalCore 는 8·9 (호출부에서 cluster.id 0·1 로)."""
    cl = {65536: 0, 131072: 1}.get(int(cid.cluster))
    if cl is None:
        return None, None
    c = int(cid.core)
    if 1 <= c <= 4:
        return cl * 4 + (c - 1), "local"
    if c == 65534:
        return 8 + cl, "global"
    return None, None


# 값 읽기 실패 (11-05, 계약 §6d R1) — 그 값만 빼고 나머지는 낸다. 회차마다 로그를 찍지 않고 metric 마다
# '실패 시작' · '회복' 만 찍는다. 누계는 (device.id, metric) 마다 세어 profiler.poll.errors(ext, xsc.of) 로 낸다.
POLL_ERRORS = {}          # (device.id, metric) → 누계
_failing = {}             # metric → {지금 연속 실패 중인 device.id}


def _read_value(dev, metric, fn, *a):
    """SDK 값 하나 읽기. 실패면 None 을 돌려주고 누계 · 로그를 남긴다 (예외를 밖으로 내지 않음)."""
    try:
        if 'value' in FAKE_FAIL and metric == 'accel.memory.usage':
            raise RuntimeError('시험: 값 읽기 실패 (XSC_FAKE_FAIL=value)')
        v = fn(*a)
    except Exception as e:
        POLL_ERRORS[(dev, metric)] = POLL_ERRORS.get((dev, metric), 0) + 1
        devs = _failing.setdefault(metric, set())
        if not devs:
            print(f'[measurer] ⚠ {metric} 읽기 실패 시작 — device {dev}: {type(e).__name__}: {e} '
                  f'(그 값만 빼고 계속)', flush=True)
        devs.add(dev)
        return None
    devs = _failing.get(metric)
    if devs and dev in devs:
        devs.discard(dev)
        if not devs:
            n = sum(c for (d, mm), c in POLL_ERRORS.items() if mm == metric)
            print(f'[measurer] {metric} 읽기 회복 (누계 실패 {n}회)', flush=True)
    return v


def read_poll(ts, handle, procs):
    recs = []
    for i in range(handle.count):
        dev = DEVICE_BASE + i

        bd = handle.board.get(dev)

        def gauge(metric, unit, fn, scale=1, **extra):
            if bd and metric in BOARD_METRICS:
                if dev != bd["on"]:
                    return                         # 보드 값은 대표 칩에 합산 — 0 을 내지 않음 (사유는 봉투)
                extra = {**extra, "xsc.board_sum": True, "xsc.board_chips": bd["chips"]}
            v = _read_value(dev, metric, fn, i)
            if v is None:
                return                             # 못 읽었으면 레코드를 만들지 않는다 (0 을 보내지 않는다)
            r = {"metric": metric, "value": v * scale if scale != 1 else v, "unit": unit,
                 "ts": ts, "device.id": dev}
            r.update(extra)
            recs.append(r)

        gauge("accel.temperature", "Cel", m.mbltmlGetTemperature)
        gauge("accel.power.draw", "W", m.mbltmlGetTotalPower)
        gauge("accel.clock.core", "MHz", m.mbltmlGetNPUClock)
        gauge("accel.memory.usage", "By", m.mbltmlGetMemoryUsage)
        gauge("accel.memory.limit", "By", m.mbltmlGetMemoryTotal)
        # 스키마 밖 확장 (ext) — SDK 원시값 그대로
        gauge("accel.clock.bus", "MHz", m.mbltmlGetBusClock, ext=True)
        w, v, a, why = read_npu_power(i)
        if why is None:
            recs.append({"metric": "accel.power.npu", "value": w, "unit": "W", "ts": ts, "device.id": dev,
                         "ext": True, "xsc.voltage_v": v, "xsc.current_a": a, "xsc.pmic_id": NPU_PMIC_ID})
        else:                                      # 값을 지어내지 않는다 — 내지 않고 사유를 센다
            k = (dev, why)
            if k not in handle.pnpu_skip:
                print(f"[measurer] accel.power.npu 미발행 device {dev}: {why}", flush=True)
            handle.pnpu_skip[k] = handle.pnpu_skip.get(k, 0) + 1
        gauge("accel.voltage", "V", m.mbltmlGetTotalVoltage, ext=True)
        gauge("accel.current", "A", m.mbltmlGetTotalCurrent, ext=True)
        gauge("accel.utilization", "%", m.mbltmlGetTotalUtilization, ext=True)

        # 코어 활용률 — SDK 가 창(interval µs) 안의 npu_time(µs) 을 준다. 원시값도 같이 싣는다.
        #   local 코어(계산 코어 8개, 클러스터마다 4개) → accel.core.utilization (core.id 0~7)
        #   클러스터 GlobalCore(로컬 4개를 묶어 쓰는 논리 단위) → accel.cluster.utilization (cluster.id 0·1)
        #   (2026-10-27 실측: SDK 전체 활용률 = local 8개 평균, GlobalCore = 그 클러스터에서 가장 바쁜 local 과 같음)
        for c in (_read_value(dev, "accel.core.utilization", m.mbltmlGetCoreInfos, i) or []):
            try:                                   # 항목 단위로 잡는다 — 한 코어가 깨져도 나머지는 낸다
                cid, ckind = _core_id(c.core_id)
                if cid is None or not c.interval:
                    continue
            except Exception:
                continue
            raw = {"ext": True, "window_ms": c.interval // 1000,
                   "xsc.npu_time_us": c.npu_time, "xsc.interval_us": c.interval}
            if ckind == "local":
                recs.append({"metric": "accel.core.utilization", "value": c.npu_time / c.interval,
                             "unit": "1", "ts": ts, "device.id": dev, "core.id": cid, **raw})
            else:
                recs.append({"metric": "accel.cluster.utilization", "value": c.npu_time / c.interval,
                             "unit": "1", "ts": ts, "device.id": dev, "cluster.id": cid - 8, **raw})

    # 프로세스별 NPU 점유 — mbltmlProcessInfo_t 의 total_npu_time_us / total_interval_us 는 누적이 아니라
    # SDK 가 잡은 최근 창(실측 약 5초) 안의 값이다 (2026-10-13 실측: npu_time 이 줄기도 하고, 둘의 비가
    # trace 의 Σ run npu ÷ 구간과 36.2% 로 일치). 그래서 차를 내지 않고 비를 그대로 내며, 원시값을 함께 싣는다.
    # counts 는 누적 추론 횟수다.
    for (i, pid), p in procs.items():
        dev = DEVICE_BASE + i
        try:
            npu_us, iv_us, cnt = int(p.total_npu_time_us), int(p.total_interval_us), int(p.counts)
        except Exception:                          # 항목 단위로 잡고 그 프로세스만 건너뛴다
            continue
        p = type("P", (), {"total_npu_time_us": npu_us, "total_interval_us": iv_us, "counts": cnt})
        if p.total_interval_us > 0:
            recs.append({"metric": "accel.process.utilization", "value": p.total_npu_time_us / p.total_interval_us,
                         "unit": "1", "ts": ts, "device.id": dev, "process.id": pid, "ext": True,
                         "window_ms": p.total_interval_us // 1000,
                         "xsc.npu_time_us": p.total_npu_time_us, "xsc.interval_us": p.total_interval_us})
        recs.append({"metric": "accel.process.infer.count", "value": p.counts, "unit": "{infer}",
                     "ts": ts, "device.id": dev, "process.id": pid, "ext": True})
    return recs


# ── qbruntime trace → 사건 레코드 ─────────────────────────────────────────
#   trace 이름 → (metric, 추가 키). 실측 이름: infer · copy to npu · copy from npu · run npu · wait core ·
#   lock core · unlock core · init rmem · copy npu binary · write device · read device · ...
#   스키마 사건형에 대응되는 것만 내고, 나머지는 profiler.record.filtered 로 센다.
EVENT_MAP = {
    "run npu":       ("kernel", {}),                       # NPU 위에서 모델이 돈 구간 (디바이스 점유)
    "copy to npu":   ("copy", {"copy.direction": 1}),      # HtoD
    "copy from npu": ("copy", {"copy.direction": 2}),      # DtoH
    "wait core":     ("sync", {}),                         # 호스트가 코어 완료를 기다린 구간
    "infer":         ("api", {}),                          # 추론 호출 진입~복귀
}
US = 1000                                                  # trace µs → ns (offset_a = 0)


class _Call:
    """호출 스레드의 infer 하나."""
    __slots__ = ("corr", "tid", "handoff", "recv", "closed", "has_job", "crossed")

    def __init__(self, corr, tid):
        self.corr, self.tid = corr, tid
        self.handoff = None       # 첫 convert to buffer 끝 — 작업을 넘긴 시각
        self.recv = None          # 첫 convert from buffer 시작 — 결과를 받은 시각
        self.closed = False
        self.has_job = False      # 이 infer 의 작업이 이미 시작됐는가 (infer 하나에 작업 하나)
        self.crossed = False      # 세그먼트 경계를 넘어 이어지는 중인가


# 작업 하나 안의 단계 순서 — 각 단계는 작업마다 한 번씩, 이 순서로만 시작된다
JOB_STAGE = {"copy to npu": 0, "run npu": 1, "wait core": 2, "copy from npu": 3}


class _Job:
    """작업 스레드의 작업 하나 (copy to npu ~ copy from npu). 안의 사건 레코드를 짝이 정해질 때까지 붙잡는다."""
    __slots__ = ("single", "start", "end", "recs", "stage", "mixed", "headless")

    def __init__(self, single, start, stage=0, headless=False):
        self.single, self.start = single, start
        self.end = None
        self.recs = []
        self.stage = stage        # 지금까지 시작된 가장 늦은 단계
        self.mixed = False        # 이미 나온 단계가 다시 시작됨 / 순서가 거꾸로 — 다른 infer 의 작업이 섞임
        self.headless = headless  # copy to npu 없이 시작됨 — 앞부분이 세그먼트 경계 빈틈에 빠진 작업


class TraceParser:
    """Chrome Tracing B/E(·X) 를 사건 레코드로. 세그먼트 경계를 넘는 B/E 를 위해 상태를 들고 있다."""

    UNMATCHED_BASE = 1 << 40      # 짝 없는 사건 번호 대역 — infer 순번과 겹치지 않는다
    RECV_WINDOW_NS = 1_000_000    # 작업 끝 → 결과 수신 창 (δ = 1 ms). 실측 수신은 작업 끝 수십 µs 뒤

    def __init__(self, handle, boundaries=False):
        self.handle = handle
        self.boundaries = boundaries  # True 면 feed() 한 번 = 세그먼트 하나 (callback). file Kind 는 경계 없음
        self.open = {}            # (pid, tid, name) → [(start_ns, correlation.id | _Job)]
        self.names_sent = set()   # (pid, hash) — kernel.name.full 사전은 한 번만
        self.filtered = 0
        self.incomplete = 0
        # correlation.id — qbruntime trace 는 API(infer) ↔ 연산을 잇는 번호를 주지 않는다. 측정기가 유도한다.
        #  ① infer 마다 프로세스 안 순번(1, 2, …)을 api 에 붙인다.
        #  ② 실제 NPU 작업은 qbruntime 작업 스레드가 처리한다: 작업 스레드의 copy to npu ~ copy from npu 를
        #     "작업" 하나로 묶고, 그 안의 copy·kernel·sync 에 작업의 주인 infer 번호를 붙인다 (1:N).
        #  ③ 작업의 주인 — 작업 시작 때 열린 infer 가 하나면 그것. 여럿이면(한 프로세스에서 여러 스레드가 동시 infer)
        #     작업 끝 뒤 RECV_WINDOW_NS 안에 결과를 받은(첫 convert from buffer 시작) 호출이 딱 하나이고, 그 호출이
        #     작업 시작 전에 작업을 넘겼을(첫 convert to buffer 끝) 때만 짝을 짓는다. 그 순간의 근거만 쓰므로
        #     세그먼트 경계에서 이벤트가 빠져도 뒤의 판단이 밀리지 않는다 (누적 순서 FIFO 는 경계에서 틀린 짝을 만들었다).
        #     2026-10-20 검증: 스레드별 다른 모델 정답 비교 · 1초마다 이벤트 0/2/20 ms 빠짐 흉내 → 틀린 짝 0, 짝 99.5~100%.
        #  ④ 후보가 없거나(단서 잘림) 여럿이면(모호) 짝을 지어내지 않고 UNMATCHED_BASE 이상 번호 → unmatched / ambiguous.
        self.infer_seq = {}       # pid → 마지막 infer 번호
        self.infer_open = {}      # pid → {tid: correlation.id}  (스레드마다 infer 는 하나씩만 열린다)
        self.calls = {}           # pid → {tid: _Call}  열린 infer
        self.recvs = {}           # pid → [(수신 시각, _Call | None)]  최근 결과 수신 (시각 순). None = 추적하지 않는 호출
        self.job_on = {}          # (pid, 작업 tid) → 진행 중 _Job
        self.done = {}            # pid → [_Job]  끝났고 수신 창이 지나기를 기다리는 작업 (끝 시각 순)
        self.unmatched_seq = {}   # pid → 짝 없는 사건에 준 마지막 번호
        self.unmatched = 0
        self.ambiguous = 0
        self.matched_multi = 0    # 열린 infer 가 여럿일 때 수신 창 규칙으로 짝을 지은 작업 수
        self.orphan_tids = set()  # (pid, tid) — 시작이 빠진 infer 가 진행 중인 호출 스레드
        self.no_device = 0        # device.id 를 몰라 내지 않은 kernel · copy · sync 수 (profiler.device.unresolved)
        self.stale = set()        # (pid, correlation.id) — 끝을 못 보고 버린 infer (이 번호로는 짝을 짓지 않는다)
        self.seen_pids = set()    # 세그먼트를 한 번이라도 받은 pid — 다음 세그먼트 시작이 곧 경계
        self.last_cev = {}        # (pid, tid) → 호출 스레드의 직전 변환 이벤트 이름 (결과 수신 판별용)
        self.caller_tids = {}     # pid → infer 를 부른 적 있는 스레드 집합 (호출 스레드가 하나뿐인 프로세스 판별)
        self.last_ts = 0
        # infer 번호를 받은 사건은 그 infer 가 닫힐 때까지 붙잡아 둔다. infer 가 끝을 못 보고 버려지면(trace 가
        # 도중에 꺼짐 · 세그먼트 잘림) api 레코드가 없으므로, 붙잡은 사건들을 짝 없는 번호로 돌려 내보낸다.
        self.pending = {}         # (pid, correlation.id) → [record]

    def _dev(self, pid):
        """pid → device.id. mbltml ProcessInfos 로 본 것이 없거나 모호하면 /proc/<pid>/fd 를 본다.
           한 프로세스가 카드 여러 장을 열면(정할 수 없음) 싣지 않고 unresolved 로 센다."""
        if not self.handle:
            return None
        d = self.handle.pid_devs.get(pid)
        if not d or len(d) != 1:
            d = self.handle.devs_of(pid)
        if d and len(d) == 1:
            return next(iter(d))
        self.handle.unresolved += 1
        return None

    def _new_unmatched(self, pid):
        n = self.unmatched_seq[pid] = self.unmatched_seq.get(pid, 0) + 1
        return self.UNMATCHED_BASE + n

    def _only_open(self, pid):
        """열린 infer 가 '확실히' 하나뿐이면 그 번호. 추적하지 않는 호출(경계에서 버린 infer 의 스레드)이 있으면
           다른 호출이 보이지 않을 뿐일 수 있으므로 None (2026-10-20 실측: 경계 직후 틀린 짝 원인)."""
        o = self.infer_open.get(pid, {})
        if len(o) == 1 and not any(p == pid for p, _ in self.orphan_tids):
            return next(iter(o.values()))
        return None

    def _corr(self, pid, name):
        """작업 밖 사건 — 시작하는 순간 열린 infer 가 확실히 하나면 그 번호."""
        o = self.infer_open.get(pid)
        if self._only_open(pid) is not None:
            return next(iter(o.values()))
        if o and len(o) > 1:
            self.ambiguous += 1
        else:
            self.unmatched += 1
        return self._new_unmatched(pid)

    def _out(self, out, pid, r, corr):
        """번호가 정해진 사건 레코드를 낸다 — 주인 infer 가 아직 열려 있으면 닫힐 때까지 붙잡는다."""
        if corr < self.UNMATCHED_BASE and (pid, corr) in self.stale:
            self.unmatched += 1
            corr = self._new_unmatched(pid)
        r["correlation.id"] = corr
        if corr < self.UNMATCHED_BASE and corr in self.infer_open.get(pid, {}).values():
            self.pending.setdefault((pid, corr), []).append(r)
        else:
            out.append(r)

    def _release(self, out, pid, corr, ok):
        """infer 가 닫히면(ok) 붙잡은 사건을 그대로, 버려지면 짝 없는 번호로 바꿔 내보낸다."""
        for r in self.pending.pop((pid, corr), []):
            if not ok:
                self.unmatched += 1
                r["correlation.id"] = self._new_unmatched(pid)
            out.append(r)

    def _resolve(self, out, pid, job, final=False):
        """작업의 주인을 정해 붙잡은 사건을 낸다 (수신 창이 지난 뒤 부른다)."""
        lo, hi = job.end, job.end + self.RECV_WINDOW_NS
        near = [c for t, c in self.recvs.get(pid, []) if lo <= t <= hi]   # None = 추적하지 않는 호출의 수신
        corr = None
        if job.mixed or job.headless:              # 다른 infer 의 작업이 섞였거나 앞부분이 빠짐 — 짝을 짓지 않는다
            job.single = None
            near = [None]
        if job.single is not None and (pid, job.single) in self.stale:
            job.single = None                      # 끝을 못 보고 버린 infer — 그 번호로 짝을 짓지 않는다
        near = [None if (c is not None and (pid, c.corr) in self.stale) else c for c in near]
        others = [c for c in near if c is None or c.corr != job.single]
        if job.single is not None and not others:
            # 작업 시작 때 열린 infer 가 하나뿐 — 그 infer. 단 수신 창에 다른 호출의 결과 수신이 있으면 믿지 않는다
            # (세그먼트 경계에서 다른 스레드의 infer 시작이 빠져 "하나뿐" 으로 잘못 보인 경우, 2026-10-20 실측)
            corr = job.single
        elif job.single is None and len(near) == 1 and near[0] is not None and \
                near[0].handoff is not None and near[0].handoff <= job.start:
            corr = near[0].corr                    # 수신 창 안의 유일한 호출, 작업 전에 넘겼음
            self.matched_multi += 1
        for r in job.recs:
            if corr is None:
                if len(near) > 1:
                    self.ambiguous += 1            # 같은 창에 결과 수신이 여럿
                else:
                    self.unmatched += 1            # 단서가 잘림 (수신 · 넘김 이벤트 없음)
                self._out(out, pid, r, self._new_unmatched(pid))
            else:
                self._out(out, pid, r, corr)
        job.recs = []

    def _flush(self, out, pid, now):
        """수신 창이 지난 작업을 정리하고, 더는 쓸 일 없는 수신 기록을 버린다."""
        q = self.done.get(pid, [])
        while q and q[0].end + self.RECV_WINDOW_NS < now:
            self._resolve(out, pid, q.pop(0))
        rv = self.recvs.get(pid)
        if rv:
            keep = (q[0].end if q else now) - self.RECV_WINDOW_NS
            k = 0
            while k < len(rv) and rv[k][0] < keep:
                k += 1
            del rv[:k]

    def _emit(self, out, pid, tid, name, st, en, corr):
        metric, extra = EVENT_MAP[name]
        r = {"metric": metric, "value": en - st, "unit": "ns", "ts": st,
             "process.id": pid, f"{metric}.start": st, f"{metric}.end": en}
        dev = self._dev(pid)
        if dev is not None:
            r["device.id"] = dev
        elif metric in ("kernel", "copy", "sync"):
            # 10-20 계약 §3a — kernel·copy·sync 는 device.id 가 함께 넣어야 하는 키. 모르면 조인에서도 빠지므로
            # 레코드를 만들지 않고 개수만 센다 (profiler.device.unresolved). 짝 판정용 상태는 이미 갱신됐다.
            self.no_device += 1
            return
        r.update(extra)
        if metric == "api":
            r["thread.id"] = tid                  # 스키마 api.thread.id → 공통 차원 키 thread.id
        if metric == "kernel":
            h = zlib.crc32(name.encode())
            r["kernel.name.hash"] = h
            if (pid, h) not in self.names_sent:
                self.names_sent.add((pid, h))
                out.append({"metric": "kernel.name.full", "value": name, "unit": "{name}",
                            "ts": st, "process.id": pid, "kernel.name.hash": h,
                            **({"device.id": dev} if dev is not None else {})})
        if isinstance(corr, _Job):
            corr.recs.append(r)                    # 작업의 주인이 정해질 때까지 붙잡는다
        elif metric == "api":
            r["correlation.id"] = corr
            out.append(r)
        else:
            self._out(out, pid, r, corr)

    def _drop_call(self, out, pid, tid, c):
        """이 infer 를 끝을 못 본 것으로 버리고, 같은 스레드의 다음 infer 끝(시작을 못 본 것)도 버리게 표시한다."""
        self.calls[pid].pop(tid, None)
        c.closed = True
        self.infer_open.get(pid, {}).pop(tid, None)
        st = self.open.get((pid, tid, "infer"))
        if st:
            st.pop()
        self.stale.add((pid, c.corr))
        self._release(out, pid, c.corr, ok=False)
        self.incomplete += 1
        self.orphan_tids.add((pid, tid))           # 이 스레드의 다음 infer 끝(E)은 시작이 없는 것 — 버린다

    def _boundary(self, out, pid):
        """세그먼트 경계 — 주입기가 stop(파일 쓰기)하는 35~49 ms 동안 trace 가 꺼져 있고 호출 스레드는 계속 돈다
           (2026-10-20 실측). 그래서 경계에서 열려 있던 infer 는 '빈틈 내내 멈춰 있다 이어진 것' 인지 '빈틈 안에서
           끝나고 다음 infer 가 시작된 것' 인지 이벤트로 구별할 수 없다. 뒤의 경우를 그대로 두면 두 infer 에 걸친
           api 와 틀린 짝이 생긴다(실측). 그래서 경계에서 열린 infer 는 모두 버리고(미완료), 경계 뒤에 시작이 보인
           infer 만 짝짓기에 쓴다."""
        single_caller = len(self.caller_tids.get(pid, ())) == 1
        for tid, c in list(self.calls.get(pid, {}).items()):
            if single_caller and c.has_job:
                # 호출 스레드가 하나뿐이고 이 infer 의 작업이 이미 시작됐다 — 경계 뒤에 새 작업이 보이면 그때 버린다
                # (infer 하나에 작업 하나이므로 두 번째 작업 = 빈틈 안에서 다음 infer 로 넘어간 것). 아니면 그대로 이어진다.
                c.crossed = True
            else:
                self._drop_call(out, pid, tid, c)

    def _caller_event(self, out, pid, tid, name, ph, ts):
        """호출 스레드의 넘김 · 수신 시점을 기록한다 (레코드로는 내지 않는 세부 단계)."""
        c = self.calls.get(pid, {}).get(tid)
        if name == "convert from buffer" and ph == "B":
            # 결과 수신 = 연속된 convert from buffer 의 첫 번째. 추적하지 않는 호출(경계에서 버린 infer 등)의 수신도
            # 남긴다 — 그래야 그 호출의 작업을 엉뚱한 호출에 붙이지 않는다 (2026-10-20 실측: 6스레드에서 틀린 짝 원인)
            if self.last_cev.get((pid, tid)) != "convert from buffer":
                owner = c if (c is not None and c.recv is None) else None
                self.recvs.setdefault(pid, []).append((ts, owner))
                if owner is not None:
                    c.recv = ts
            self.last_cev[(pid, tid)] = name
            return
        self.last_cev[(pid, tid)] = name
        if c is None:
            return
        if name == "convert to buffer" and ph == "B" and c.handoff is not None:
            self._drop_call(out, pid, tid, c)      # convert to buffer 는 infer 마다 한 번 — 두 번째면 새 infer
            return
        if name == "convert to buffer" and ph == "E" and c.handoff is None:
            c.handoff = ts

    def _job_start(self, out, pid, tid, ts, stage=0, headless=False):
        old = self.job_on.pop((pid, tid), None)
        if old is not None:                        # 끝을 못 본 이전 작업 (세그먼트 잘림) — 수신 창을 쓸 수 없음
            old.end = -self.RECV_WINDOW_NS * 2
            self._resolve(out, pid, old)
        single = self._only_open(pid)
        if single is not None:
            c = next((x for x in self.calls.get(pid, {}).values() if x.corr == single), None)
            if c is not None and c.has_job:
                if c.crossed:                      # 경계를 넘은 infer 에 두 번째 작업 — 빈틈 안에서 다음 infer 로 넘어감
                    self._drop_call(out, pid, c.tid, c)
                single = None                      # 이 작업의 주인(시작을 못 본 infer)은 알 수 없다
            elif c is not None:
                c.has_job = True
        if headless:
            single = None                          # 앞부분이 빈틈에 빠진 작업 — 주인을 확신할 수 없다
        job = self.job_on[(pid, tid)] = _Job(single, ts, stage, headless)
        return job

    def _job_stage(self, out, pid, job, name):
        """작업 안의 단계 순서를 확인한다. 이미 나온 단계가 다시 시작되거나 순서가 거꾸로면, 세그먼트 경계 빈틈에서
           앞 infer 의 작업 뒷부분과 다음 infer 의 작업 앞부분이 빠지고 남은 조각이 이어 붙은 것이다.
           그 작업은 짝을 짓지 않고, 경계를 넘어 이어 보던 infer 는 버린다 (그대로 두면 다음 infer 의 끝이 붙는다)."""
        st = JOB_STAGE[name]
        if st > job.stage:
            job.stage = st
            return
        if not job.mixed:
            job.mixed = True
            if job.single is not None:
                c = next((x for x in self.calls.get(pid, {}).values() if x.corr == job.single), None)
                if c is not None and c.crossed:
                    self._drop_call(out, pid, c.tid, c)

    def feed(self, events):
        out = []
        events = [e for e in events if isinstance(e, dict) and "ts" in e]
        events.sort(key=lambda e: (e["ts"], 0 if e.get("ph") == "E" else 1))
        if self.boundaries:                        # callback: 파일 하나 = 세그먼트 하나
            for p_ in {e.get("pid") for e in events}:
                if p_ in self.seen_pids:
                    self._boundary(out, p_)
                self.seen_pids.add(p_)
        for e in events:
            name, ph = e.get("name"), e.get("ph")
            pid, tid, ts = e.get("pid"), e.get("tid"), int(e["ts"]) * US
            self.last_ts = max(self.last_ts, ts)
            if name in ("convert to buffer", "convert from buffer"):
                self._caller_event(out, pid, tid, name, ph, ts)
            if name not in EVENT_MAP:
                if ph in ("B", "X"):
                    self.filtered += 1
                continue
            is_caller = tid in self.calls.get(pid, {})
            if name == "copy to npu" and ph == "B" and not is_caller:
                self._job_start(out, pid, tid, ts)
            job = None if name == "infer" or is_caller else self.job_on.get((pid, tid))
            if name in JOB_STAGE and ph in ("B", "X") and not is_caller:
                if job is None:                    # copy to npu 없이 시작 — 앞부분이 빈틈에 빠진 작업
                    job = self._job_start(out, pid, tid, ts, stage=JOB_STAGE[name], headless=True)
                elif name != "copy to npu" or job.start != ts:
                    self._job_stage(out, pid, job, name)
            if ph == "X":
                if name == "infer":
                    corr = self.infer_seq[pid] = self.infer_seq.get(pid, 0) + 1
                else:
                    corr = job if job is not None else self._corr(pid, name)
                self._emit(out, pid, tid, name, ts, ts + int(e.get("dur", 0)) * US, corr)
            elif ph == "B":
                if name == "infer":
                    self.orphan_tids.discard((pid, tid))
                    o = self.infer_open.setdefault(pid, {})
                    if tid in o:                   # 같은 스레드에 끝 못 본 infer 가 남아 있으면(끝이 잘림) 버린다
                        old_corr = o.pop(tid)
                        self.stale.add((pid, old_corr))    # 아직 짝이 안 정해진 작업이 이 번호를 받지 않게
                        self._release(out, pid, old_corr, ok=False)
                        st = self.open.get((pid, tid, name))
                        if st:
                            st.pop()
                        old = self.calls.get(pid, {}).pop(tid, None)
                        if old is not None:
                            old.closed = True
                        self.incomplete += 1
                    corr = self.infer_seq[pid] = self.infer_seq.get(pid, 0) + 1
                    o[tid] = corr
                    self.calls.setdefault(pid, {})[tid] = _Call(corr, tid)
                    self.caller_tids.setdefault(pid, set()).add(tid)
                else:
                    corr = job if job is not None else self._corr(pid, name)
                self.open.setdefault((pid, tid, name), []).append((ts, corr))
            elif ph == "E":
                if name == "infer" and (pid, tid) in self.orphan_tids:
                    self.orphan_tids.discard((pid, tid))   # 시작을 못 본 infer 의 끝
                    self.incomplete += 1
                    continue
                st = self.open.get((pid, tid, name))
                if not st:
                    self.incomplete += 1           # 시작 없는 끝 — 세그먼트 앞쪽이 잘린 것
                    continue
                s, corr = st.pop()
                if name == "infer":
                    self.infer_open.get(pid, {}).pop(tid, None)
                    c = self.calls.get(pid, {}).pop(tid, None)
                    if c is not None:
                        c.closed = True
                if ts >= s:
                    self._emit(out, pid, tid, name, s, ts, corr)
                    if name == "infer":
                        self._release(out, pid, corr, ok=True)
                else:
                    self.incomplete += 1
                    if name == "infer":
                        self.stale.add((pid, corr))
                        self._release(out, pid, corr, ok=False)
                if name == "copy from npu" and job is not None and corr is job:
                    job.end = ts                   # 작업 끝 → 결과 수신을 기다린다
                    self.job_on.pop((pid, tid), None)
                    self.done.setdefault(pid, []).append(job)
            if pid in self.done:
                self._flush(out, pid, ts)
        return out

    def finish(self):
        """run 끝 — 끝을 못 본 B 는 미완료로 센다 (값을 지어내지 않는다).
           짝이 안 정해진 작업과 닫히지 않은 infer 에 붙잡혀 있던 사건은 짝 없는 번호로 바꿔 돌려준다."""
        out = []
        for pid, o in self.infer_open.items():     # 끝을 못 본 infer — 그 번호로는 짝을 짓지 않는다
            for corr in o.values():
                self.stale.add((pid, corr))
        for (pid, _), job in list(self.job_on.items()):
            job.end = -self.RECV_WINDOW_NS * 2         # 끝을 못 본 작업 — 수신 창을 쓸 수 없음
            self._resolve(out, pid, job)
        self.job_on.clear()
        for pid, q in self.done.items():
            for job in q:
                self._resolve(out, pid, job)
        self.done.clear()
        for (pid, corr) in list(self.pending):
            self._release(out, pid, corr, ok=False)
        self.incomplete += sum(len(v) for v in self.open.values())
        self.open.clear()
        self.infer_open.clear()
        self.calls.clear()
        self.recvs.clear()
        self.orphan_tids.clear()
        self.last_cev.clear()
        self.caller_tids.clear()
        return out


def _load_trace(path):
    with open(path) as f:
        d = json.load(f)
    return d.get("traceEvents", []) if isinstance(d, dict) else d


_cb_parser = None
_file_parser = None


_req_dev = {}              # API 서버 pid → 정한 device.id (None = 못 정함). 서빙이 끝난 뒤 마지막 드레인에도 쓰려고 기억
REQ_DEV = {"process": 0, "dev_no": 0, "unresolved": 0}   # request.* 줄의 device.id 를 어디서 정했나 (봉투 · 카운터)


def _descendants(pid, depth=3):
    """pid 의 자식 · 손자 pid (vLLM: API 서버 → EngineCore). /proc/<pid>/task/*/children 을 읽는다."""
    out, frontier = set(), {pid}
    for _ in range(depth):
        nxt = set()
        for p in frontier:
            for f in glob.glob(f"/proc/{p}/task/*/children"):
                try:
                    nxt.update(int(x) for x in open(f).read().split())
                except (OSError, ValueError):
                    pass
        nxt -= out
        if not nxt:
            break
        out |= nxt
        frontier = nxt
    return out


def _request_device(handle, pid, hint):
    """request.* 의 device.id (11-09). 요청 기록은 API 서버가 남기지만 카드는 자식 EngineCore 가 연다 →
       ① API 서버의 자손이 실제로 연 카드가 하나면 그것 ② 못 찾으면 서빙 인자 dev_no(계약 §4: 100 + dev_no)
       ③ 카드가 여럿이거나 둘 다 없으면 넣지 않고 profiler.device.unresolved 로 센다 (추정으로 채우지 않음)."""
    if _req_dev.get(pid) is None or _req_dev[pid][1] != "process":   # 실제 카드로 정한 것만 고정, 나머지는 다시 봄
        devs = set()
        if handle is not None:
            for c in _descendants(pid):
                devs |= handle.pid_devs.get(c, set()) or handle.devs_of(c)
        if len(devs) == 1:
            _req_dev[pid] = (next(iter(devs)), "process")
        elif not devs and hint is not None:
            _req_dev[pid] = (DEVICE_BASE + hint, "dev_no")
        else:
            _req_dev[pid] = None
    return _req_dev[pid]


def read_requests(handle=None):
    """주입기가 vLLM API 서버에서 떨군 요청 기록(<pid>-r<seq>.req.jsonl)을 드레인 → request.* 묶음 줄 (10-20, 계약 §3b).
       줄은 주입기에서 이미 묶음 규칙대로 만들어져 있다 (metric · value · unit · ts · process.id · request.id).
       11-09: 줄마다 device.id 를 붙인다 (_request_device)."""
    recs = []
    for path in sorted(glob.glob(os.path.join(TRACE_DIR, "*.req.jsonl"))):
        try:
            with open(path) as f:
                rows = [json.loads(l) for l in f if l.strip()]
        except (OSError, ValueError):
            continue
        for r in rows:
            if isinstance(r, dict) and str(r.get("metric", "")).startswith("request.") and r.get("value") is not None:
                hint = r.pop("xsc.dev_no", None)
                got = _request_device(handle, r.get("process.id"), hint if isinstance(hint, int) else None)
                if got is None:
                    REQ_DEV["unresolved"] += 1
                else:
                    r["device.id"] = got[0]
                    REQ_DEV[got[1]] += 1
                recs.append(r)
        try:
            os.unlink(path)
        except OSError:
            pass
    return recs


def read_callback(ts, handle):
    """서빙 프로세스에 주입된 mblt_inject/sitecustomize.py 가 떨군 완료 조각(<pid>-<seq>.json)을 드레인하고,
       vLLM 요청 기록(request.*)도 함께 낸다."""
    recs = read_requests(handle)
    for path in sorted(glob.glob(os.path.join(TRACE_DIR, "*.json")),
                       key=lambda p: os.path.basename(p)):
        try:
            evs = _load_trace(path)
        except (OSError, ValueError):
            continue                               # 아직 쓰는 중이거나 깨짐 — 다음 주기에
        recs.extend(_cb_parser.feed(evs))
        try:
            os.unlink(path)
        except OSError:
            pass
    return recs


def read_file(handle):
    """세션 trace JSON (qbruntime start_tracing_events 결과). run 끝에 한 번."""
    recs = []
    paths = []
    for pat in [p for p in TRACE_FILES.split(",") if p.strip()]:
        paths.extend(sorted(glob.glob(os.path.expanduser(pat.strip()))))
    for path in paths:
        try:
            recs.extend(_file_parser.feed(_load_trace(path)))
        except (OSError, ValueError) as e:
            print(f'[measurer] trace 파일 읽기 실패 {path}: {e}', flush=True)
    recs.extend(_file_parser.finish())
    return recs


# 이 측정기가 지원하는 Kind — Mobilint 는 셋 다
SUPPORTED = {'poll', 'callback', 'file'}


def check_kind(kind):
    """고른 Kind 를 이 환경에서 실제로 돌릴 수 있는지 시작 전에 확인 (11-05, 계약 §6d S5).
       못 쓰면 사유 문자열, 쓸 수 있으면 None. 못 쓰는 Kind 만 끄고 측정기는 계속 돈다."""
    if kind in FAKE_FAIL:                          # 시험용: XSC_FAKE_FAIL=callback 또는 file
        return f'시험: {kind} 준비 실패 (XSC_FAKE_FAIL={kind})'
    if kind == 'callback':
        # 주입기와 주고받는 폴더 — 만들 수 있고 쓸 수 있어야 한다. 다른 계정이 먼저 만든 폴더면 여기서 걸린다
        # (11-04 mario: /tmp/xsc-mblt 를 다른 계정이 만들어 두어 PermissionError 로 측정기가 끝났던 상황)
        try:
            os.makedirs(TRACE_DIR, exist_ok=True)
        except OSError as e:
            return f'{TRACE_DIR} 를 만들 수 없음 — {type(e).__name__}: {e.strerror or e}'
        probe = os.path.join(TRACE_DIR, f'.xsc_probe.{os.getpid()}')
        try:
            with open(probe, 'w'):
                pass
            os.unlink(probe)
        except OSError as e:
            try:
                st = os.stat(TRACE_DIR)
                import pwd
                owner = pwd.getpwuid(st.st_uid).pw_name
            except Exception:
                owner = '?'
            return f'{TRACE_DIR} 에 쓸 수 없음 (주인 {owner}) — {type(e).__name__}: {e.strerror or e}. --trace-dir 로 다른 폴더를 주면 됨'
        return None
    if kind == 'file':
        # 결과 파일은 서빙이 끝날 때 생길 수 있어 시작 때 파일이 없는 건 정상 (11-06) — 그 파일이 생길 폴더만 본다
        for pat in [x.strip() for x in TRACE_FILES.split(',') if x.strip()]:
            d = os.path.dirname(os.path.expanduser(pat)) or '.'
            if not os.path.isdir(d):
                return f'결과 파일 폴더 {d} 가 없음'
            if not os.access(d, os.R_OK | os.X_OK):
                return f'결과 파일 폴더 {d} 를 읽을 수 없음'
    return None


def kind_status(sdk_ok, sdk_err=None, unusable=None):
    """봉투에 실을 enabled / disabled. 선택 안 됨 · 미지원 · SDK 사용 불가 · 이 환경에서 못 씀을 구분해 사유를 남긴다."""
    unusable = unusable or {}
    active = set(KINDS & SUPPORTED)
    disabled = []
    for k in sorted(unusable):                     # 11-05 §6d S5 — 그 Kind 만 끈다
        if k in active:
            active.discard(k)
            disabled.append({"adapter": f"{SOURCE}/{k}", "reason": f"이 환경에서 못 씀 ({unusable[k]})"})
    if not sdk_ok and 'poll' in active:
        active.discard('poll')
        disabled.append({"adapter": f"{SOURCE}/poll", "reason": f"SDK 사용 불가 ({sdk_err or _SDK_ERR or 'mbltml 초기화 실패'})"})
    if 'file' in active and not TRACE_FILES:
        active.discard('file')
        disabled.append({"adapter": f"{SOURCE}/file", "reason": "trace 파일 미지정 (--trace-file)"})
    for k in ('poll', 'callback', 'file'):
        if k not in SUPPORTED:
            disabled.append({"adapter": f"{SOURCE}/{k}", "reason": "미지원 (SDK 가 이 Kind 를 제공하지 않음)"})
        elif k not in KINDS:
            disabled.append({"adapter": f"{SOURCE}/{k}", "reason": f"선택 안 됨 (kind {k})"})
    enabled = [SOURCE] if active else []
    return enabled, disabled, active


# ══════════════════════════════════════════════════════════════════════════
#  envelope · 시계 · 전송 (example_measurer.py 와 같음)
# ══════════════════════════════════════════════════════════════════════════
def clock_anchor(offset_a):
    m0 = mono_ns()
    rt = time.clock_gettime_ns(time.CLOCK_REALTIME)
    m1 = mono_ns()
    return {"reference": "CLOCK_MONOTONIC",
            "monotonic_ns": (m0 + m1) // 2,
            "realtime_ns": rt,
            "read_uncertainty_ns": m1 - m0,
            "offset_a": offset_a}


def measure_offset_a(handle):
    """poll: 호출 시각을 ts 로 쓰므로 0.
       trace: qbruntime 이 CLOCK_MONOTONIC(µs)을 그대로 찍으므로 0 (해상도 1µs)."""
    return {SOURCE: 0}


def envelope(handle, status):
    enabled, disabled, _ = status
    return {"type": "envelope", "schema": "xsc/0.2", "run.id": RUN_ID,
            "node.id": NODE_ID,
            "measurer.version": "mobilint-measurer/0.2",
            "host": {"hostname": platform.node(), "kernel": platform.release(),
                     "timezone": time.strftime("%Z%z"),
                     "boot_id": read_boot_id(),
                     "machine_id": read_machine_id(),
                     "cpu_model": read_cpu_model(),
                     "addresses": read_addresses()},
            "clock": clock_anchor(measure_offset_a(handle)),
            "devices": read_inventory(handle),
            "adapters.enabled": enabled,
            "adapters.disabled": disabled,
            "adapters.diagnostics": {"spool": {
                                          "format": ".ndjson.zst" if SPOOL_ZSTD and _load_zstd() else ".ndjson",
                                          "max_mb": SPOOL_MAX_MB, "keep": SPOOL_KEEP,
                                          "rule": "회차마다 닫힌 zstd 프레임 · 파일마다 첫 줄 봉투 · ack 된 파일만 지움 · "
                                                  "디스크가 차면 버리고 profiler.record.dropped"},
                                      "mobilint": {
                                                  "board_power": {"rule": "칩 여러 개 보드(MLA400 등, 같은 PCIe 스위치 아래)는 보드 전력 · 전압 · 전류"
                                                                          "(accel.power.draw · accel.voltage · accel.current)가 칩 하나에만 보드 전체 값으로 찍힘 — "
                                                                          "그 칩 레코드에 xsc.board_sum=true · xsc.board_chips, 나머지 칩은 미발행 (0 을 내지 않음). "
                                                                          "칩별 전력은 accel.power.npu",
                                                                  "devices": {str(d): (f"보드 합 (칩 {len(b['chips'])}개: {b['chips']})" if d == b["on"]
                                                                                       else f"미발행 — 보드 전력은 {b['on']} 에 합산")
                                                                              for d, b in sorted((handle.board if handle else {}).items())}},
                                                  "power_npu": {"rule": f"mbltmlGetExtraPmicPower — 선택 ID == NPU({NPU_PMIC_ID}) 이고 "
                                                                        f"전압 {NPU_CORE_V[0]}~{NPU_CORE_V[1]} V 일 때만 발행, "
                                                                        "아니면 미발행 + profiler.power_npu.skipped 로 집계",
                                                                "probe": {str(k): v for k, v in (handle.pnpu_probe.items() if handle else [])}},
                                                  "requests": {"source": "vLLM OutputProcessor._update_stats_from_finished (주입기 훅, API 서버)",
                                                               "rule": "phase 마다 한 묶음 — prefill(0) ts=prefill 시작 · token.count=입력−캐시, "
                                                                       "decode(1) ts=first_token · token.count=출력−1 · arrival 은 벽시계→monotonic",
                                                               "process.id": "API 서버 pid",
                                                               "device.id": "API 서버의 자식 EngineCore 가 연 카드가 하나면 그것, "
                                                                            "못 찾으면 서빙 인자 dev_no → 100+dev_no, 여럿이면 빼고 "
                                                                            "profiler.device.unresolved 로 셈 (11-09)"},
                                                  "trace_dir": TRACE_DIR, "trace_files": TRACE_FILES,
                                                  "interval_s": INTERVAL,
                                                  "trace_clock": "CLOCK_MONOTONIC us",
                                                  "derived": {"correlation.id": {
                                                      "source": "SDK 미제공 → 측정기 유도 (qbruntime trace 에 호출↔작업 연결 번호 없음)",
                                                      "api": "infer 마다 프로세스 안 순번 1, 2, …",
                                                      "events": "작업 스레드의 copy to npu ~ copy from npu 를 작업 하나로 묶고, "
                                                                "그 안의 copy·kernel·sync 에 작업의 주인 infer 번호 (1:N)",
                                                      "owner_single": "작업 시작 때 열린 infer 가 확실히 하나면 그 infer — 단 작업 끝 1 ms 안에 "
                                                                      "다른 호출의 결과 수신이 있으면 쓰지 않음",
                                                      "owner_multi": "열린 infer 가 여럿(한 프로세스 다중 스레드 동시 infer)이면 작업 끝 1 ms 안에 "
                                                                     "결과를 받은(첫 convert from buffer) 호출이 딱 하나이고 그 호출이 작업 시작 전에 "
                                                                     "넘겼을(convert to buffer 끝) 때만",
                                                      "segment_boundary": "callback 은 주입기가 1초마다 stop(35~49 ms 동안 trace 꺼짐)하므로 경계에서 "
                                                                          "열려 있던 infer 는 버린다(미완료). 호출 스레드가 하나뿐이고 작업이 이미 "
                                                                          "시작된 infer 는 이어 보되, 경계 뒤 두 번째 작업이 보이면 버린다",
                                                      "job_stage_check": "작업 안에서 copy to npu → run npu → wait core → copy from npu 는 각각 "
                                                                         "한 번씩 이 순서로만 시작 — 이미 나온 단계가 다시 시작되거나 순서가 거꾸로면 "
                                                                         "서로 다른 infer 의 작업이 섞인 것으로 보고 짝을 짓지 않으며(이어 보던 infer 는 버림), "
                                                                         "copy to npu 없이 시작된 작업(앞부분이 빈틈에 빠짐)도 짝을 짓지 않는다",
                                                      "unmatched": f"주인을 정하지 못하면 {TraceParser.UNMATCHED_BASE} 이상 번호(어떤 api 와도 조인 안 됨) — "
                                                                   "profiler.correlation.unmatched(단서 잘림) / .ambiguous(후보 여럿) 로 집계, "
                                                                   ".matched_multi = 다중 호출에서 짝을 지은 작업 수",
                                                      "validated": "2026-10-20 실시간 callback 정답 비교(스레드별 다른 모델 1·3·6 스레드) 틀린 짝 0, "
                                                                   "조인 96.7~99.5%; 공유 모델 4스레드 조인 98.3%; vLLM-mblt 3카드 batch 1 조인 99.89%"}}}},
            "workload": os.environ.get("XSC_WORKLOAD", "mobilint run")}


def read_cpu_model():
    try:
        with open("/proc/cpuinfo") as f:
            for line in f:
                if line.startswith("model name"):
                    return line.split(":", 1)[1].strip()
    except OSError:
        pass
    return platform.processor() or "unknown"


def read_addresses():
    """비루프백 IPv4 {if, addr} — 식별 보조용(키 아님). ip 명령 없이 ioctl 로."""
    import fcntl, struct
    out = []
    try:
        names = [n for _, n in socket.if_nameindex() if n != "lo"]
    except OSError:
        return out
    s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    for n in names:
        try:
            r = fcntl.ioctl(s.fileno(), 0x8915, struct.pack("256s", n[:15].encode()))   # SIOCGIFADDR
            out.append({"if": n, "addr": socket.inet_ntoa(r[20:24])})
        except OSError:
            pass
    s.close()
    return out


def read_boot_id():
    try:
        with open("/proc/sys/kernel/random/boot_id") as f:
            return f.read().strip()
    except OSError:
        return None


def read_machine_id():
    for p in ("/etc/machine-id", "/var/lib/dbus/machine-id"):
        try:
            with open(p) as f:
                v = f.read().strip()
                if v:
                    return v
        except OSError:
            pass
    return None


# ══════════════════════════════════════════════════════════════════════════
#  전송 (10-20, 계약 §1 · §6b) — example_measurer.py 의 Spool · Sender 를 그대로 옮김
#   측정 스레드: 레코드에 seq 를 붙여 스풀 파일에 쓴다 (항상). 소켓은 만지지 않는다.
#   전송 스레드: 연결 → 봉투 → (시계 측정 동안 레코드 안 보냄) → resume N → N+1 번부터 스풀을 읽어 보냄.
#                끊기면 RECONNECT_SEC 뒤 다시. 수집기의 ack 로 저장 확인.
#   읽기 스레드: time_probe → 전송 잠금을 먼저 잡고 시각을 읽어 즉시 time_echo · resume · ack 처리.
# ══════════════════════════════════════════════════════════════════════════
class _Zstd:
    """시스템 libzstd 를 ctypes 로 직접 부른다 (파이썬 zstandard 모듈 없이). 프레임 하나씩 한 번에 압축 · 해제."""
    LEVEL = 3                               # zstd 기본 레벨

    def __init__(self, lib):
        self.lib = lib
        lib.ZSTD_compressBound.restype = ctypes.c_size_t
        lib.ZSTD_compressBound.argtypes = [ctypes.c_size_t]
        lib.ZSTD_compress.restype = ctypes.c_size_t
        lib.ZSTD_compress.argtypes = [ctypes.c_void_p, ctypes.c_size_t, ctypes.c_char_p, ctypes.c_size_t, ctypes.c_int]
        lib.ZSTD_decompress.restype = ctypes.c_size_t
        lib.ZSTD_decompress.argtypes = [ctypes.c_void_p, ctypes.c_size_t, ctypes.c_char_p, ctypes.c_size_t]
        lib.ZSTD_isError.restype = ctypes.c_uint
        lib.ZSTD_isError.argtypes = [ctypes.c_size_t]

    def compress(self, data):
        cap = self.lib.ZSTD_compressBound(len(data))
        buf = ctypes.create_string_buffer(cap)
        n = self.lib.ZSTD_compress(buf, cap, data, len(data), self.LEVEL)
        if self.lib.ZSTD_isError(n):
            raise ValueError('zstd 압축 실패')
        return buf.raw[:n]

    def decompress(self, data, size):
        buf = ctypes.create_string_buffer(max(size, 1))
        n = self.lib.ZSTD_decompress(buf, size, data, len(data))
        if self.lib.ZSTD_isError(n) or n != size:
            raise ValueError('zstd 해제 실패')
        return buf.raw[:n]


def _load_zstd():
    for name in (ctypes.util.find_library('zstd'), 'libzstd.so.1'):
        if name:
            try:
                return _Zstd(ctypes.CDLL(name))
            except OSError:
                pass
    return None


class Spool:
    """스풀 — 분할된 파일들 <run.id>.ndjson[.zst], <run.id>.ndjson.<번호>[.zst] (xsc_spool_replay.py 가 찾는 이름). 파일마다 첫 줄은 봉투, 이후 레코드 (seq 1, 2, 3 …).
       - 측정 스레드는 append 로 모으기만 하고, 회차 끝 commit 에서 seq 를 붙여 **한 프레임**으로 쓴다
         (zstd 면 회차마다 닫힌 zstd 프레임 → 파일이 언제나 zstdcat 으로 끝까지 풀림 · 계약 §1 .zst = 같은 NDJSON 의 zstd 스트림).
       - seq → (파일, 프레임 위치) 색인으로 "N번부터 다시 읽기" (계약 §6b) — 그 프레임만 풀어 읽는다.
       - 파일이 SPOOL_MAX_MB 를 넘으면 새 파일. SPOOL_KEEP 개를 넘으면 **수집기가 ack 한 파일만** 오래된 것부터 지운다
         (ack 전 파일은 재전송 원본이라 지우지 않는다).
       - 디스크가 차서 쓰지 못하면: ack 된 파일을 지워 공간을 만들고 한 번 더 → 그래도 안 되면 그 회차 레코드를 버리고
         profiler.record.dropped 로 센다 (계약 §0·§6). 버린 레코드에는 seq 를 주지 않는다 → 수집기 쪽 번호에 빈칸이 없다.
         반쯤 쓴 프레임은 잘라내 파일을 깨끗하게 둔다. 다음 회차에 다시 시도한다."""

    def __init__(self, folder, run_id, max_mb=0, keep=0, compress=True):
        os.makedirs(folder, exist_ok=True)
        self.folder, self.run_id = folder, run_id
        self.max_b = int(max_mb * (1 << 20)) if max_mb > 0 else 0
        self.keep = keep
        self.z = _load_zstd() if compress else None
        self.ext = '.zst' if self.z else ''
        self.env_line = None
        self.segs = []                      # [{no, path, fd, size, last}] — 오래된 것부터
        self.seg_no = 0
        self.index = []                     # [(first, last, path, offset, clen, ulen)] — 프레임마다
        self.firsts = []                    # index 의 first 만 (bisect 용)
        self.pending = []                   # 이번 회차에 모은 레코드 (아직 seq 없음)
        self.last = 0                       # 마지막으로 디스크에 쓴 seq
        self.cv = threading.Condition()     # 새 프레임이 생기면 전송 스레드를 깨운다
        self.done = False                   # 측정이 끝나 더 쓸 게 없음
        self.acked = lambda: 0              # 수집기가 저장 확인한 마지막 seq (Sender 가 채움)
        self.dropped = 0                    # 디스크에 못 써 버린 레코드 수
        self.deleted = 0                    # 지운 파일 수
        self.failing = False                # 지금 쓰기 실패 중인가 (경고는 상태가 바뀔 때만)

    @property
    def path(self):
        return os.path.join(self.folder, f'{self.run_id}.ndjson*{self.ext}')

    def files(self):
        return [g['path'] for g in self.segs]

    def _frame(self, data):
        return self.z.compress(data) if self.z else data

    def _open_seg(self):
        """새 파일을 열고 첫 줄(봉투)을 쓴다 — 파일 하나만 사후 전달해도 봉투가 있도록."""
        no = self.seg_no + 1
        name = f'{self.run_id}.ndjson' if no == 1 else f'{self.run_id}.ndjson.{no - 1:03d}'
        path = os.path.join(self.folder, name + self.ext)
        fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o644)
        try:
            frame = self._frame(self.env_line)
            self._write_all(fd, frame)
            os.fsync(fd)
        except OSError:
            os.close(fd)
            try:
                os.unlink(path)
            except OSError:
                pass
            raise
        self.seg_no = no
        self.segs.append({"no": no, "path": path, "fd": fd, "size": len(frame), "last": None})

    @staticmethod
    def _write_all(fd, data):
        view = memoryview(data)
        while view:
            n = os.write(fd, view)
            view = view[n:]

    def write_envelope(self, env):
        self.env_line = json.dumps(env, ensure_ascii=False).encode() + b'\n'
        self._open_seg()

    def append(self, rec):
        """측정 스레드만 부른다. seq 는 commit 에서 디스크에 쓸 때 붙인다."""
        self.pending.append(rec)

    def _write_frame(self, frame):
        """현재 파일 끝에 프레임 하나. 실패하면 잘라내 되돌리고, ack 된 파일을 지워 한 번 더. → offset 또는 None"""
        for attempt in (0, 1):
            seg = self.segs[-1]
            off = seg["size"]
            try:
                self._write_all(seg["fd"], frame)
                os.fsync(seg["fd"])
                seg["size"] += len(frame)
                return off
            except OSError as e:
                err = e
                try:
                    os.ftruncate(seg["fd"], off)          # 반쯤 쓴 프레임을 잘라 파일을 깨끗하게
                except OSError:
                    pass
                if attempt == 0 and self._delete_acked(all_old=True):
                    continue
        if not self.failing:
            print(f'[measurer] ⚠ 스풀 쓰기 실패 ({err.strerror or err}) — 이 회차 레코드를 버리고 '
                  f'profiler.record.dropped 로 셈. 공간이 생기면 다음 회차부터 다시 씀', flush=True)
        self.failing = True
        return None

    def commit(self):
        """회차 끝 — seq 를 붙여 한 프레임으로 쓰고 fsync, 전송 스레드를 깨운다. 그다음 보관 정리 · 분할."""
        if self.pending:
            first = self.last + 1
            lines = []
            for k, rec in enumerate(self.pending):
                rec['seq'] = first + k
                lines.append(json.dumps(rec, ensure_ascii=False).encode() + b'\n')
            data = b''.join(lines)
            last = first + len(lines) - 1
            frame = self._frame(data)
            off = self._write_frame(frame)
            if off is None:
                self.dropped += len(lines)                # seq 를 되돌린다 — 버린 것에는 번호가 없다
            else:
                if self.failing:
                    print(f'[measurer] 스풀 쓰기 회복 — 그동안 버린 레코드 누계 {self.dropped}건', flush=True)
                    self.failing = False
                seg = self.segs[-1]
                with self.cv:
                    self.index.append((first, last, seg["path"], off, len(frame), len(data)))
                    self.firsts.append(first)
                    seg["last"] = last
                    self.last = last
                    self.cv.notify_all()
            self.pending = []
        self._delete_acked()
        if self.max_b and self.segs[-1]["size"] >= self.max_b:
            try:
                os.close(self.segs[-1]["fd"]); self.segs[-1]["fd"] = None
                self._open_seg()
            except OSError:                                 # 새 파일을 못 만들면 지금 파일에 계속 (다음 회차에 다시)
                if self.segs[-1]["fd"] is None:
                    self.segs[-1]["fd"] = os.open(self.segs[-1]["path"], os.O_WRONLY | os.O_APPEND)

    def _delete_acked(self, all_old=False):
        """ack 된 오래된 파일을 지운다. 평소엔 SPOOL_KEEP 개를 넘는 만큼만, 디스크가 찼을 때(all_old)는 ack 된 것 전부.
           지금 쓰는 파일과 ack 전 레코드가 든 파일은 지우지 않는다. → 하나라도 지웠으면 True"""
        acked = self.acked()
        removed = False
        while len(self.segs) > 1 and (all_old or (self.keep and len(self.segs) > self.keep)):
            old = self.segs[0]
            if old["last"] is not None and old["last"] > acked:
                break
            try:
                os.close(old["fd"]) if old["fd"] is not None else None
                os.unlink(old["path"])
            except OSError:
                pass
            with self.cv:
                k = 0
                while k < len(self.index) and self.index[k][2] == old["path"]:
                    k += 1
                del self.index[:k]; del self.firsts[:k]
            self.segs.pop(0)
            self.deleted += 1
            removed = True
        return removed

    def disk_mb(self):
        """10-30 규칙 5: 지금 남아 있는 스풀 파일들의 크기 합 (MB)"""
        return sum(g["size"] for g in self.segs) / (1 << 20)

    def finish(self):
        self.commit()
        with self.cv:
            self.done = True
            self.cv.notify_all()
        for g in self.segs:
            if g["fd"] is not None:
                os.close(g["fd"]); g["fd"] = None

    def read_from(self, seq, max_bytes=65536):
        """seq 번부터 최대 max_bytes 만큼의 줄을 돌려준다 → (bytes, 다음 seq). 그 번호가 든 프레임만 푼다.
           seq 가 이미 지운 파일에 있으면(수집기가 ack 뒤에 기록을 잃은 경우) 남아 있는 첫 번호부터."""
        with self.cv:
            last = self.last
            if seq > last or not self.index:
                return b'', seq
            k = max(bisect.bisect_right(self.firsts, seq) - 1, 0)
            frames = self.index[k:k + 64]
        out = []; size = 0; nxt = max(seq, frames[0][0])
        if nxt > seq:                       # 10-30: 지운 파일에 있던 번호를 건너뜀 — 조용히 넘어가지 않고 경고 · 건수 (계약 §6c)
            self.skipped = getattr(self, 'skipped', 0) + (nxt - seq)
            print(f'[measurer] ⚠ {seq}~{nxt - 1}번은 스풀에서 이미 지워져 보낼 수 없음 — 건너뜀 (누계 {self.skipped}건)', flush=True)
        for first, flast, path, off, clen, ulen in frames:
            if size >= max_bytes or nxt > last:
                break
            if flast < nxt:
                continue
            try:
                with open(path, 'rb') as r:
                    r.seek(off)
                    raw = r.read(clen)
            except OSError:
                continue
            data = self.z.decompress(raw, ulen) if self.z else raw
            lines = data.split(b'\n')[:-1]
            for line in lines[nxt - first:]:
                out.append(line + b'\n'); size += len(line) + 1
            nxt = flast + 1
        return b''.join(out), nxt


# class Sender — 10-30 부터 xsc_transport.py 의 Sender 를 씀 (파일 맨 위 import)


def main():
    global _cb_parser, _file_parser
    # SIGTERM(systemd stop · kill)도 Ctrl+C 와 같이 정상 종료 경로로 — 마지막 조각 · 카운터 · 스풀 · ack 를 마무리한다.
    # rounds 를 음수로 주면 이 신호가 올 때까지 계속 돈다 (vLLM 서빙 측정용).
    import signal
    signal.signal(signal.SIGTERM, lambda *_: (_ for _ in ()).throw(KeyboardInterrupt()))

    sdk_err = None
    try:
        handle = open_device()
    except Exception as e:
        # open() 실패 — 측정기는 죽지 않고 poll 만 끈다. 사유는 봉투 adapters.disabled 로 수집기에 전달된다.
        # 카드 목록은 sysfs 로 채운다 — 봉투 devices[] 가 비지 않게, callback · file 사건에 device.id 를 붙이게.
        sdk_err = str(e)
        handle = sysfs_handle()
        print(f'[measurer] SDK 열기 실패: {e} — poll 끄고 사유를 봉투에 남김 · '
              f'sysfs 로 카드 {len(handle.node_dev) if handle else 0}장 확인', flush=True)
    sdk_ok = handle is not None and handle.sdk
    enable_flag = os.path.join(TRACE_DIR, ".xsc_enable")
    unusable = {}
    for k in sorted(KINDS & SUPPORTED - ({'poll'} if not sdk_ok else set())):   # §6d S5 — 고른 Kind 를 못 쓰면 그 Kind 만 끔
        if k == 'file' and not TRACE_FILES:
            continue                                # 경로 미지정은 kind_status 가 따로 사유를 남김
        try:
            why = check_kind(k)
            if why is None and k == 'callback':
                # 주입기(mblt_inject)는 이 파일이 있을 때만 qbruntime trace · 요청 기록을 켠다 — trace 의 stop 이 서빙 프로세스
                # 안에서 파일을 써서 그 순간 추론이 기다린다(2026-10-20 실측: yolov8s 약 30 ms, vLLM-mblt 토큰당 0.1~0.2 ms).
                # 그래서 callback 을 모으는 동안만 켜고, 끝나면 지워 서빙을 원래 속도로 돌린다.
                with open(enable_flag, "w") as f:
                    f.write(f"{os.getpid()} {RUN_ID}\n")
        except Exception as e:
            why = f'{type(e).__name__}: {e}'
        if why:
            unusable[k] = why
            print(f'[measurer] ⚠ kind {k} 를 끔 — {why} (나머지는 계속)', flush=True)
    status = kind_status(sdk_ok, sdk_err, unusable)
    active = status[2]
    _cb_parser, _file_parser = TraceParser(handle, boundaries=True), TraceParser(handle)

    env = envelope(handle, status)
    spool = Spool(SPOOL_DIR, RUN_ID, SPOOL_MAX_MB, SPOOL_KEEP, SPOOL_ZSTD)
    spool.write_envelope(env)
    if 'spool' in FAKE_FAIL:                # 시험용: 레코드 50건 뒤 스풀 쓰기 실패 → 뼈대 오류(§6d E3) · 종료 코드 1
        _append = spool.append
        def _bad_append(r):
            if spool.last >= 50:
                raise OSError('시험: 스풀 쓰기 실패 (XSC_FAKE_FAIL=spool)')
            return _append(r)
        spool.append = _bad_append
    sender = Sender(spool, env, HOST, PORT, reconnect_sec=RECONNECT_SEC, ack_stall_sec=ACK_STALL_SEC,
                    send_timeout_sec=SEND_TIMEOUT_SEC, giveup_sec=GIVEUP_SEC)
    spool.acked = lambda: sender.acked      # ack 된 파일만 지우도록
    sender.start()                          # 수집기가 아직 없어도 된다 — 붙을 때까지 재시도
    print(f'[measurer] run.id={RUN_ID} · 스풀 {spool.path} '
          f'({"zstd" if spool.z else "압축 없음"} · 파일당 {f"{SPOOL_MAX_MB:g}" if SPOOL_MAX_MB else "무제한"}MB · 보관 {SPOOL_KEEP or "전부"}개)', flush=True)

    def emit(recs, source=SOURCE):
        for r in recs:
            r["run.id"] = RUN_ID
            r["source"] = source
            spool.append(r)                 # seq 를 붙여 스풀에. 소켓은 전송 스레드가
        return len(recs)

    if not active:                          # 11-05 §6d S1: 돌릴 Kind 가 없어도 끝내지 않는다 — 봉투 · 시계 응답 ·
        print(f'[measurer] ⚠ 수집할 Kind 가 없음 — 측정기는 계속 돌며 회차마다 profiler.clock.offset 만 냄. '
              f'사유: {[d["reason"] for d in status[1]]}', flush=True)   # 회차마다 clock.offset 으로 '살아 있음' 을 알림
    print(f'[measurer] kinds 선택 {sorted(KINDS)} · 지원 {sorted(SUPPORTED)} → 수집 {sorted(active)} · '
          f'주기 {INTERVAL}s · 디바이스 {len(handle.node_dev) if handle else 0}', flush=True)

    t0 = time.monotonic()
    rnd = 0
    spool_full = False
    crashed = None
    last_err = {}
    state = {'down': False, 'declared': False}

    def sync_state():
        """계약 §6c: 수집 끊김 · 재개를 상태 파일 <스풀 폴더>/<run.id>.state 에도 남긴다. 상태가 바뀔 때만 쓴다."""
        if sender.down == state['down']:
            return
        state['down'] = sender.down
        why = ''
        if sender.down:
            why = (sender.gave_up_why if not state['declared']
                   else f'ack 가 {sender.acked}번에서 전진하지 않음 (giveup {GIVEUP_SEC:g}초)')
            state['declared'] = True
        path = os.path.join(SPOOL_DIR, f'{RUN_ID}.state')
        try:
            with open(path + '.tmp', 'w', encoding='utf-8') as f:
                json.dump({"collector": "down" if sender.down else "up", "at": time.strftime('%Y-%m-%dT%H:%M:%S'),
                           "acked": sender.acked, "last_seq": spool.last, "run.id": RUN_ID, "why": why,
                           "spool": spool.path}, f, ensure_ascii=False)
                f.write('\n')
            os.replace(path + '.tmp', path)
        except OSError as e:                # 상태 파일을 못 써도 측정은 계속 — 다음 변화 때 다시 쓴다
            print(f'[measurer] ⚠ 상태 파일 {path} 를 쓰지 못함: {e}', flush=True)

    try:
        while ROUNDS < 0 or rnd < ROUNDS:
            # 10-30: 수집 끊김을 선언해도 측정은 계속 — 측정을 멈추는 건 스풀 크기 상한뿐 (계약 §6c 규칙 5)
            if SPOOL_DISK_MAX_MB > 0 and spool.disk_mb() > SPOOL_DISK_MAX_MB:
                spool_full = True
                print(f'[measurer] ✗ 스풀 {spool.disk_mb():.1f} MB 가 상한 --spool-disk-max-mb {SPOOL_DISK_MAX_MB:g} 를 넘음 — '
                      f'측정을 끝냄 ({spool.last}번까지 스풀에 있음)', flush=True)
                break
            sync_state()
            rnd += 1
            ts = mono_ns()
            # try 는 값을 모으는 부분만 감싼다. 스풀 쓰기(emit)는 뼈대라 밖에 둔다 — 뼈대 오류를 '회차 실패' 로
            # 삼키면 번호 · 스풀이 조용히 깨질 수 있다 → 아래 E3 로 가서 종료 코드 1 (계약 §6d)
            for k, fn in (('pids', lambda: track_pids(handle) if handle else {}),
                          ('poll', lambda: read_poll(ts, handle, procs)),
                          ('callback', lambda: read_callback(ts, handle))):
                if k != 'pids' and k not in active:
                    continue
                try:
                    got = fn()
                except Exception as e:      # §6d R2 — 회차 전체 실패: 이번 회차만 건너뛰고 다음 회차에 다시
                    why = f'{type(e).__name__}: {e}'
                    POLL_ERRORS[(None, f'kind.{k}')] = POLL_ERRORS.get((None, f'kind.{k}'), 0) + 1
                    if last_err.get(k) != why:
                        print(f'[measurer] ⚠ {k} 회차 실패 — {why} (다음 회차에 다시)', flush=True)
                        last_err[k] = why
                    got = {} if k == 'pids' else []
                else:
                    if last_err.pop(k, None):
                        print(f'[measurer] {k} 회차 회복', flush=True)
                if k == 'pids':
                    procs = got
                else:
                    emit(got)
            for (dev, mname), c in POLL_ERRORS.items():   # §6d R1 실패 누계 — 바뀐 것만 (ext, xsc.of = 어느 값)
                if _err_sent.get((dev, mname)) != c:
                    _err_sent[(dev, mname)] = c
                    emit([{"metric": "profiler.poll.errors", "value": c, "unit": "{error}", "ts": ts, "ext": True,
                           "xsc.of": mname, **({"device.id": dev} if dev is not None else {})}], source="daemon")
            # 앵커 읽기 오차 — 봉투 앵커와 같은 방법(monotonic · realtime · monotonic)으로 회차마다 다시 재서 낸다
            # (계약 §6 "주기적으로" · xsc 데몬 put_profiler 와 같음). 크면 그 시점의 시각 대응이 덜 정확하다는 뜻.
            emit([{"metric": "profiler.clock.offset", "value": clock_anchor(None)["read_uncertainty_ns"],
                   "unit": "ns", "ts": mono_ns()}], source="daemon")
            if spool.dropped:                       # 스풀에 못 써 버린 누계 — 생긴 뒤로는 회차마다 (계약 §6 누적)
                emit([{"metric": "profiler.record.dropped", "value": spool.dropped, "unit": "{record}",
                       "ts": mono_ns()}], source="daemon")
            spool.commit()                  # 회차마다 디스크에 내리고 전송 스레드를 깨움
            time.sleep(max(0.0, INTERVAL - (mono_ns() - ts) / 1e9))
    except KeyboardInterrupt:
        pass
    except Exception:                       # §6d E3 — 표에 없는 오류 중 측정기 뼈대(스풀 · seq · 전송 · 봉투)
        crashed = traceback.format_exc()
        print(f'[measurer] ✗ 예상 못 한 오류로 측정을 끝냄 (스풀을 닫고 남은 범위를 남김)\n{crashed}', flush=True)
    try:
        _finish_run(active, handle, enable_flag, emit, spool)
    except Exception:
        crashed = crashed or traceback.format_exc()
        print(f'[measurer] ✗ 마무리 중 오류\n{traceback.format_exc()}', flush=True)
    try:
        spool.finish()
    except Exception:
        crashed = crashed or traceback.format_exc()
        print(f'[measurer] ✗ 스풀 닫기 실패\n{traceback.format_exc()}', flush=True)
    measure_s = time.monotonic() - t0

    acked = sender.close(LINGER_SEC)
    sync_state()
    print(f'[measurer] 측정 {measure_s:.2f}s · 레코드 {spool.last}건 · 수집기 연결 {sender.connects}회 · '
          f'수집기 저장 확인(ack) {acked}/{spool.last}', flush=True)
    if any(REQ_DEV.values()):
        print(f'[measurer] request.* device.id — 실제 카드 {REQ_DEV["process"]}줄 · dev_no {REQ_DEV["dev_no"]}줄 · '
              f'못 정함 {REQ_DEV["unresolved"]}줄', flush=True)
    if POLL_ERRORS:
        print(f'[measurer] 읽기 실패 누계 '
              f'{ {(f"{d}/" if d is not None else "") + mm: c for (d, mm), c in POLL_ERRORS.items()} }', flush=True)
    if spool.dropped or spool.deleted:
        print(f'[measurer] 스풀: 디스크 부족으로 버린 레코드 {spool.dropped}건 · 지운 (ack 된) 파일 {spool.deleted}개', flush=True)
    if acked < spool.last:
        print(f'[measurer] ⚠ {acked + 1}~{spool.last}번은 수집기 확인을 못 받음 — 스풀 {" ".join(spool.files())} 에 남아 있음. '
              f'수집기에 파일로 전달하면 같은 seq 는 중복 제거됨', flush=True)
    close_device(handle)
    if crashed:                             # 11-05 §6d E3: 예상 못 한 오류 — 종료 코드 1
        sys.exit(1)
    if spool_full:                          # 10-30: 측정을 끝까지 못 함 — 종료 코드 4
        sys.exit(4)
    if sender.gave_up and acked < spool.last:   # 10-30: 측정은 끝까지 했지만 수집기에 다 못 보냄 — 종료 코드 3
        print(f'[measurer] ✗ 측정은 끝까지 했으나 수집기에 다 보내지 못함 (수집 끊김: {sender.gave_up_why}). '
              f'확인받은 번호 {acked} · 남은 범위 {acked + 1}~{spool.last}', flush=True)
        sys.exit(3)


_err_sent = {}            # profiler.poll.errors 로 마지막에 낸 값 (바뀐 것만 낸다)


def _finish_run(active, handle, enable_flag, emit, spool):
    """회차가 끝난 뒤 — 마지막 callback 조각 · file · 카운터를 낸다.
       값을 모으는 호출만 try 로 감싸고(실패하면 그 부분만 건너뜀), emit(스풀 쓰기)은 밖에 둔다 (§6d)."""
    def collect(what, fn):
        try:
            return fn()
        except Exception as e:
            print(f'[measurer] ⚠ 마무리 {what} 실패 — {type(e).__name__}: {e} (그 부분만 건너뜀)', flush=True)
            return []
    if 'callback' in active:                # trace 끄기 요청 → 주입기가 다음 회전에서 마지막 조각 · 요청 기록을 떨군다
        try:
            os.unlink(enable_flag)
        except OSError:
            pass
        time.sleep(ROTATE_WAIT)
        emit(collect('callback 조각', lambda: read_callback(mono_ns(), handle)))
        emit(collect('callback 마감', _cb_parser.finish))
    if 'file' in active:
        emit(collect('trace 파일', lambda: read_file(handle)))

    # 유실 · 필터 · 미완료 카운터 — 측정기 자신이 내는 값 (source=daemon)
    ts = mono_ns()
    for name, v in (("profiler.record.filtered", _cb_parser.filtered + _file_parser.filtered),
                    ("profiler.record.incomplete", _cb_parser.incomplete + _file_parser.incomplete),
                    ("profiler.record.dropped", spool.dropped)):   # 디스크가 차서 스풀에 못 쓴 레코드 (평소 0)
        emit([{"metric": name, "value": v, "unit": "{record}", "ts": ts}], source="daemon")
    for name, v in (("profiler.correlation.unmatched", _cb_parser.unmatched + _file_parser.unmatched),
                    ("profiler.correlation.ambiguous", _cb_parser.ambiguous + _file_parser.ambiguous),
                    ("profiler.correlation.matched_multi", _cb_parser.matched_multi + _file_parser.matched_multi),
                    ("profiler.device.unresolved", _cb_parser.no_device + _file_parser.no_device + REQ_DEV["unresolved"])):
        emit([{"metric": name, "value": v, "unit": "{record}", "ts": ts, "ext": True}], source="daemon")
    if handle is not None:
        for (dev, why), n in sorted(handle.pnpu_skip.items(), key=str):
            emit([{"metric": "profiler.power_npu.skipped", "value": n, "unit": "{record}", "ts": ts,
                   "device.id": dev, "ext": True, "xsc.reason": why}], source="daemon")


if __name__ == '__main__':
    main()
