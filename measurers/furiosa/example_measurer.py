#!/usr/bin/env python3
"""예제 측정기 — 규격이 어떻게 오가는지 보여주는 최소 구현.

   실제 SDK 호출 대신 가짜 값을 만들어 보낸다. 수집기 스텁에 연결해 돌려보면
   envelope → 레코드 → 시계 핸드셰이크가 어떤 순서로 흐르는지 확인할 수 있다.

   사용:
     터미널 1) python3 collector_stub_v10.py 15317
     터미널 2) python3 example_measurer.py 127.0.0.1 15317 [rounds] [node.id] [--interval 초] [--kinds poll,callback,file]
                                          [--spool 폴더] [--reconnect 초] [--linger 초]
                                         [--ack-stall 초] [--send-timeout 초] [--giveup 초] [--spool-max-mb MB]
              --interval : 폴링 주기(초). 코드가 아니라 인자로 — 계약 §1. 기본 1초
              --kinds    : 무엇을 모을지. poll=카운터(시점값·구간값) / callback=서빙 안 사건(커널 등) /
                           file=세션 끝에 나오는 결과 파일. 비우면 전부 — 계약 §1. 운영자가 고른다
              --spool    : 스풀 폴더 (기본 ./spool). 레코드는 **항상 여기에 먼저** 쓰고, 수집기 전송은 스풀을 읽어서 한다
              --reconnect: 수집기 연결이 없거나 끊기면 몇 초마다 다시 붙을지 (기본 2초)
              --linger   : 측정이 끝난 뒤 ack 를 기다리는 시간. **ack 가 멈춘 뒤부터** 센다 — ack 가 계속 오면 계속 기다림 (기본 30초)
              --ack-stall: 보낸 것이 있는데 ack 가 이 시간 동안 한 번도 안 오면 연결이 죽은 것으로 보고 끊고 다시 붙음 (기본 30초)
              --send-timeout: 보내기 한 번이 이 시간 넘게 막히면 연결이 죽은 것으로 봄 (기본 15초)
              --giveup   : 확인 못 받은 레코드가 있는데 ack 가 이 시간 동안 한 번도 전진하지 않으면 **수집 끊김을 선언하고
                           알림** (기본 300초, 0 = 안 함). 측정 · 재연결은 계속 — 수집기가 돌아오면 밀린 것을 채우고 '수집 재개'.
                           끝날 때까지 수집기가 다 받지 못했으면 확인받은 번호 · 남은 범위를 남기고 종료 코드 3
              --spool-max-mb: 스풀 파일 크기 상한(MB). 넘으면 **측정을 끝냄** — 종료 코드 4 (기본 51200 = 50 GB, 0 = 없음).
                           측정을 멈추는 측정기 쪽 사유는 이것뿐. 이 예제는 스풀이 파일 하나라 끝까지 커짐 —
                           오래 돌릴 측정기는 파일을 나누고(로테이션) 수집기가 확인한 파일만 지울 것 (계약 §6c)

   10-20 갱신 — 재전송 (계약 §1·§6b)
     레코드마다 seq(1부터 1씩) → 스풀에 먼저 기록 → 별도 전송 스레드가 스풀을 읽어 수집기로 보냄.
     연결이 끊기면 다시 붙고, 수집기가 알려준 번호(resume) 다음부터 스풀에서 다시 보낸다.
     수집기는 디스크에 저장한 번호까지 ack 로 알려준다. 측정(아래 main 의 루프)은 소켓을 직접 만지지 않으므로
     수집기가 느리거나 죽어도 측정은 멈추지 않는다 (백프레셔 — 계약 §0 "측정기는 서빙을 막지 않는다").

   10-30 갱신 — 끊김을 알아채고, 끝낼 때를 정함 (계약 §6b, 수집기 실측 10-26~28 에서 나온 것)
     ① ack 정체 감지: 수집기 쪽 터널 · 프록시가 연결을 쥐고 있으면 보내기는 성공하는데 ack 가 안 옴 → 30초면 끊고 재연결
        (실측: 이 감지가 없던 측정기가 17분 동안 끊긴 줄 모르고 보내다 레코드 53% 를 잃음)
     ② 보내기 시간 제한 15초: 상대가 읽지 않아 보내기가 영원히 막히는 것을 막음
     ③ resume 이 10초 안에 안 오면 **확인받은 번호(ack) 다음부터** 보냄 (예전: 1번부터)
     ④ 수집 끊김 선언(--giveup): ack 가 오래 멈추면 끊긴 줄 모른 채 넘어가지 않고 '수집 끊김' 을 선언 · 알림 — 시점이 분명하게.
        측정 · 재연결은 계속, 돌아오면 '수집 재개'. 측정을 끝내는 건 스풀 크기 상한(--spool-max-mb)을 넘을 때뿐
     ⑤ linger 는 ack 가 멈춘 뒤부터 셈 (따라잡는 중에 끊지 않게)

   11-05 갱신 — 실패해도 끝나지 않음 (계약 §6d)
     SDK 열기 실패 → SDK 가 필요한 Kind 만 끄고 계속 (봉투 사유 · 시계 응답 · 회차마다 profiler.clock.offset).
     devices[] 는 SDK 없이 OS 정보로(inventory_without_sdk). 고른 Kind 를 못 쓰면 그 Kind 만 끔(check_kind).
     값 하나 실패 → 그 값만 빼고 누계는 profiler.poll.errors. SIGTERM · Ctrl+C → 정상 종료(0), 예상 못 한 예외 → 1, 인자 잘못 → 2.
     시험: XSC_FAKE_FAIL=sdk|value|callback · tests/t_sdk_fail.sh · t_value_fail.sh · t_kind_unusable.sh

   자기 측정기를 만들 때 바꿀 곳은 여섯 군데다 — 코드에서 "★ 바꿀 곳 N" 으로 찾는다 (전달 문서 1-2 표와 같은 번호).
     ★1 상수 DEVICE_ID · SOURCE · SUPPORTED        ★4 read_poll()          — 카운터
     ★2 open_device()  — SDK 초기화                 ★5 read_callback() · read_file() — 서빙 안 사건 · 세션 결과 파일
     ★3 read_inventory() — 디바이스 정보             ★6 read_requests()      — 서빙 요청 기록 request.* (10-20)
   나머지(envelope 생성·스풀·전송·재연결·핸드셰이크 응답)는 그대로 쓸 수 있다.
   다른 언어로 만들어도 된다 — 나가는 형식만 같으면 된다.
"""
import json, os, sys, time, uuid, platform, signal, traceback, hashlib
from bisect import bisect_left
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))   # 같은 폴더의 xsc_transport.py
from xsc_transport import Spool, Sender, mono_ns   # 전송 (Xenoscube 관리) — 고치지 말 것
import furiosa_smi, subprocess
from pathlib import Path
from decimal import Decimal
from importlib.metadata import version, PackageNotFoundError

# ── 자기 SDK import (예시) ─────────────────────────────────────────────────
# import furiosa_smi_py as smi            # 파이썬 바인딩을 제공하는 경우
# import maccel
#
# 바인딩이 없고 C 헤더만 있으면 ctypes 로 직접 부를 수 있다:
#   import ctypes
#   lib = ctypes.CDLL("libvendor_smi.so")
#   lib.vendor_get_temperature.restype = ctypes.c_float
#
# 주의: 파이썬 바인딩은 예외를 삼키거나, 객체를 만든 스레드에서만 쓸 수 있거나,
#       버전마다 함수가 다른 경우가 있다. open_device() 에서 미리 확인한다.

# 폴링 주기(초). 계약 §1 — 설정/인자로 받아 코드 수정 없이 바꿀 수 있어야 한다. --interval 0.5 또는 환경변수 XSC_INTERVAL
TRACE_DIR = None
if "--trace" in sys.argv:
    _i = sys.argv.index("--trace")
    TRACE_DIR = str(sys.argv[_i + 1])
    del sys.argv[_i : _i + 2]

INTERVAL = float(os.environ.get('XSC_INTERVAL', '1.0'))
if '--interval' in sys.argv:
    _i = sys.argv.index('--interval'); INTERVAL = float(sys.argv[_i + 1]); del sys.argv[_i:_i + 2]
if INTERVAL <= 0:
    print('--interval 은 양수(초)', file=sys.stderr); sys.exit(2)      # S6 인자 잘못 — 측정 전이라 바로 종료(코드 2)
# 수집 범위 (Kind). 계약 §1 — 측정기는 poll/callback/file 중 지원하는 것을 봉투에 선언하고, 운영자가
# 실행 시 고를 수 있어야 한다. NPU 도 vLLM 서빙을 지원하므로 카운터만 볼지·서빙 안 사건까지 볼지·
# 세션 결과 파일까지 받을지는 측정 목적에 따라 다르다. 고르지 않은 Kind 는 아예 돌리지 않고 사유만 남긴다.
KINDS = {'poll', 'callback', 'file'}
if '--kinds' in sys.argv:
    _i = sys.argv.index('--kinds'); KINDS = {k.strip() for k in sys.argv[_i + 1].split(',') if k.strip()}; del sys.argv[_i:_i + 2]
    _bad = KINDS - {'poll', 'callback', 'file'}
    if _bad:
        print(f'--kinds 에 모르는 값: {sorted(_bad)}  (poll,callback,file 중)', file=sys.stderr); sys.exit(2)
def _opt(name, default, cast=str):
    if name in sys.argv:
        _i = sys.argv.index(name); v = cast(sys.argv[_i + 1]); del sys.argv[_i:_i + 2]; return v
    return default
SPOOL_DIR = _opt('--spool', 'spool')
RECONNECT_SEC = _opt('--reconnect', 2.0, float)
LINGER_SEC = _opt('--linger', 30.0, float)
ACK_STALL_SEC = _opt('--ack-stall', 30.0, float)      # 10-30: ack 정체 → 끊고 재연결
SEND_TIMEOUT_SEC = _opt('--send-timeout', 15.0, float) # 10-30: 보내기 한 번의 상한
GIVEUP_SEC = _opt('--giveup', 300.0, float)           # 10-30: ack 가 이만큼 안 오면 수집 끊김 선언 · 알림 (0 = 안 함)
SPOOL_MAX_MB = _opt('--spool-max-mb', 51200.0, float) # 10-30: 스풀이 이만큼 커지면 측정 종료 (0 = 없음)
HOST = sys.argv[1] if len(sys.argv) > 1 else '127.0.0.1'
PORT = int(sys.argv[2]) if len(sys.argv) > 2 else 15317
ROUNDS = int(sys.argv[3]) if len(sys.argv) > 3 else 5

RUN_ID = str(uuid.uuid4())
NODE_ID = sys.argv[4] if len(sys.argv) > 4 else platform.node()   # 노드 라벨. 비우면 hostname
# ══════════════════════════════════════════════════════════════════════════
#  ★ 바꿀 곳 1 — 상수: 디바이스 번호 · 소스 이름 · 지원하는 Kind
# ══════════════════════════════════════════════════════════════════════════
DEVICE = {"id": 100, "name": None}     # SDK 성공 시 첫 장치의 ID·이름 쌍으로 갱신
SOURCE = "furiosa-sdk"               # 어느 어댑터가 낸 값인지 (레코드 source 키)
# 이 측정기가 지원하는 Kind. SDK 가 사건을 안 주면 'callback' 을, 결과 파일을 안 내면 'file' 을 뺀다.
# 봉투 adapters.enabled / adapters.disabled 에 그대로 드러나 수집기가 "왜 없나" 를 안다.
#SUPPORTED = {'poll', 'callback'}          # 예제: file 은 샘플 파일이 없어 미지원
SUPPORTED = {'poll', 'file'}               # furiosa 는 file 을 제공하고, callback 은 미지원
# SDK 가 열려야 돌릴 수 있는 Kind (11-05). SDK 열기가 실패하면 이 Kind 들만 끄고 측정기는 계속 돈다.
# SDK 없이도 되는 Kind(예: 서빙 프로세스 안 주입기가 trace 를 떨구는 callback)는 여기서 뺀다.
#NEEDS_SDK = {'poll', 'callback', 'file'}
NEEDS_SDK = {'poll', 'callback'}

# 시험용 — 실패 상황을 일부러 만든다 (11-05, 계약 §6d · tests/t_sdk_fail.sh 등). 실제 측정기에는 필요 없다.
#   XSC_FAKE_FAIL=sdk        SDK 열기 실패
#   XSC_FAKE_FAIL=value      값 하나(accel.memory.usage)만 매 회차 읽기 실패
#   XSC_FAKE_FAIL=callback   callback 준비 실패 (예: trace 폴더에 쓸 수 없음) — file 도 같은 방식 (예: 결과 파일 경로 없음)
#   XSC_FAKE_FAIL=spool      측정 중 스풀 쓰기 실패 (뼈대 오류 → 종료 코드 1)
FAKE_FAIL = {x.strip() for x in os.environ.get('XSC_FAKE_FAIL', '').split(',') if x.strip()}

#processes = [{"pid":955913,"npu":'npu0'}] # for debug
#processes = [{"pid":3016199,"npu":'npu0'}] # for debug
#processes = [] # for debug

# ══════════════════════════════════════════════════════════════════════════
#  ★ 바꿀 곳 2 — SDK 초기화
# ══════════════════════════════════════════════════════════════════════════
def open_device():
    """SDK 를 초기화하고 디바이스 핸들을 얻는다. 측정 시작 전 한 번.

       이 환경에서 쓸 수 없으면 예외를 던진다 → main() 이 NEEDS_SDK 의 Kind 만 끄고 사유를
       envelope 의 adapters.disabled 에 남긴 뒤 **계속 돈다** (수집기 연결 · 시계 응답 · profiler.clock.offset).
       측정기가 그냥 끝나면 수집기에서는 '연결이 끊김' 과 'SDK 가 안 열림' 을 구분할 수 없다 (계약 §6d S1).
       예외 메시지가 곧 사유다 — 버전 · 무엇이 없는지까지 적는다 (예: "furiosa_smi_py 2024.2.0 에 init() 없음").

       [바꿀 곳]
         smi.init()
         devices = smi.list_devices()
         if not devices:
             raise RuntimeError("디바이스 없음")
         return devices[0]
    """
    global DEVICE

    if 'sdk' in FAKE_FAIL:
        raise RuntimeError('시험: SDK 열기 실패 (XSC_FAKE_FAIL=sdk)')

    sdk_version = getattr(furiosa_smi, '__version__', None)

    print(f"\033[33mfuriosa_smi version : {sdk_version}\033[0m")
    if not sdk_version:
        raise RuntimeError("Furiosa SMI SDK version not found")
    if sdk_version != "2026.4.0":
        raise RuntimeError(f"Furiosa SMI SDK version mismatch: expected 2026.4.0, got {sdk_version}")

    devices = furiosa_smi.list_devices()
    #devices = None
    if not devices:
        raise RuntimeError("No Furiosa devices detected")
    print(f"\033[33m장치 개수 : {len(devices)}\033[0m")

    DEVICE["name"] = devices[0].device_name()

    if devices[0].device_id() >= 100:
        DEVICE["id"] = DEVICE["id"] + devices[0].device_id()%100
        print("\033[33m장치 ID 가 대역폭(100~199)을 넘어갔습니다. 강제로 대역폭에 맞춰 ID를 설정합니다. \033[0m")
    else:
        DEVICE["id"] = DEVICE["id"] + devices[0].device_id()

    print(f'\033[33m장치 ID : {DEVICE["id"]}, 장치 이름 : {DEVICE["name"]}\033[0m')

    return devices[0]
    #return None                                  # 예제는 핸들 없이 동작


# ══════════════════════════════════════════════════════════════════════════
#  ★ 바꿀 곳 3 — 디바이스 정보 (envelope 에 실린다)
# ══════════════════════════════════════════════════════════════════════════
def _read_file_stripped(path: Path) -> str:
    """텍스트 파일 내용을 읽고 공백을 제거하여 반환 (실패 시 빈 문자열)"""
    try:
        with open(path, "r") as f:
            return f.read().strip()
    except (OSError, PermissionError):
        return ""

def find_rngd_mgmt_uuid(target_bdf: str, full_slot: str) -> str:
    """
    /sys/class/rngd_mgmt/*/busname 파일을 순회하며
    bdf 또는 slot name이 일치하는 디렉터리의 device_uuid를 조회
    """
    mgmt_base_path = Path("/sys/class/rngd_mgmt")
    if not mgmt_base_path.exists():
        return ""

    for mgmt_dir in mgmt_base_path.iterdir():
        busname_file = mgmt_dir / "busname"
        if not busname_file.is_file():
            continue

        busname = _read_file_stripped(busname_file)

        # busname이 "0000:ab:00.0" 또는 "ab:00.0" 형태로 저장되어 있을 수 있으므로 둘 다 비교
        if busname and (busname == target_bdf or busname == full_slot):
            uuid_file = mgmt_dir / "device_uuid"
            return _read_file_stripped(uuid_file)

    return ""

def get_furiosa_devices():
    FURIOSA_VENDOR_ID = "1ED2"

    pci_base_path = Path("/sys/bus/pci/devices")
    devices = []

    if not pci_base_path.exists():
        return devices

    # /sys/bus/pci/devices/ 하위의 모든 PCI 디바이스 디렉터리 순회
    for dev_path in pci_base_path.iterdir():
        uevent_file = dev_path / "uevent"
        if not uevent_file.is_file():
            continue

        try:
            # uevent 파일의 환경 변수들을 딕셔너리로 파싱
            info = {}
            with open(uevent_file, "r") as f:
                for line in f:
                    line = line.strip()
                    if "=" in line:
                        k, v = line.split("=", 1)
                        info[k] = v

            # FuriosaAI 디바이스 여부 확인 (PCI_ID 예: "1ED2:0001")
            pci_id = info.get("PCI_ID", "")
            vendor_id = pci_id.split(":")[0].upper() if ":" in pci_id else ""

            if vendor_id == FURIOSA_VENDOR_ID:
                slot_name = info.get("PCI_SLOT_NAME", dev_path.name)
                # "0000:ab:00.0" -> 도메인 번호 제외한 BDF "ab:00.0" 추출
                bdf = (
                    ":".join(slot_name.split(":")[1:])
                    if slot_name.count(":") >= 2
                    else slot_name
                )
                driver = info.get("DRIVER", "N/A")
                device_uuid = find_rngd_mgmt_uuid(bdf, slot_name)

                devices.append(
                    {
                        "bdf": bdf,
                        "pci_slot_name": slot_name,
                        "driver": driver,
                        "device_id": pci_id.split(":")[1] if ":" in pci_id else "",
                        "uuid": device_uuid
                    }
                )

        except (OSError, PermissionError):
            continue

    return devices

def read_inventory(handle):
    """device.id 는 우리가 붙이고(NPU 100~199), 나머지는 SDK 가 주는 값.

       uuid 는 필수다 — 벤더가 주는 번호는 문맥마다 바뀌지만 uuid 는 안 바뀐다.
       uuid 가 없으면 bdf(PCIe 주소)라도 싣는다.

       [바꿀 곳]
         info = smi.device_info(handle)
         return {"device.id": DEVICE_ID, "kind": "npu", "vendor": "...",
                 "model": info.arch, "uuid": info.uuid, "bdf": info.bdf,
                 "cores": info.core_num}
    """
    if handle is None:
        raise RuntimeError("Handle이 없습니다.")
    else :
        if handle.arch() is None:
            if handle.uuid() is None:
                raise RuntimeError("SDK에서 model, uuid 정보를 가져올 수 없습니다.")
            else:
                raise RuntimeError("SDK에서 model 정보를 가져올 수 없습니다.")

        if handle.uuid() is None:
            raise RuntimeError("SDK에서 uuid 정보를 가져올 수 없습니다.")

        if handle.arch() == furiosa_smi.Arch.Rngd:
            model = "RNGD"
        elif handle.arch() == furiosa_smi.Arch.RngdMax:
            model = "RNGDMax"
        elif handle.arch() == furiosa_smi.Arch.RngdPlus:
            model = "RNGDPlus"
        elif handle.arch() == furiosa_smi.Arch.RngdS:
            model = "RNGDS"
        elif handle.arch() == furiosa_smi.Arch.Warboy:
            model = "Warboy"
        else:
            model = "Unknown"

        print("\033[32m[INFO] read_inventory 정상 생성\033[0m")
        return {"device.id": DEVICE["id"], "kind": "npu", "vendor": "Furiosa",
                "model": model,
                "uuid": handle.uuid(),
                "cores": handle.core_num()}

def inventory_with_os(handle):
    if handle is None:
        raise RuntimeError("Handle이 없습니다.")

    if handle.arch() is None:
        model = get_furiosa_devices()[0]['driver']
    elif handle.arch() == furiosa_smi.Arch.Rngd:
        model = "RNGD"
    elif handle.arch() == furiosa_smi.Arch.RngdMax:
        model = "RNGDMax"
    elif handle.arch() == furiosa_smi.Arch.RngdPlus:
        model = "RNGDPlus"
    elif handle.arch() == furiosa_smi.Arch.RngdS:
        model = "RNGDS"
    elif handle.arch() == furiosa_smi.Arch.Warboy:
        model = "Warboy"
    else:
        model = "Unknown"

    if handle.uuid() is None:
        uuid = get_furiosa_devices()[0]['uuid']
        bdf = get_furiosa_devices()[0]['bdf']
        return {"device.id": DEVICE["id"], "kind": "npu", "vendor": "Furiosa",
                "model": model,
                "uuid": uuid,
                "bdf": bdf}
    else:
        uuid = handle.uuid()
        return {"device.id": DEVICE["id"], "kind": "npu", "vendor": "Furiosa",
                "model": model,
                "uuid": uuid,}


def inventory_without_sdk():
    """SDK 가 안 열렸을 때 envelope devices[] 를 채운다 (11-05, 계약 §6d S2). devices[] 는 필수 항목이다.

       SDK 가 없어도 OS 가 보여 주는 정보가 있다 — 그걸로 카드 목록만 만든다.
       [바꿀 곳] 예:
         - sysfs 의 장치 클래스 폴더 (/sys/class/<드라이버>/<장치>/device → PCI 주소 = bdf)
         - /dev 의 장치 파일 이름 (/dev/<장치>0, 1, …)
         - lspci 의 벤더 · 장치 id
         return [{"device.id": 100 + i, "kind": "npu", "vendor": "...", "model": "unknown (SDK 없음)",
                  "bdf": bdf} for i, bdf in enumerate(...)]
       그래도 못 찾으면 빈 목록 — 검수기는 SDK 실패 사유가 봉투에 있으면 위반이 아니라 경고로 센다.
       예제는 실제 장치가 없으므로 빈 목록.
    """

    model = get_furiosa_devices()[0]['driver']
    uuid = get_furiosa_devices()[0]['uuid']
    bdf = get_furiosa_devices()[0]['bdf']
    device_id = get_furiosa_devices()[0]['device_id']

    if not model or not uuid or not bdf:
        raise RuntimeError("inventory_without_sdk: 장치 정보를 가져올 수 없습니다.")

    return [{"device.id": device_id, "kind": "npu", "vendor": "Furiosa",
            "model": model,
            "uuid": uuid,
            "bdf": bdf}]


def check_kind(kind, handle):
    """고른 Kind 를 이 환경에서 실제로 돌릴 수 있는지 시작 전에 확인 (11-05, 계약 §6d S5).
       못 쓰면 사유 문자열, 쓸 수 있으면 None. 못 쓰는 Kind 만 끄고 측정기는 계속 돈다.

       [바꿀 곳] 예:
         callback: 주입기와 주고받는 폴더를 만들 수 있나 · 쓸 수 있나 (다른 계정이 먼저 만든 폴더면 PermissionError)
         file    : 결과 파일 경로를 받았나 (--trace-file 등) · 읽을 수 있나
    """
    if kind in FAKE_FAIL:                        # 시험용: XSC_FAKE_FAIL=callback 또는 file
        return f'시험: {kind} 준비 실패 (XSC_FAKE_FAIL={kind})'

    ps_result = subprocess.run(
        ["furiosa-smi", "ps"],
        capture_output=True,
        text=True,
        check=True,
    )

    header = None
    global processes

    for line in ps_result.stdout.splitlines():
        if not line.startswith("|"):
            continue

        columns = [part.strip() for part in line.strip().strip("|").split("|")]

        # 헤더 행을 열 이름으로 찾아 위치를 저장
        if "PID" in columns and "NPU core" in columns:
            header = {name: index for index, name in enumerate(columns)}
            continue

        # 헤더를 찾은 뒤 데이터 행에서 해당 열을 읽음
        if header is None or len(columns) <= max(header["PID"], header["NPU core"]):
            continue

        pid_value = columns[header["PID"]]
        npu_core_value = columns[header["NPU core"]]

        if not pid_value.isdigit():
            continue

        processes.append({
            "pid": int(pid_value),
            "npu": npu_core_value.split(":", 1)[0],
        })
    print(f'furiosa-smi ps : {processes}')  # [{"pid": 318961, "npu": "npu0"}]

    if kind == 'file':
        if TRACE_DIR is None:
            return '파일 지정 안됨 (--trace <file>)'
        path = Path(TRACE_DIR).resolve()
        parent = path.parent
        if not parent.exists():
            return f'결과 파일 폴더가 없음: {parent}'
        if not parent.is_dir():
            return f'결과 파일 경로의 상위 경로가 폴더가 아님: {parent}'
        try:
            # 파일은 측정 중 생성되므로 시작 시 존재 여부/읽기 가능 여부를 검사하지 않는다.
            # 대신 read_file 에서 열 수 있도록 상위 폴더를 탐색할 수 있는지만 확인한다.
            with os.scandir(parent):
                pass
        except PermissionError:
            return f"결과 파일 폴더 접근 권한이 없습니다: {parent}"
        except OSError as e:
            return f"결과 파일 폴더를 확인할 수 없습니다: {e}"

    return None


# 구간값 계산을 위한 이전 샘플 보관 (첫 회차에는 레코드를 만들지 않는다)
_prev = {}

# 값 읽기 실패 (11-05, 계약 §6d R1 · R2) — 그 값만 빼고 나머지는 낸다. 회차마다 로그를 찍지 않고
# '실패 시작' · '회복' 만 찍고, 누계는 profiler.poll.errors(ext) 레코드로 낸다
POLL_ERRORS = {}          # metric → 누계
_failing = {}             # metric → 지금 연속 실패 중이면 첫 실패 사유


def gauge(recs, ts, metric, unit, read, **keys):
    """값 하나를 읽어 레코드로. 실패하면 그 값만 건너뛴다 (예외를 밖으로 내지 않음)."""
    try:
        v = read()
    except Exception as e:
        POLL_ERRORS[metric] = POLL_ERRORS.get(metric, 0) + 1
        if metric not in _failing:
            _failing[metric] = f'{type(e).__name__}: {e}'
            print(f'[measurer] ⚠ {metric} 읽기 실패 시작 — {_failing[metric]} (그 값만 빼고 계속)', flush=True)
        return
    if metric in _failing:
        print(f'[measurer] {metric} 읽기 회복 (누계 실패 {POLL_ERRORS[metric]}회)', flush=True)
        del _failing[metric]
    if v is None:                       # 값이 없으면 레코드를 만들지 않는다 (0 을 보내지 않는다)
        return
    recs.append({"metric": metric, "value": v, "unit": unit, "ts": ts, "device.id": DEVICE["id"], **keys})


def _fake_value_fail(v):
    if 'value' in FAKE_FAIL:
        raise RuntimeError('시험: 값 읽기 실패 (XSC_FAKE_FAIL=value)')
    return v


# ══════════════════════════════════════════════════════════════════════════
#  ★ 바꿀 곳 4·5·6 — 실제 측정. ★4 read_poll · ★5 read_callback/read_file · ★6 read_requests
#  지원하지 않는 Kind 는 함수를 비워 두고 SUPPORTED 에서 뺀다
# ══════════════════════════════════════════════════════════════════════════
#
#   공통 규칙
#    - 값이 없으면 레코드를 만들지 않는다 (0 을 보내지 않는다)
#    - 차원은 이름이 아니라 별도 키로 (device.id / core.id / process.id ...)
#    - 예외를 밖으로 내지 않는다 — 필드 단위로 잡고 그 레코드만 건너뛴다
#    - metric 이름과 unit 은 스키마 시트의 문자열 그대로
#    - 사건형(kernel·copy …)은 시작 시각 · 끝 시각 · device.id · process.id · correlation.id 다섯이 필수 (검수기가 잡는다).
#      수집기는 (process.id, correlation.id) 로 api 와 짝을 맞춘다 — 하나라도 없으면 그 레코드는 조인에서 탈락한다 (계약 §3a)

# ── ★ 바꿀 곳 4 ─────────────────────────────────────────────────────────────
def read_poll(ts, handle):
    if handle is None:
        return []
    """Kind poll — 카운터. 주기마다 SDK 에 '지금 값' 을 물어 돌려받는 것. nvidia-smi 가 보여주는 종류.

       (1) 시점값 — SDK 가 지금 값을 바로 준다
           [바꿀 곳]
             try:
                 temp = smi.device_temperature(handle).soc_peak
                 recs.append({"metric": "accel.temperature", "value": temp, "unit": "Cel",
                              "ts": ts, "device.id": DEVICE_ID})
             except Exception:
                 pass          # 못 읽었으면 레코드를 만들지 않는다
           센서가 여러 개면 대표값 하나를 스키마 이름으로 내고, 나머지는 "ext": True 로 확장으로 낸다.

       (2) 구간값 — 누적 카운터의 차, 활용률. 첫 회차에는 레코드를 만들지 않는다 (이전 샘플이 없으므로).
           원시 누적값도 같이 내면 수집기가 나중에 다른 창으로 다시 계산할 수 있다.
    """
    recs = []
# 	gauge(recs, ts, "accel.temperature", "Cel", lambda: 41.5)
#    gauge(recs, ts, "accel.power.draw", "W", lambda: 37.2)
#    gauge(recs, ts, "accel.memory.usage", "By", lambda: _fake_value_fail(1_073_741_824))
#    gauge(recs, ts, "accel.memory.limit", "By", lambda: 51_002_736_640)
#    prev_ts = _prev.get("demo")
#    _prev["demo"] = ts
#    if prev_ts is not None:
#        recs.append({"metric": "accel.core.utilization", "value": 0.0997, "unit": "1",
#                     "ts": ts, "device.id": DEVICE_ID, "core.id": 0,
#                     "ext": True, "window_ms": (ts - prev_ts) // 1_000_000})
#    return recs

    gauge(recs, ts, "accel.temperature", "Cel", lambda: handle.device_temperature().soc_peak())
    gauge(recs, ts, "accel.power.draw", "W", lambda: handle.power_consumption())
    core_num = handle.core_num()
    for i in range(core_num):
        gauge(recs, ts, "accel.clock.core", "MHz", read=lambda idx=i: handle.core_frequency()[idx], **{"core.id": i})

    in_use_bytes = None
    total_bytes = None
    for core_range in handle.memory_usage().keys():
        in_use_byte = handle.memory_usage()[core_range].in_use_bytes()
        total_byte = handle.memory_usage()[core_range].total_bytes()

        if in_use_byte is not None:
            if in_use_bytes is None:
                in_use_bytes = in_use_byte
            else:
                in_use_bytes += in_use_byte

        if total_byte is not None:
            if total_bytes is None:
                total_bytes = total_byte
            else:
                total_bytes += total_byte
    gauge(recs, ts, "accel.memory.usage", "By", lambda: _fake_value_fail(in_use_bytes))
    gauge(recs, ts, "accel.memory.limit", "By", lambda: total_bytes)

#    try:
#        value = handle.device_temperature().soc_peak()
#        recs.append({"metric": "accel.temperature", "value": value, "unit": "Cel",
#                     "ts": ts, "device.id": DEVICE_ID})
#    except Exception:
#        pass
#    try:
#        value = handle.power_consumption()
#        recs.append({"metric": "accel.power.draw", "value": value, "unit": "W",
#                     "ts": ts, "device.id": DEVICE_ID})
#    except Exception:
#        pass
#    try:
#        core_num = handle.core_num()
#        for i in range(core_num):
#            try:
#                value = handle.core_frequency()[i]
#                recs.append({"metric": "accel.clock.core", "value": value, "unit": "MHz",
#                    "ts": ts, "device.id": DEVICE_ID, "core.id": i})
#            except Exception:
#                pass
#    except Exception:
#        pass
#    try:
#        in_use_bytes = None
#        total_bytes = None
#        for core_range in handle.memory_usage().keys():
#            try:
#                in_use_byte = handle.memory_usage()[core_range].in_use_bytes()
#                total_byte = handle.memory_usage()[core_range].total_bytes()
#
#                if in_use_byte is not None:
#                    if in_use_bytes is None:
#                        in_use_bytes = in_use_byte
#                    else:
#                        in_use_bytes += in_use_byte
#
#                if total_byte is not None:
#                    if total_bytes is None:
#                        total_bytes = total_byte
#                    else:
#                        total_bytes += total_byte
#
#            except Exception:
#                pass
#
#        recs.append({"metric": "accel.memory.usage", "value": in_use_bytes, "unit": "By",
#                     "ts": ts, "device.id": DEVICE_ID })
#
#        recs.append({"metric": "accel.memory.limit", "value": total_bytes, "unit": "By",
#                     "ts": ts, "device.id": DEVICE_ID})
#    except Exception:
#        pass
#
#    #prev_ts = _prev.get("demo")
#    #_prev["demo"] = ts
#    #if prev_ts is not None:
#        #recs.append({"metric": "accel.core.utilization", "value": 0.0997, "unit": "1",
#                     #"ts": ts, "device.id": DEVICE_ID, "core.id": 0,
#                     #"ext": True, "window_ms": (ts - prev_ts) // 1_000_000})
#
    return recs


# ── ★ 바꿀 곳 5 ─────────────────────────────────────────────────────────────
def read_callback(ts, handle):
    """Kind callback — 서빙 프로세스 안에서 일어나는 사건. 연산(커널) 하나가 돈 기록 같은 것.
       vLLM 으로 서빙 중일 때 "어느 연산이 얼마나 걸렸나" 는 이쪽이다.

       SDK 가 주는 방식이 둘 중 하나다:
       (a) 조회형 — 주기적으로 새로 생긴 항목만 가져온다
             for ev in smi.get_trace_events(handle, since=_prev.get("seen", 0)):
                 recs.append({"metric": "kernel", "value": ev.end - ev.start, "unit": "ns",
                              "ts": ev.start, "device.id": DEVICE_ID, "process.id": ev.pid,
                              "kernel.start": ev.start, "kernel.end": ev.end,
                              "correlation.id": ev.id})
             _prev["seen"] = ...
       (b) 콜백형 — SDK 콜백에서는 큐에 넣기만 하고, 여기서 큐를 비운다
             while not event_queue.empty():
                 ev = event_queue.get_nowait(); recs.append({...})
           콜백 안에서는 SDK 호출·파일 I/O·락 대기 금지 — 번역만 하고 즉시 반환한다. 막히면 서빙이 막힌다.

       SDK 가 자기 시각을 주면 offset_a 로 호스트 monotonic 으로 옮긴 값을 싣는다 (measure_offset_a 참고).
       SDK 가 사건을 주지 않으면 이 함수는 빈 목록을 돌려주고, 봉투에서 callback 을 지원 안 함으로 선언한다 (아래 SUPPORTED).
    """
    recs = []
	#start = ts - 182400
	#recs.append({"metric": "kernel", "value": 182400, "unit": "ns", "ts": start,
	#                 "device.id": DEVICE_ID, "process.id": 41233,
	#                 "kernel.start": start, "kernel.end": ts,
	#                 "queue.id": 0, "correlation.id": 771})
	#    recs += read_requests(ts)
    return recs

# SERVING_PID는 read_file 함수에서 업데이트됨
SERVING_PID = 41233                        # 예제: 서빙 프로세스 pid (실제로는 서빙 프레임워크 프로세스의 pid)


def request_bundle(phase, phase_start, req_id, arrival, first_token, last_token,
                   queue_duration=None, token_count=None, device_id=None):
    """request.* 한 묶음 — phase 하나(prefill 또는 decode)에 대한 줄들 (10-20 확정, 계약 §3b).

       - phase: 0 = prefill, 1 = decode
       - 같은 묶음의 줄은 ts(= 그 phase 가 시작된 시각) · process.id · request.id 가 같다 → 수집기가 이 셋으로 묶는다
       - 시각 값(arrival·first_token·last_token)은 모두 측정기 호스트 monotonic ns (offset_a 를 적용한 값)
       - 값이 없으면 그 줄을 만들지 않는다 (queue_duration·token_count 가 None 이면 줄 없음 — 0 을 보내지 않는다)
       - request.id 이름의 줄은 선택 — 키로 이미 모든 줄에 붙어 있다
    """
    base = {"ts": phase_start, "process.id": SERVING_PID, "request.id": req_id, "device.id" : device_id}
    recs = [
        {"metric": "request.phase",       "value": phase,       "unit": "1",  **base},
        {"metric": "request.arrival",     "value": arrival,     "unit": "ns", **base},
        {"metric": "request.first_token", "value": first_token, "unit": "ns", **base},
        {"metric": "request.last_token",  "value": last_token,  "unit": "ns", **base},
    ]
    if queue_duration is not None:
        recs.append({"metric": "request.queue.duration", "value": queue_duration, "unit": "ns", **base})
    if token_count is not None:
        recs.append({"metric": "request.token.count", "value": token_count, "unit": "{token}", **base})

    print(f"\033[33m[REQUEST]\033[0m phase={phase}, sample_id = {req_id}, start_ts={phase_start}, arrival_ts={arrival}, first_token={first_token}, last_token={last_token}, duration={queue_duration}, token_count={token_count}")

    return recs


# ── ★ 바꿀 곳 6 (10-20) ──────────────────────────────────────────────────────
def read_requests(ts):
    """끝난 요청마다 request.* 묶음 두 개(prefill·decode)를 낸다. 요청이 끝나야 last_token 이 정해지므로 끝난 뒤에 낸다.

       서빙 프레임워크가 요청마다 들고 있는 값 — 필드마다 시계가 다르고 버전마다도 다르다 (계약 §3b 표, 10-20 zebra 확인)
         우리 이름                vLLM 0.28·0.32              SGLang 0.5.9                 SGLang 0.5.10
         arrival                  arrival_time   (벽시계)     created_time     (벽시계)    created_time      (mono)
         큐에 들어간 시각         queued_ts      (mono)       wait_queue_entry_time (mono) wait_queue_entry_time (mono)
         prefill 시작             scheduled_ts   (mono)       forward_entry_time (mono)    forward_entry_time (mono)
         first_token              first_token_ts (mono)       first_token_time (벽시계)    first_token_time  (mono)
         last_token               last_token_ts  (mono)       finished_time    (벽시계)    finished_time     (mono)
         토큰 수                  num_prompt_tokens · num_cached_tokens · num_generation_tokens / prompt_tokens · cached_tokens · completion_tokens
       → 초 단위 float 이므로 ×1e9 해서 정수 ns 로. (mono) = time.monotonic()·time.perf_counter() = 리눅스 CLOCK_MONOTONIC → 그대로.
         (벽시계) = time.time() → (realtime − monotonic) 차를 같은 순간 읽어 빼서 monotonic 으로 옮긴다.
         NTP 가 벽시계를 조금씩 당기므로 그 차는 run 시작 한 번이 아니라 요청마다(또는 주기적으로) 다시 읽는다.
       NPU SDK 결과 파일(Trace json 등)이면 그 파일의 시계를 확인하고 offset_a 로 옮긴다.

       묶음 규칙
         prefill 묶음: ts = prefill 시작, token.count = 실제 계산한 입력 토큰 (입력 − 캐시 적중), queue.duration 포함
         decode  묶음: ts = decode 시작 (= first_token), token.count = decode 에서 생성한 토큰 (출력 − 1)
         출력 토큰이 1개 이하면 decode 구간이 없다 → decode 묶음을 만들지 않는다
         첫 토큰 전에 중단된 요청은 묶음을 만들지 않는다
    """
    _prev["req"] = _prev.get("req", 0) + 1
    n = _prev["req"]
    req_id = f"cmpl-{n}"                                    # 프레임워크 id 를 그대로 (문자열이어도 된다)
    # 예제 값 — 요청마다 다르게 (실제로는 서빙 프레임워크의 값을 그대로 쓴다). 서로 정합하게 만든다:
    #   prefill 길이는 계산한 입력 토큰 수에, decode 길이는 생성 토큰 수에 비례
    prompt_tokens = 256 + (n * 97) % 1800                   # 입력 256 ~ 2055 토큰
    cached_tokens = (n * 31) % 128                          # 프리픽스 캐시 적중 0 ~ 127 토큰
    output_tokens = 1 if n % 23 == 0 else 8 + (n * 53) % 400   # 출력 8 ~ 407 토큰 (23번째마다 1토큰 — decode 묶음 없는 경우)
    computed      = prompt_tokens - cached_tokens
    prefill_ns    = 6_000_000 + computed * 18_000           # 토큰당 18 µs + 고정 6 ms
    decode_ns     = (output_tokens - 1) * (9_000_000 + (n % 7) * 400_000) // 10   # 토큰당 0.9 ~ 1.14 ms
    queue_ns      = 300_000 + (n * 211) % 4_000_000         # 큐 대기 0.3 ~ 4.3 ms
    last_token  = ts
    first_token = last_token - decode_ns
    scheduled   = first_token - prefill_ns                  # prefill 시작
    queued      = scheduled - queue_ns
    arrival     = queued - 300_000
    recs = request_bundle(0, scheduled, req_id, arrival, first_token, last_token,
                          queue_duration=scheduled - queued, token_count=computed)
    if output_tokens > 1:                                   # 출력 1토큰이면 decode 구간 없음 → 묶음 없음
        recs += request_bundle(1, first_token, req_id, arrival, first_token, last_token,
                               token_count=output_tokens - 1)
    return recs


def make_request_recs_legacy(
    recs,
    arrivals,
    completions,
    samplings,
    actions,
    actions_detail,
    offset,
):
    for sample_arrived in arrivals:
        total_generated_tokens = 0
        sample_id   = sample_arrived.get('args',{}).get("sample_id")
        pid         = sample_arrived.get("pid")
        range_start = int(sample_arrived.get('args',{}).get("end_ts"))
        prompt_length = int(sample_arrived.get('args',{}).get("prompt_len"))

        # sample_arrived 의 sample_id, pid 가 일치하는 sample_completed 를 찾는다.
        # tid는 다를 수 있다.
        # 없으면 해당 arrived 에 대한 record를 만들지 않는다.
        # 여러 개면 가장 빠른 시각을 고른다.

        matched_completions = [
            sample_completed for sample_completed in completions
            if sample_completed.get("pid") == pid
            and sample_completed.get('args',{}).get('sample_id') == sample_id
            and int(sample_completed.get('args',{}).get('start_ts')) >= range_start
        ]

        if not matched_completions:
            continue

        sample_completed = min(
            matched_completions,
            key=lambda event: int(event.get('args', {}).get('start_ts'))
        )

        range_end   = int(sample_completed.get('args', {}).get('start_ts'))

        token_ends = []

        # sample_id 와 pid 가 일치하는 sampling_done 의 end_ts 를 모은다.
        # 해당 sampling_done 이 sample_arrived ~ sample_completed 구간 안에 들어오면 token_ends 에 추가한다.
        for sampling_done in samplings:
            if sampling_done.get("pid") != pid: 
                continue
            if sampling_done.get('args', {}).get("sample_id") != sample_id:
                continue

            sampling_start  = int(sampling_done.get('args', {}).get("start_ts"))
            sampling_end    = int(sampling_done.get('args', {}).get("end_ts"))

            if range_start <= sampling_start <= sampling_end <= range_end:
                token_ends.append(sampling_end)

        if not token_ends:
            continue

        first_token = min(token_ends)
        last_token = max(token_ends)

        prefill_start_ts = []

        for action_info in actions:
            #print(f"sample_id : {sample_id}")
            if action_info.get("pid") != pid:
                continue
            action_info_start = int(action_info.get('args', {}).get("start_ts"))
            action_info_end = int(action_info.get('args', {}).get("end_ts"))

            if not (range_start <= action_info_start <= action_info_end <= range_end):
                continue

            action_id = action_info.get('args',{}).get('action_id')
            num_samples = int(action_info.get('args',{}).get('num_samples'))
            #print(f"num sample : {num_samples}")
            #print(action_info)
            for sampling_done in samplings:
                #print(sampling_done)
                if not (action_info_start <= int(sampling_done.get('args', {}).get("end_ts"))):
                    #print("cond 0-0")
                    continue
                if sampling_done.get("pid") != pid:
                    #print("cond 0-1")
                    continue
                #if sampling_done.get('args', {}).get("sample_id") != sample_id:
                    #print("cond 0-2")
                    #continue
                if num_samples == 0:
                    #print("cond 0-3")
                    break
                phase_start = action_info_start
                phase_end   = int(sampling_done.get('args', {}).get("end_ts"))
                #num_samples -= 1

                for i, action_detail_info in enumerate(actions_detail):
                    #print(action_detail_info)
                    if action_detail_info.get("pid") != pid: 
                        #print("cond0")
                        continue
                    if action_detail_info.get('args', {}).get("sample_id") != sample_id:
                        #print("cond1")
                        continue
                    if action_detail_info.get('args', {}).get("action_id") != action_id:
                        #print("cond2")
                        continue

                    action_detail_info_start  = int(action_detail_info.get('args', {}).get("start_ts"))
                    action_detail_info_end    = int(action_detail_info.get('args', {}).get("end_ts"))

                    if not (phase_start <= action_detail_info_start <= action_detail_info_end <= phase_end):
                        #print("cond3")
                        continue
                    
                    num_samples = 0

                    if action_detail_info.get('args', {}).get("input_id_length") != "1":
                        #phase = "prefill"
                        phase = 0
                        prefill_start_ts.append(phase_start)
                    else:
                        phase = 1
                        #phase = "decode"

                    next_action_detail_info = next(
                        (
                            actions_detail[j] for j in range(i + 1, len(actions_detail))
                            if actions_detail[j].get("pid") == pid
                            and actions_detail[j]["args"].get("sample_id") == sample_id
                        ),
                        None,
                    )

                    if next_action_detail_info is not None:
                        #if action_detail_info.get('args', {}).get("kv_cache_len") == "0":
                        #if phase == 'prefill':
                        if phase == 0:
                            recs.append({
                                "metric": "request.token.count",
                                #"value": int(action_detail_info.get('args', {}).get("input_id_length")),
                                "value": prompt_length,
                                "unit" : "{token}",
                                "ts": phase_start - offset,
						        "process.id": pid,
								"request.id": sample_id
                            })
                            total_generated_tokens += int(next_action_detail_info.get('args', {}).get("input_id_length"))
                            #print(f"\033[33m[FIRST]\033[0m {int(action_detail_info.get('args', {}).get('input_id_length'))}")
                            print(f"\033[33m[FIRST]\033[0m {prompt_length}")
                        else:
                            recs.append({
                                "metric": "request.token.count",
                                "value": int(next_action_detail_info.get('args', {}).get("input_id_length")),
                                "unit" : "{token}",
                                "ts": phase_start - offset,
						        "process.id": pid,
								"request.id": sample_id
                            })
                            total_generated_tokens += int(next_action_detail_info.get('args', {}).get("input_id_length"))
                            print(f"\033[33m[MID]\033[0m {int(next_action_detail_info.get('args', {}).get('input_id_length'))}")
                    else:
                        recs.append({
                            "metric": "request.token.count",
                            "value": int(sample_completed.get('args', {}).get("completion_tokens"))-total_generated_tokens,
                            "unit" : "{token}",
                            "ts": phase_start - offset,
						    "process.id": pid,
							"request.id": sample_id
                        })
                        print(f"\033[33m[Last]\033[0m {int(sample_completed.get('args', {}).get('completion_tokens')) - total_generated_tokens}")

                    recs.append({
                        "metric": "request.id",
                        "value": sample_id,
                        "unit" : "",
                        "ts": phase_start - offset,
						"process.id": pid,
                        "request.id": sample_id
                    })
                    recs.append({
                        "metric": "request.phase",
                        "value": phase,
                        "unit" : "1",
                        "ts": phase_start - offset,
						"process.id": pid,
                        "request.id": sample_id
                    })
                    recs.append({
                        "metric": "request.arrival",
                        "value": range_start - offset,
                        "unit" : "ns",
                        "ts": phase_start - offset,
						"process.id": pid,
                        "request.id": sample_id
                    })
                    recs.append({
                        "metric": "request.first_token",
                        "value": first_token - offset,
                        "unit" : "ns",
                        "ts": phase_start - offset,
						"process.id": pid,
                        "request.id": sample_id
                    })
                    recs.append({
                        "metric": "request.last_token",
                        "value": last_token - offset,
                        "unit" : "ns",
                        "ts": phase_start - offset,
						"process.id": pid,
                        "request.id": sample_id
                    })
                    if prefill_start_ts:
                        recs.append({
                            "metric": "request.queue.duration",
                            "value": int(prefill_start_ts[0]) - range_start,
                            "unit" : "ns",
                            "ts": phase_start - offset,
						    "process.id": pid,
                        	"request.id": sample_id
                        })
                        print(f"\033[33m[queue duration]\033[0m {int(prefill_start_ts[0]) - range_start}")

                    print(f"\033[33m[REQUEST]\033[0m phase={phase}, sample_id = {sample_id}, start_ts={phase_start-offset}, end_ts={phase_end-offset}, arrival_ts={range_start-offset}, sample_id={sample_id}, first_token={first_token-offset}, last_token={last_token-offset}")


def make_request_recs(
    recs,
    arrivals,
    completions,
    samplings,
    actions,
    actions_detail,
    offset,
    trace_version="old",
    ts_offset = 0
):
    global SERVING_PID
    if trace_version == "old":
        for sample_arrived in arrivals:
            sample_id   = sample_arrived.get('args',{}).get("sample_id")
            pid         = sample_arrived.get("pid")
            range_start = int(sample_arrived.get('args',{}).get("end_ts"))
            prompt_length = int(sample_arrived.get('args',{}).get("prompt_len"))

            # sample_arrived 의 sample_id, pid 가 일치하는 sample_completed 를 찾는다.
            # tid는 다를 수 있다.
            # 없으면 해당 arrived 에 대한 record를 만들지 않는다.
            # 여러 개면 가장 빠른 시각을 고른다.

            matched_completions = [
                sample_completed for sample_completed in completions
                if sample_completed.get("pid") == pid
                and sample_completed.get('args',{}).get('sample_id') == sample_id
                and int(sample_completed.get('args',{}).get('start_ts')) >= range_start
            ]

            if not matched_completions:
                continue

            sample_completed = min(
                matched_completions,
                key=lambda event: int(event.get('args', {}).get('start_ts'))
            )

            range_end   = int(sample_completed.get('args', {}).get('start_ts'))

            token_ends = []

            # sample_id 와 pid 가 일치하는 sampling_done 의 end_ts 를 모은다.
            # 해당 sampling_done 이 sample_arrived ~ sample_completed 구간 안에 들어오면 token_ends 에 추가한다.
            for sampling_done in samplings:
                if sampling_done.get("pid") != pid: 
                    continue
                if sampling_done.get('args', {}).get("sample_id") != sample_id:
                    continue

                sampling_start  = int(sampling_done.get('args', {}).get("start_ts"))
                sampling_end    = int(sampling_done.get('args', {}).get("end_ts"))

                if range_start <= sampling_start <= sampling_end <= range_end:
                    token_ends.append(sampling_end)

            if not token_ends:
                continue

            first_token = min(token_ends)
            last_token = max(token_ends)

            find_prefill = False
            find_decode = False

            for action_info in actions:
                if action_info.get("pid") != pid:
                    continue
                action_info_start = int(action_info.get('args', {}).get("start_ts"))
                action_info_end = int(action_info.get('args', {}).get("end_ts"))

                if not (range_start <= action_info_start <= action_info_end <= range_end):
                    continue

                action_id = action_info.get('args',{}).get('action_id')
                num_samples = int(action_info.get('args',{}).get('num_samples'))
                for sampling_done in samplings:
                    if not (action_info_start <= int(sampling_done.get('args', {}).get("end_ts"))):
                        continue
                    if sampling_done.get("pid") != pid:
                        continue
                    if num_samples == 0:
                        break
                    phase_start = action_info_start
                    phase_end   = int(sampling_done.get('args', {}).get("end_ts"))

                    for action_detail_info in actions_detail:
                        if action_detail_info.get("pid") != pid: 
                            continue
                        if action_detail_info.get('args', {}).get("sample_id") != sample_id:
                            continue
                        if action_detail_info.get('args', {}).get("action_id") != action_id:
                            continue

                        action_detail_info_start  = int(action_detail_info.get('args', {}).get("start_ts"))
                        action_detail_info_end    = int(action_detail_info.get('args', {}).get("end_ts"))

                        if not (phase_start <= action_detail_info_start <= action_detail_info_end <= phase_end):
                            continue
                    
                        num_samples = 0

                        if action_detail_info.get('args', {}).get("input_id_length") != "1":
                            phase = 0 # prefill
                        else:
                            phase = 1 # decode

                        if phase == 0 and find_prefill == False: # prefill
                            find_prefill = True
                            SERVING_PID = action_detail_info.get('pid')
                            recs.extend(
                                request_bundle(
                                    0,                      #phase
                                    phase_start-offset,     #phase_start
                                    sample_id,              #req_id
                                    range_start - offset,   #arrival
                                    first_token - offset,   #first_token
                                    last_token - offset,    #last_token
                                    phase_start - range_start,  #queue_duration
                                    #prompt_length           #token_count
                                    int(action_detail_info.get('args',{}).get("input_id_length"))
                                )
                            )
                        if phase == 1 and find_decode == False: # decode
                            find_decode = True
                            SERVING_PID = action_detail_info.get('pid')
                            recs.extend(
                                request_bundle(
                                    1,                      #phase
                                    first_token-offset,     #phase_start
                                    sample_id,              #req_id
                                    range_start - offset,   #arrival
                                    first_token - offset,   #first_token
                                    last_token - offset,    #last_token
                                    token_count=int(sample_completed.get('args', {}).get("completion_tokens"))-int(action_detail_info.get('args',{}).get("input_id_length"))
                                )
                            )
    elif trace_version == "2026.4.1":
        print(f"\033[33m[TRACE]\033[0m trace_version = {trace_version}")

        sampling_ts_ns      = [int(Decimal(str(event.get("ts"))) * 1_000) for event in samplings        ]
        action_ts_ns        = [int(Decimal(str(event.get("ts"))) * 1_000) for event in actions          ]
        action_detail_ts_ns = [int(Decimal(str(event.get("ts"))) * 1_000) for event in actions_detail   ]

        for sample_arrived in arrivals:
            sample_id   = sample_arrived.get('args',{}).get("sample_id")
            pid         = sample_arrived.get("pid")
            prompt_length = int(sample_arrived.get('args',{}).get("prompt_len"))

            ts_ns       = int(Decimal(str(sample_arrived.get("ts"))) * 1_000)  # ts: 마이크로초(us)
            dur_ns      = int(Decimal(str(sample_arrived.get("dur"))) * 1_000)  # dur: 마이크로초(us)
            start_ts    = ts_ns - ts_offset
            end_ts      = start_ts + dur_ns
            range_start = end_ts

            # sample_arrived 의 sample_id, pid 가 일치하는 sample_completed 를 찾는다.
            # tid는 다를 수 있다.
            # 없으면 해당 arrived 에 대한 record를 만들지 않는다.
            # 여러 개면 가장 빠른 시각을 고른다.

            matched_completions = [
                sample_completed for sample_completed in completions
                if sample_completed.get("pid") == pid
                and sample_completed.get('args',{}).get('sample_id') == sample_id
                and (int(Decimal(str(sample_completed.get("ts"))) * 1_000) - ts_offset) >= range_start
            ]

            if not matched_completions:
                continue

            sample_completed = min(
                matched_completions,
                key=lambda event: int(Decimal(str(event.get("ts"))) * 1_000)
            )

            range_end   = (int(Decimal(str(sample_completed.get("ts"))) * 1_000) - ts_offset)

            token_ends = []

            # sample_id 와 pid 가 일치하는 sampling_done 의 end_ts 를 모은다.
            # 해당 sampling_done 이 sample_arrived ~ sample_completed 구간 안에 들어오면 token_ends 에 추가한다.
            # sampling_done 은 sample_arrived 이후만 검사하면 된다.
            sampling_start_idx = bisect_left(sampling_ts_ns, ts_ns)
            for sampling_idx in range(sampling_start_idx, len(samplings)):
                sampling_done           = samplings[sampling_idx]
                sampling_ts_ns_value    = sampling_ts_ns[sampling_idx]
                sampling_done_start     = sampling_ts_ns_value - ts_offset
                sampling_done_end       = sampling_done_start + int(Decimal(str(sampling_done.get('dur'))) * 1_000)

                if sampling_done_start > range_end:
                    #sample_completed 이후의 sampling_done이 나오면 더이상 sampling done을 검사하지 않는다.
                    break

                if ((sampling_done.get("pid") != pid)
                    or (sampling_done.get('args', {}).get("sample_id") != sample_id)):
                    continue

                token_ends.append(sampling_done_end)

            if not token_ends:
                continue

            first_token, last_token = min(token_ends), max(token_ends)
            find_prefill, find_decode = False, False

            # action_info 도 sample_arrived 이후만 검사하면 된다.
            action_start_idx = bisect_left(action_ts_ns, ts_ns)
            for action_idx in range(action_start_idx, len(actions)):
                action_info         = actions[action_idx]
                action_info_ts_ns   = action_ts_ns[action_idx]
                action_info_start   = action_info_ts_ns - ts_offset
                action_info_end     = int(Decimal(str(action_info.get('ts'))) * 1_000) - ts_offset + int(Decimal(str(action_info.get('dur'))) * 1_000)

                if ((find_prefill and find_decode)
                    or (action_info_start > range_end)):
                    #sample_completed 이후의 action_info가 나오면 더이상 action_info를 검사하지 않는다.
                    break

                if (action_info.get("pid") != pid):
                    continue

                action_id   = action_info.get('args',{}).get('action_id')
                num_samples = int(action_info.get('args',{}).get('num_samples'))

                # sampling_done은 actino_info 이후만 검사하면 된다.
                sampling_start_idx = bisect_left(sampling_ts_ns, action_info_ts_ns)
                for sampling_idx in range(sampling_start_idx, len(samplings)):
                    sampling_done = samplings[sampling_idx]

                    if ((find_prefill and find_decode)
                        or (num_samples == 0)):
                        break

                    if sampling_done.get("pid") != pid:
                        continue

                    num_samples -= 1
                    phase_start = action_info_start
                    phase_end   = int(Decimal(str(sampling_done.get('ts'))) * 1_000) - ts_offset + int(Decimal(str(sampling_done.get('dur'))) * 1_000)

                    # action_detail_info는 action_info 이후만 검사하면 된다.
                    action_detail_start_idx = bisect_left(action_detail_ts_ns, action_info_ts_ns)
                    for action_detail_idx in range(action_detail_start_idx, len(actions_detail)):
                        action_detail_info          = actions_detail[action_detail_idx]
                        action_detail_info_start    = action_detail_ts_ns[action_detail_idx] - ts_offset
                        action_detail_info_end      = int(Decimal(str(action_detail_info.get('ts'))) * 1_000) - ts_offset + int(Decimal(str(action_detail_info.get('dur'))) * 1_000)
                        if ((find_prefill and find_decode)
                            or (phase_end < action_detail_info_start)
                            or (sampling_done.get('args', {}).get("sample_id") != sample_id)):
                            #sampling_done 이후의 action_detail_info가 나오면 더이상 action_detail_info를 검사하지 않는다.
                            break

                        if ((action_detail_info.get("pid") != pid)
                            or (action_detail_info.get('args', {}).get("sample_id") != sample_id)
                            or (action_detail_info.get('args', {}).get("action_id") != action_id)):
                            continue

                        #if action_detail_info.get('args', {}).get("input_id_length") != "1":
                            #phase = 0 # prefill
                        #else:
                            #phase = 1 # decode
                        
                        if find_prefill == False :
                            phase = 0 # prefill
                        else :
                            phase = 1 # decode

                        if phase == 0 and find_prefill == False: # prefill
                            find_prefill = True
                            SERVING_PID = action_detail_info.get('pid')
                            for process in processes:
                                if process['pid'] == int(SERVING_PID) :
                                    if process["npu"] == DEVICE["name"]:
                                        recs.extend(
                                            request_bundle(
                                                0,                          #phase
                                                phase_start-offset,         #phase_start
                                                sample_id,                  #req_id
                                                range_start - offset,       #arrival
                                                first_token - offset,       #first_token
                                                last_token - offset,        #last_token
                                                phase_start - range_start,  #queue_duration
                                                #prompt_length              #token_count
                                                int(action_detail_info.get('args',{}).get("input_id_length")),
                                                DEVICE["id"],
                                            )
                                        )
                        if phase == 1 and find_decode == False: # decode
                            find_decode = True
                            SERVING_PID = action_detail_info.get('pid')
                            for process in processes:
                                if process['pid'] == int(SERVING_PID) :
                                    if process["npu"] == DEVICE["name"]:
                                        recs.extend(
                                            request_bundle(
                                                1,                      #phase
                                                first_token-offset,     #phase_start
                                                sample_id,              #req_id
                                                range_start - offset,   #arrival
                                                first_token - offset,   #first_token
                                                last_token - offset,    #last_token
                                                token_count=int(sample_completed.get('args', {}).get("completion_tokens"))-int(action_detail_info.get('args',{}).get("input_id_length")),
                                                device_id=DEVICE["id"],
                                            )
                                        )
    else:
        raise RuntimeError(f"Unsupported trace version: {trace_version}. No request records generated.")


# ── ★ 바꿀 곳 5 (file) ───────────────────────────────────────────────────────
def read_file(handle):
    """Kind file — 실행 중에는 아무것도 안 주고 세션이 끝나면 결과 파일 하나를 떨궈 주는 SDK.
       run 끝에 한 번 불린다. 레코드는 실시간이 아니라 사후에 들어온다.

       Chrome Tracing JSON 이면 ts(시작, µs) · dur(길이) · pid · tid 가 그대로 대응된다.
           for ev in json.load(open(path))["traceEvents"]:
               start = ev["ts"] * 1000                       # µs → ns
               recs.append({"metric": "kernel", "value": ev["dur"] * 1000, "unit": "ns",
                            "ts": start, "device.id": DEVICE_ID, "process.id": ev["pid"],
                            "kernel.start": start, "kernel.end": start + ev["dur"] * 1000})
       파일의 시각이 어느 시계인지(호스트 monotonic? 벽시계? SDK 자체?) 를 반드시 확인하고 offset_a 로 맞춘다.
       예제는 파일이 없으므로 빈 목록.
    """

    rt = time.clock_gettime_ns(time.CLOCK_REALTIME)
    print(f"rt = {rt}")
    recs = []

    arrivals = []
    completions = []
    samplings = []
    phases = []
    actions_detail = []
    actions = []
    total_generated_tokens = 0

    path = Path(TRACE_DIR).resolve()
    with open(path, encoding='utf-8') as f:
        events = json.load(f)

    m0 = mono_ns()
    rt = time.clock_gettime_ns(time.CLOCK_REALTIME)
    offset = rt-m0
    print(f"rt={rt}ns")
    print(f"m0={m0}ns")
    print(f"offset = {offset}ns")
#offset = offset -766000000000000 #for debug

    # trace version check
    try:
        trace_version = version('furiosa-llm')
    except PackageNotFoundError:
        trace_version = None

    if trace_version == "old":
        for event in events:
            if event.get('cat') == 'DeviceRuntime' and event.get('ph') == 'b':
                args = event.get('args', {})
                tid = event.get('tid')
                pid = event.get('pid')
                start_ts = int(args.get('start_ts'))-offset
                end_ts = int(args.get('end_ts'))-offset
                recs.append({"metric": "api", "value": end_ts - start_ts, "unit": "ns",
                             "ts": start_ts, "process.id": pid, "correlation.id":"",
                             "api.start": start_ts, "api.end": end_ts, "thread.id": tid})
                print(f"\033[33m[API]\033[0m tid={tid}, start_ts={start_ts}, end_ts={end_ts}")

            if event.get('name') == 'map_cpu_input':
                args = event.get('args', {})
                tid = event.get('tid')
                pid = event.get('pid')
                start_ts = int(args.get('start_ts'))-offset
                end_ts = int(args.get('end_ts'))-offset
                for process in processes:
                    if process['pid'] == int(pid) :
                        if process["npu"] == DEVICE["name"]:
                            recs.append({"metric": "copy", "value": end_ts - start_ts, "unit": "ns",
                                         "ts": start_ts, "process.id": pid, "correlation.id":"", "device.id":DEVICE["id"],
                                         "copy.start": start_ts, "copy.end": end_ts, "thread.id": tid})
                print(f"\033[33m[COPY]\033[0m tid={tid}, start_ts={start_ts}, end_ts={end_ts}")

            if event.get('cat') == 'NPU':
                args = event.get('args', {})
                tid = event.get('tid')
                pid = event.get('pid')
                start_ts = int(args.get('start_ts'))-offset
                end_ts = int(args.get('end_ts'))-offset
                name = event.get('name')
                for process in processes:
                    if process['pid'] == int(pid) :
                        if process["npu"] == DEVICE["name"]:
                            recs.append({"metric": "kernel", "value": end_ts - start_ts, "unit": "ns",
                                         "ts": start_ts, "process.id": pid, "correlation.id":"", "device.id": DEVICE["id"],
                                         "kernel.name.full": name,
                                         "kernel.start": start_ts, "kernel.end": end_ts, "thread.id": tid})
                print(f"\033[33m[NPU]\033[0m name={name}, tid={tid}, start_ts={start_ts}, end_ts={end_ts}")


            if event.get('name') == "sample_arrived":
                arrivals.append(event)
            elif event.get('name') == "sample_completed":
                completions.append(event)
            elif event.get('name') == "sampling_done":
                samplings.append(event)
            elif event.get('name') in ("IoProxy::prefill", "IoProxy::decode"):
                phases.append(event)
            elif event.get('name') == "action_detail_info":
                actions_detail.append(event)
            elif event.get('name') == "action_info":
                actions.append(event)
    
        phases.sort(key=lambda event: int(event.get('args', {}).get("start_ts")))
        actions_detail.sort(key=lambda event: int(event.get('args', {}).get("start_ts")))
        actions.sort(key=lambda event: int(event.get('args', {}).get("start_ts")))

        #make_request_recs_legacy(recs, arrivals, completions, samplings, actions, actions_detail, offset)
        make_request_recs(recs, arrivals, completions, samplings, actions, actions_detail, offset)
    elif trace_version == "2026.4.1":
        traceEvents = events["traceEvents"]

        # 대형 trace 에서 카테고리마다 전체 목록을 다시 훑지 않도록 한 번에 분류한다.
        npu_events = []
        launch_events = []
        copy_events = []
        sync_events = []
        sample_arrived_events = []
        sample_completed_events = []
        sampling_done_events = []
        action_info_events = []
        action_detail_info_events = []
        phase_events = []
        for event in traceEvents:
            name = event.get('name')
            if event.get('cat') == 'NPU':
                npu_events.append(event)
            if name == 'Stream::launch':
                launch_events.append(event)
            elif name in ('Stream::d2h', 'Stream::h2d'):
                copy_events.append(event)
            elif name in ('Stream::sync', 'Stream::wait', 'Stream::wait_batch'):
                sync_events.append(event)
            elif name == 'sample_arrived':
                sample_arrived_events.append(event)
            elif name == 'sample_completed':
                sample_completed_events.append(event)
            elif name == 'sampling_done':
                sampling_done_events.append(event)
            elif name == 'action_info':
                action_info_events.append(event)
            elif name == 'action_detail_info':
                action_detail_info_events.append(event)
            elif name in ('IoProxy::prefill', 'IoProxy::decode'):
                phase_events.append(event)

        sampling_done_events.sort(          key=lambda event: int(Decimal(str(event.get('ts'))) * 1_000))
        phase_events.sort(                  key=lambda event: int(Decimal(str(event.get('ts'))) * 1_000))
        action_detail_info_events.sort(     key=lambda event: int(Decimal(str(event.get('ts'))) * 1_000))
        action_info_events.sort(            key=lambda event: int(Decimal(str(event.get('ts'))) * 1_000))

        differences_ns = []

        # ts_offset 계산: ts - span_start 의 평균값을 구한다.
        for event in npu_events:
            args = event.get('args', {})
            # duration : us
            # ts : us
            span_start_ns = (
                int(args.get("span_start_sec")) * 1_000_000_000
                + int(args.get("span_start_nsec"))
            )
            ts_ns = Decimal(str(event.get("ts"))) * 1_000  # ts: 마이크로초(us)
            differences_ns.append(ts_ns - span_start_ns)

        if not differences_ns:
            raise ValueError("ts_offset을 구할 수 없음. (cat이 'NPU'인 항목이 없음)")

        ts_offset = int(sum(differences_ns) / len(differences_ns))
        #offset = -ts_offset # 검증용

        print(f"NPU 항목 수: {len(npu_events)}")
        print(f"평균 차이 (ts - span_start): {ts_offset}ns")

        # API metric
        for event in launch_events:
            tid = event.get("tid")
            pid = event.get("pid")
            ts_ns = int(Decimal(str(event.get("ts"))) * 1_000)  # ts: 마이크로초(us)
            dur_ns = int(Decimal(str(event.get("dur"))) * 1_000)  # dur: 마이크로초(us)
            start_ts = ts_ns - ts_offset
            end_ts = start_ts + dur_ns
            recs.append({
                "metric": "api",
                "value": dur_ns,
                "unit": "ns",
                "ts": start_ts - offset,
                "process.id": pid,
                "correlation.id": "",
                "api.start": start_ts - offset,
                "api.end": end_ts - offset,
                "thread.id": tid,
            })
            #print(f"\033[33m[API]\033[0m name={event.get('name')}, tid={tid}, pid={pid}, value={dur_ns}, start_ts={start_ts-offset}, end_ts={end_ts-offset}")

        seen_kernel_hashes = set()
        for event in npu_events:
            tid = event.get("tid")
            pid = event.get("pid")
            ts_ns = int(Decimal(str(event.get("ts"))) * 1_000)  # ts: 마이크로초(us)
            dur_ns = int(Decimal(str(event.get("dur"))) * 1_000)  # dur: 마이크로초(us)
            start_ts = ts_ns - ts_offset
            end_ts = start_ts + dur_ns
            name = event.get("name")
            for process in processes:
                if process['pid'] == int(pid) :
                    if process["npu"] == DEVICE["name"]:
                        # 기존 kernel 레코드 생성 로직
                        # recs.append({
                        #     "metric": "kernel",
                        #     "value": dur_ns,
                        #     "unit": "ns",
                        #     "ts": start_ts - offset,
                        #     "process.id": pid,
                        #     "correlation.id": "",
                        #     "device.id": DEVICE["id"],
                        #     "kernel.name.full": name,
                        #     "kernel.start": start_ts - offset,
                        #     "kernel.end": end_ts - offset,
                        #     "thread.id": tid,
                        # })
                        kernel_hash = hashlib.sha256(
                            f"{name}\0{pid}".encode("utf-8")
                        ).hexdigest()
                        if kernel_hash not in seen_kernel_hashes:
                            seen_kernel_hashes.add(kernel_hash)
                            recs.append({
                                "metric": "kernel.name.full",
                                "value": name,
                                "unit": "{name}",
                                "ts": start_ts - offset,
                                "process.id": pid,
                                "device.id": DEVICE["id"],
                                "kernel.name.hash": kernel_hash,
                                "thread.id": tid,
                            })
                        recs.append({
                            "metric": "kernel",
                            "value": dur_ns,
                            "unit": "ns",
                            "ts": start_ts - offset,
                            "process.id": pid,
                            "device.id": DEVICE["id"],
                            "correlation.id": "",
                            "kernel.name.hash": kernel_hash,
                            "kernel.start": start_ts - offset,
                            "kernel.end": end_ts - offset,
                            "thread.id": tid,
                        })
            #print(f"\033[33m[NPU]\033[0m name={name}, device.id={DEVICE["id"]}, tid={tid}, pid={pid}, value={dur_ns}, start_ts={start_ts-offset}, end_ts={end_ts-offset}")

        for event in copy_events:
            tid = event.get("tid")
            pid = event.get("pid")
            ts_ns = int(Decimal(str(event.get("ts"))) * 1_000)  # ts: 마이크로초(us)
            dur_ns = int(Decimal(str(event.get("dur"))) * 1_000)  # dur: 마이크로초(us)
            start_ts = ts_ns - ts_offset
            end_ts = start_ts + dur_ns
            direction = 1 if event.get("name") == "Stream::h2d" else 2
            for process in processes:
                if process['pid'] == int(pid) :
                    if process["npu"] == DEVICE["name"]:
                        recs.append({
                            "metric": "copy",
                            "value": dur_ns,
                            "unit": "ns",
                            "ts": start_ts - offset,
                            "process.id": pid,
                            "correlation.id": "",
                            "device.id": DEVICE["id"],
                            "copy.start": start_ts - offset,
                            "copy.end": end_ts - offset,
                            "copy.direction": direction,
                            "thread.id": tid,
                        })
            #print(f"\033[33m[COPY]\033[0m name={event.get('name')}, direction={direction}, device.id={DEVICE["id"]}, tid={tid}, pid={pid}, value={dur_ns}, start_ts={start_ts-offset}, end_ts={end_ts-offset}")

        for event in sync_events:
            tid = event.get("tid")
            pid = event.get("pid")
            ts_ns = int(Decimal(str(event.get("ts"))) * 1_000)  # ts: 마이크로초(us)
            dur_ns = int(Decimal(str(event.get("dur"))) * 1_000)  # dur: 마이크로초(us)
            start_ts = ts_ns - ts_offset
            end_ts = start_ts + dur_ns
            for process in processes:
                if process['pid'] == int(pid) :
                    if process["npu"] == DEVICE["name"]:
                        recs.append({
                            "metric": "sync",
                            "value": dur_ns,
                            "unit": "ns",
                            "ts": start_ts - offset,
                            "process.id": pid,
                            "correlation.id": "",
                            "device.id": DEVICE["id"],
                            "sync.start": start_ts - offset,
                            "sync.end": end_ts - offset,
                            "thread.id": tid,
                        })
            #print(f"\033[33m[SYNC]\033[0m name={event.get('name')}, device.id={DEVICE["id"]}, tid={tid}, pid={pid}, value={dur_ns}, start_ts={start_ts-offset}, end_ts={end_ts-offset}")

        make_request_recs(recs, sample_arrived_events, sample_completed_events, sampling_done_events, action_info_events, action_detail_info_events, offset, ts_offset=ts_offset, trace_version=trace_version)
    else:
        raise RuntimeError(f"Unsupported trace version: {trace_version}. No request records generated.")
    return recs


def kind_status(sdk_err=None, unusable=None):
    """봉투에 실을 enabled / disabled 와 실제로 돌릴 Kind.
       레코드의 source 는 SOURCE 하나이므로 enabled 에는 SOURCE 를 적고(검수기가 source ∈ enabled 를 본다),
       돌리지 않는 Kind 는 "SOURCE/kind" 로 disabled 에 사유와 함께 남긴다 — 사유를 넷으로 구분한다:
       미지원 · 선택 안 됨 · SDK 사용 불가(11-05) · 이 환경에서 못 씀(11-05)."""
    unusable = unusable or {}
    active, disabled = set(), []
    for k in ('poll', 'callback', 'file'):
        if k not in SUPPORTED:
            why = "미지원 (SDK 가 이 Kind 를 제공하지 않음)"
        elif k not in KINDS:
            why = f"선택 안 됨 (kind {k})"
        elif sdk_err and k in NEEDS_SDK:
            why = f"SDK 사용 불가 ({sdk_err})"
        elif k in unusable:
            why = f"이 환경에서 못 씀 ({unusable[k]})"
        else:
            active.add(k)
            continue
        disabled.append({"adapter": f"{SOURCE}/{k}", "reason": why})
    enabled = [SOURCE] if active else []
    return enabled, disabled, active


# ══════════════════════════════════════════════════════════════════════════
#  아래부터는 그대로 써도 된다
# ══════════════════════════════════════════════════════════════════════════
def clock_anchor(offset_a):
    """monotonic → realtime → monotonic 순으로 읽어, 가운데 값과 읽기 오차를 함께 낸다.

       offset_a: 소스 원시시각 → 호스트 monotonic 오프셋(ns).
                 소스가 시각을 주지 않으면 0, 앵커가 불가능하면 None.
    """
    m0 = mono_ns()
    rt = time.clock_gettime_ns(time.CLOCK_REALTIME)
    m1 = mono_ns()
    return {"reference": "CLOCK_MONOTONIC",
            "monotonic_ns": (m0 + m1) // 2,
            "realtime_ns": rt,
            "read_uncertainty_ns": m1 - m0,
            "offset_a": offset_a}


def measure_offset_a(handle):
    """소스가 자기 시각을 줄 때만 필요하다.

       [바꿀 곳]
         m0 = mono_ns()
         sdk_ts = smi.get_timestamp(handle)      # SDK 가 주는 시각(ns)
         m1 = mono_ns()
         return {SOURCE: sdk_ts - (m0 + m1) // 2}

       소스가 시각을 주지 않으면(우리가 호출 시각을 ts 로 쓰면) 0,
       초 단위 등 정밀도가 모자라 앵커가 불가능하면 None 을 싣는다.
    """
    return {SOURCE: 0}


def envelope(handle, status, devices, diagnostics):
    return {"type": "envelope", "schema": "xsc/0.2", "run.id": RUN_ID,
            "node.id": NODE_ID,               # 다중 노드 구분용 라벨 — 수집기가 (node.id, run.id) 로 세션을 나눈다
            "measurer.version": "example-measurer/0.3",
            "host": {"hostname": platform.node(), "kernel": platform.release(),
                     "timezone": time.strftime("%Z%z"),
                     "boot_id": read_boot_id(),
                     "machine_id": read_machine_id(),   # 재부팅해도 안 바뀌는 기계 키 (필수)
                     "cpu_model": platform.processor() or "unknown"},
            "clock": clock_anchor(measure_offset_a(handle)),
            "devices": devices,
            "adapters.enabled": status[0],
            "adapters.disabled": status[1],
            "adapters.diagnostics": diagnostics,
            "workload": "example run"}


def read_boot_id():
    try:
        with open("/proc/sys/kernel/random/boot_id") as f:
            return f.read().strip()
    except OSError:
        return None


def read_machine_id():
    """/etc/machine-id — 재부팅해도 바뀌지 않는 호스트 고유값. hostname 은 컨테이너·클러스터에서
       겹칠 수 있고 boot_id 는 재부팅마다 바뀌므로, 노드를 이어 보려면 이 값이 필요하다."""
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
#  전송 — xsc_transport.py (Xenoscube 관리, 10-30 분리). 이 파일은 고치지 말고 import 해서 쓴다.
#  전송 규칙이 바뀌면 xsc_transport.py 만 바꿔 끼우면 된다 (계약 §6b · §6c).
# ══════════════════════════════════════════════════════════════════════════


def main():
    # ── 시작 (계약 §6d 1절) — 여기서 실패해도 측정기는 끝나지 않는다. 안 되는 부분만 끄고 사유를 봉투에 남긴다
    sdk_err, handle = None, None
    try:
        handle = open_device()
    except Exception as e:                                   # S1 SDK 열기 실패 → NEEDS_SDK 만 끄고 계속
        sdk_err = f'{type(e).__name__}: {e}'
        print(f'[measurer] ⚠ SDK 열기 실패: {sdk_err} — {sorted(NEEDS_SDK & KINDS & SUPPORTED)} 를 끄고 계속 '
              f'(수집기 연결 · 시계 응답은 그대로)', flush=True)
    devices, inv_src = [], None

    if sdk_err is None:
        try:
            devices, inv_src = [read_inventory(handle)], 'sdk'
        except Exception as e:                               # S3 장치 정보 실패 → OS 정보로
            print(f'[measurer] ⚠ 장치 정보 읽기 실패: {type(e).__name__}: {e} — OS 정보로 대신', flush=True)
            devices, inv_src = [inventory_with_os(handle)], 'os'

    if not devices:                                          # S2 · S3 · S4
        try:
            devices = inventory_without_sdk()
        except Exception as e:
            print(f'[measurer] ⚠ OS 장치 목록도 실패: {type(e).__name__}: {e}', flush=True)
        inv_src = 'os' if devices else 'none'
        if not devices:
            print('[measurer] ⚠ 장치 목록 없음 — 봉투 devices[] 가 빈 채로 나감 (사유는 adapters.disabled)', flush=True)

    unusable = {}
    for k in sorted(KINDS & SUPPORTED):                      # S5 고른 Kind 를 이 환경에서 못 쓰면 그 Kind 만 끔
        if sdk_err and k in NEEDS_SDK:
            continue
        try:
            why = check_kind(k, handle)
        except Exception as e:
            why = f'{type(e).__name__}: {e}'

        if why:
            unusable[k] = why
            print(f'[measurer] ⚠ kind {k} 를 끔 — {why}', flush=True)

    status = kind_status(sdk_err, unusable)
    active = status[2]
    diagnostics = {SOURCE: {"sdk": "ok" if sdk_err is None else f"실패: {sdk_err}", "inventory": inv_src}}

    env = envelope(handle, status, devices, diagnostics)
    #print(env)
    spool = Spool(SPOOL_DIR, RUN_ID)
    spool.write_envelope(env)
    if 'spool' in FAKE_FAIL:                   # 시험용: 레코드 50건 뒤 스풀 쓰기 실패
        _append = spool.append
        def _bad_append(r):
            if spool.last >= 50:
                raise OSError('시험: 스풀 쓰기 실패 (XSC_FAKE_FAIL=spool)')
            return _append(r)
        spool.append = _bad_append
    print(f'[measurer] run.id={RUN_ID}  스풀 {spool.path}', flush=True)

    sender = Sender(spool, env, HOST, PORT, reconnect_sec=RECONNECT_SEC, ack_stall_sec=ACK_STALL_SEC,
                    send_timeout_sec=SEND_TIMEOUT_SEC, giveup_sec=GIVEUP_SEC)
    sender.start()                         # 수집기가 아직 없어도 된다 — 붙을 때까지 재시도

    print(f'[measurer] kinds 선택 {sorted(KINDS)} · 지원 {sorted(SUPPORTED)} → 수집 {sorted(active)} · 주기 {INTERVAL}s', flush=True)

    def emit(recs):
        for r in recs:
            r["run.id"] = RUN_ID          # envelope 의 run.id 와 같은 값
            r["source"] = SOURCE
            spool.append(r)               # seq 를 붙여 스풀에. 소켓은 전송 스레드가
        return len(recs)

    stop = []                              # E1 SIGTERM · Ctrl+C → 정상 종료 (남은 것 보내고 0)
    signal.signal(signal.SIGTERM, lambda *_: stop.append('SIGTERM'))

    t0 = time.monotonic()
    spool_full, crashed, last_err = False, None, {}
    try:
        for _ in range(ROUNDS):
            if stop:
                print(f'[measurer] {stop[0]} — 측정을 끝내고 남은 것을 보냄', flush=True)
                break
            # 10-30: 수집 끊김을 선언해도 측정은 계속 — 측정을 멈추는 건 스풀 크기 상한뿐
            if spool.too_big(SPOOL_MAX_MB):
                spool_full = True
                print(f'[measurer] ✗ 스풀 {spool.size_mb():.1f} MB 가 상한 --spool-max-mb {SPOOL_MAX_MB:g} 를 넘음 — '
                      f'측정을 끝냄 ({spool.last}번까지 스풀에 있음)', flush=True)
                break
            ts = mono_ns()                    # 레코드의 ts 는 호스트 CLOCK_MONOTONIC
            # 회차마다 측정기 자신의 값 — SDK 가 안 열려도 나감 → 수집기에서 '살아 있음' 이 보인다 (계약 §6)
            emit([{"metric": "profiler.clock.offset", "value": clock_anchor(None)["read_uncertainty_ns"],
                   "unit": "ns", "ts": ts}])
            for k, fn in (('poll', lambda: read_poll(ts, handle)), ('callback', lambda: read_callback(ts, handle))):
                if k not in active:
                    continue
                # try 는 값을 모으는 부분(fn)만 감싼다. 스풀 쓰기(emit)는 뼈대라 밖에 둔다 —
                # 뼈대 오류를 '회차 실패' 로 삼키면 번호 · 스풀이 조용히 깨질 수 있다 → E3 로 가서 종료 코드 1 (계약 §6d)
                try:
                    got = fn()
                except Exception as e:            # R2 회차 전체 실패 → 이번 회차만 건너뜀, 다음 회차에 다시
                    why = f'{type(e).__name__}: {e}'
                    POLL_ERRORS[f'kind.{k}'] = POLL_ERRORS.get(f'kind.{k}', 0) + 1
                    if last_err.get(k) != why:
                        print(f'[measurer] ⚠ {k} 회차 실패 — {why} (다음 회차에 다시)', flush=True)
                        last_err[k] = why
                    continue
                emit(got)
            for m, c in POLL_ERRORS.items():      # 실패 누계 — 바뀐 것만
                if _prev.get(('err', m)) != c:
                    _prev[('err', m)] = c
                    emit([{"metric": "profiler.poll.errors", "value": c, "unit": "{error}", "ts": ts,
                           "ext": True, "xsc.of": m}])
            spool.commit()                    # 회차마다 디스크에 내리고 전송 스레드를 깨움
            time.sleep(INTERVAL)              # 주기 — 인자로 받은 값
        if 'file' in active and not spool_full:   # 세션 결과 파일은 run 끝에 한 번
            try:
                got = read_file(handle)
            except Exception as e:
                got = []
                print(f'[measurer] ⚠ 결과 파일 읽기 실패 — {type(e).__name__}: {e}', flush=True)
            emit(got)
    except KeyboardInterrupt:
        print('[measurer] Ctrl+C — 측정을 끝내고 남은 것을 보냄', flush=True)
    except Exception:                          # E3 표에 없는 오류 중 측정기 뼈대(스풀 · seq · 전송 · 봉투) — 스풀은 닫고 남은 범위를 남긴 뒤 종료 코드 1
        crashed = traceback.format_exc()
        print(f'[measurer] ✗ 예상 못 한 오류로 측정을 끝냄\n{crashed}', flush=True)
    try:
        spool.finish()
    except Exception:
        crashed = crashed or traceback.format_exc()
        print(f'[measurer] ✗ 스풀 닫기 실패\n{traceback.format_exc()}', flush=True)
    measure_s = time.monotonic() - t0

    acked = sender.close(LINGER_SEC)
    print(f'[measurer] 측정 {measure_s:.2f}s · 레코드 {spool.last}건 · 수집기 연결 {sender.connects}회 · '
          f'수집기 저장 확인(ack) {acked}/{spool.last}', flush=True)
    if POLL_ERRORS:
        print(f'[measurer] 읽기 실패 누계 {dict(POLL_ERRORS)}', flush=True)
    if acked < spool.last:
        print(f'[measurer] ⚠ {acked + 1}~{spool.last}번은 수집기 확인을 못 받음 — 스풀 {spool.path} 에 남아 있음. '
              f'수집기에 파일로 전달하면 같은 seq 는 중복 제거됨', flush=True)
    if crashed:                            # 11-05: 예상 못 한 오류 — 종료 코드 1
        sys.exit(1)
    if spool_full:                        # 10-30: 측정을 끝까지 못 함 — 종료 코드 4
        sys.exit(4)
    if sender.gave_up and acked < spool.last:   # 10-30: 측정은 끝까지 했지만 수집기에 다 못 보냄 — 종료 코드 3
        print(f'[measurer] ✗ 측정은 끝까지 했으나 수집기에 다 보내지 못함 (수집 끊김: {sender.gave_up_why}). '
              f'확인받은 번호 {acked} · 남은 범위 {acked + 1}~{spool.last} (스풀 {spool.path})', flush=True)
        sys.exit(3)


if __name__ == '__main__':
    main()
