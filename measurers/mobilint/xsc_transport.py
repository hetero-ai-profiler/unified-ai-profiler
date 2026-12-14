#!/usr/bin/env python3
"""xsc_transport.py — 측정기 → 수집기 전송 모듈 (Xenoscube 관리, 10-30 example_measurer.py 에서 분리)

   측정기 개발자는 이 파일을 고치지 않고 그대로 import 한다. 전송 규칙이 바뀌면 이 파일만 바꿔 끼운다.
     from xsc_transport import Spool, Sender, mono_ns

   들어 있는 것 (인터페이스 계약 §1 · §5 · §6b · §6c)
     Spool  — 레코드에 seq 를 붙여 스풀 파일에 먼저 씀, "N번부터 다시 읽기"
     Sender — 수집기 연결 · 봉투 · resume · 재전송 · ack · time_probe 응답(시계)
              규칙 1 ack 정체 → 끊고 재연결 (ack_stall_sec, 기본 30)
              규칙 2 보내기 한 번 시간 제한 (send_timeout_sec, 기본 15)
              규칙 3 수집 끊김 선언 · 알림, 측정 · 재연결은 계속 (giveup_sec, 기본 300)
              규칙 4 linger 는 ack 가 멈춘 뒤부터 (close(linger))
              규칙 5 스풀 크기 상한 → Spool.too_big(max_mb) 로 측정 쪽이 판단
              resume 이 없으면 확인받은 번호(ack) 다음부터

   쓰는 법 (example_measurer.py 의 main 참고)
     spool = Spool(폴더, run_id); spool.write_envelope(env)
     sender = Sender(spool, env, host, port, reconnect_sec=2, ack_stall_sec=30, send_timeout_sec=15, giveup_sec=300)
     sender.start()
     회차마다: spool.append(rec) … spool.commit()   /  spool.too_big(max_mb) 면 측정 끝
     끝: spool.finish(); acked = sender.close(linger_sec)
"""
import json, os, socket, threading, time


def mono_ns():
    return time.clock_gettime_ns(time.CLOCK_MONOTONIC)


# ══════════════════════════════════════════════════════════════════════════
#  전송 — 스풀 먼저, 수집기는 스풀을 읽어서 (10-20 갱신, 계약 §1·§6b). 그대로 써도 된다
# ══════════════════════════════════════════════════════════════════════════
#
#   측정 스레드(main)                 전송 스레드(Sender)                     읽기 스레드(연결마다 하나)
#   ─────────────────                 ───────────────────                     ──────────────────────────
#   레코드에 seq 를 붙여               연결 → 봉투 → resume 기다림              time_probe → 즉시 time_echo
#   스풀 파일에 쓴다 (항상)            → resume+1 번부터 스풀을 읽어 보냄       resume   → 몇 번부터 보낼지
#   소켓은 만지지 않는다               끊기면 reconnect_sec 뒤 다시             ack      → 수집기가 저장한 마지막 번호
#   스풀이 상한 넘으면 측정 끝(too_big)  ack 가 ack_stall_sec 멈추면 끊고 다시
#                                      ack 가 giveup_sec 멈추면 '수집 끊김' 선언 (재연결은 계속) (10-30)
#
#   수집기가 느려도 측정 스레드는 스풀에만 쓰므로 막히지 않는다. 밀린 만큼은 스풀에 남아 있다가 따라잡는다.

class Spool:
    """스풀 파일 — 첫 줄은 봉투, 이후 레코드 한 줄씩 (seq 1, 2, 3 …).
       seq → 파일 위치 색인을 메모리에 들고 있어서, "N번부터 다시 읽기" 가 바로 된다.
       (C++ 로 옮길 때도 같은 구조: 추가만 하는 파일 + seq 별 위치 배열)"""

    def __init__(self, folder, run_id):
        os.makedirs(folder, exist_ok=True)
        self.path = os.path.join(folder, f'{run_id}.ndjson')
        self.w = open(self.path, 'ab')
        self.offsets = [None]               # offsets[seq] = 그 줄이 시작하는 바이트 위치
        self.last = 0                       # 마지막으로 쓴 seq
        self.cv = threading.Condition()     # 새 줄이 생기면 전송 스레드를 깨운다
        self.done = False                   # 측정이 끝나 더 쓸 게 없음

    def write_envelope(self, env):
        self.w.write(json.dumps(env, ensure_ascii=False).encode() + b'\n')
        self.w.flush()

    def append(self, rec):
        """seq 를 붙여 한 줄 쓴다. 측정 스레드만 부른다."""
        with self.cv:
            self.last += 1
            rec['seq'] = self.last
            self.offsets.append(self.w.tell())
            self.w.write(json.dumps(rec, ensure_ascii=False).encode() + b'\n')

    def commit(self):
        """한 회차가 끝날 때 — 디스크에 내리고 전송 스레드를 깨운다."""
        with self.cv:
            self.w.flush()
            os.fsync(self.w.fileno())
            self.cv.notify_all()

    def finish(self):
        self.commit()
        with self.cv:
            self.done = True
            self.cv.notify_all()

    def size_mb(self):
        return self.w.tell() / 1048576

    def too_big(self, max_mb):
        """규칙 5: 스풀 파일이 max_mb 를 넘었나 (0 = 상한 없음). 넘으면 측정 쪽이 측정을 끝낸다."""
        return max_mb > 0 and self.w.tell() > max_mb * 1048576

    def read_from(self, seq, max_bytes=65536):
        """seq 번부터 최대 max_bytes 만큼의 줄을 돌려준다 → (bytes, 다음 seq)."""
        with self.cv:
            last = self.last
        if seq > last:
            return b'', seq
        with open(self.path, 'rb') as r:
            r.seek(self.offsets[seq])
            out = []; size = 0; nxt = seq
            while nxt <= last and size < max_bytes:
                line = r.readline()
                if not line.endswith(b'\n'):
                    break                   # 아직 덜 쓴 줄 — 다음 번에
                out.append(line); size += len(line); nxt += 1
        return b''.join(out), nxt


class Sender(threading.Thread):
    """수집기 연결·재연결·재전송을 맡는다. 측정 스레드와 완전히 분리."""

    def __init__(self, spool, env, host, port, reconnect_sec=2.0, ack_stall_sec=30.0,
                 send_timeout_sec=15.0, giveup_sec=300.0):
        super().__init__(daemon=True)
        self.spool, self.env = spool, env
        self.host, self.port = host, port
        self.reconnect_sec = reconnect_sec      # 연결이 없거나 끊기면 몇 초마다 다시 붙나
        self.ack_stall_sec = ack_stall_sec      # 규칙 1: ack 가 이만큼 멈추면 끊고 다시 붙음
        self.send_timeout_sec = send_timeout_sec  # 규칙 2: 보내기 한 번의 상한
        self.giveup_sec = giveup_sec            # 규칙 3: ack 가 이만큼 안 오면 수집 끊김 선언 (0 = 안 함)
        self.sock = None
        self.send_lock = threading.Lock()   # 레코드 전송과 time_echo 가 같은 소켓을 쓰므로
        self.resume = None                  # 수집기가 알려준 "이미 가진 마지막 seq"
        self.resume_ev = threading.Event()
        self.acked = 0                      # 수집기가 디스크에 저장했다고 알려준 마지막 seq
        self.sent = 0                       # 이번 연결에서 보낸 마지막 seq
        self.connects = 0
        self.dead = False
        self.ack_t = time.monotonic()       # 10-30: ack 가 마지막으로 전진한(또는 밀린 게 없던) 시각
        self.gave_up = False                # 10-30: 수집 끊김을 한 번이라도 선언함
        self.down = False                   # 10-30: 지금 수집 끊김 선언 상태
        self.down_t = 0.0
        self.gave_up_why = ''
        self.stop = threading.Event()

    # ── 읽기 스레드: 수집기 → 측정기 메시지 ─────────────────────────────
    def reader(self, sock):
        buf = b''
        while not self.stop.is_set():
            try:
                chunk = sock.recv(4096)
            except socket.timeout:          # 10-30: 소켓에 보내기 시간 제한을 걸어서 읽기도 시간 초과가 남 — 읽기는 계속
                continue
            except OSError:
                break
            if not chunk:
                break
            buf += chunk
            while b'\n' in buf:
                line, buf = buf.split(b'\n', 1)
                if not line.strip():
                    continue
                try:
                    obj = json.loads(line)
                except ValueError:
                    continue
                t = obj.get('type')
                if t == 'time_probe':
                    # 잠금을 먼저 잡고 **그다음** 시각을 읽는다 — 시각을 읽고 잠금을 기다리면
                    # 기다린 만큼 돌아가는 길만 길어져 offset_b 가 한쪽으로 치우친다
                    with self.send_lock:
                        m0 = mono_ns(); rt = time.clock_gettime_ns(time.CLOCK_REALTIME); m1 = mono_ns()
                        echo = {"type": "time_echo", "id": obj.get("id"), "realtime_ns": rt,
                                "monotonic_ns": (m0 + m1) // 2, "read_uncertainty_ns": m1 - m0}
                        try:
                            sock.sendall(json.dumps(echo).encode() + b'\n')
                        except OSError:
                            break
                elif t == 'resume':
                    self.resume = int(obj.get('seq', 0))
                    self._ack(self.resume)          # 이미 가진 번호까지는 저장된 것
                    self.resume_ev.set()
                elif t == 'ack':
                    self._ack(int(obj.get('seq', 0)))
        if self.sock is sock:               # 10-30: 이미 버린 옛 연결의 읽기 스레드가 새 연결을 '끊김' 으로 만들지 않게
            self.dead = True                # 수집기가 닫았거나 오류 — 전송 스레드가 보고 재연결
        try:
            sock.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass

    def _ack(self, seq):
        if seq > self.acked:
            self.acked = seq
            self.ack_t = time.monotonic()
            if self.down:                   # 10-30: 선언 뒤 ack 가 다시 전진 = 수집기가 돌아옴
                self.down = False
                print(f'[measurer] 수집 재개 — 끊김 선언 뒤 {time.monotonic() - self.down_t:.0f}초 만에 저장 확인이 다시 전진함 '
                      f'({seq}번). 밀린 것은 스풀에서 보내 채움', flush=True)

    # ── 10-30: ack 정체 · 종료 마감 ─────────────────────────────────────
    def check_ack(self, connected):
        """확인 못 받은 레코드가 있는데 ack 가 멈춰 있으면:
             ack_stall_sec 넘음 (연결 중)  → ConnectionError — 끊고 다시 붙음
             giveup_sec 넘음              → '수집 끊김' 선언 · 알림 (한 번). 측정 · 재연결은 계속"""
        now = time.monotonic()
        if self.spool.last <= self.acked:   # 밀린 게 없으면 기다리는 중이 아님
            self.ack_t = now
            return
        idle = now - self.ack_t
        if self.giveup_sec > 0 and idle > self.giveup_sec and not self.down:
            self.down = True; self.down_t = now
            why = f'ack 가 {idle:.0f}초 동안 {self.acked}번에서 전진하지 않음 (giveup {self.giveup_sec:g}초)'
            if not self.gave_up:
                self.gave_up_why = why
            self.gave_up = True
            print(f'[measurer] ✗ 수집 끊김 선언: {why} — 측정은 계속하고 {self.acked + 1}번부터는 스풀 {self.spool.path} 에 씀. '
                  f'재연결은 {self.reconnect_sec:g}초마다 계속 — 수집기가 돌아오면 밀린 것을 채움', flush=True)
        if connected and self.sent > self.acked and idle > self.ack_stall_sec:
            raise ConnectionError(f'ack 가 {idle:.0f}초 동안 {self.acked}번에서 멈춤 — 연결이 죽은 것으로 봄')

    # ── 연결 하나 ──────────────────────────────────────────────────────
    def connect_once(self):
        sock = socket.create_connection((self.host, self.port), timeout=1.0)
        sock.settimeout(self.send_timeout_sec)   # 10-30: 보내기가 이 시간 넘게 막히면 socket.timeout → 재연결
        self.sock = sock
        self.dead = False
        self.resume = None; self.resume_ev.clear()
        threading.Thread(target=self.reader, args=(sock,), daemon=True).start()
        with self.send_lock:
            sock.sendall(json.dumps(self.env, ensure_ascii=False).encode() + b'\n')   # 봉투 먼저, 연결마다
        self.connects += 1
        # 수집기가 시계 핸드셰이크(time_probe)를 마친 뒤 "몇 번까지 갖고 있다" 고 알려준다.
        # 그때까지 레코드를 보내지 않아야 time_echo 가 밀린 레코드 뒤에 줄을 서지 않는다 (10-20 실측).
        # 옛 수집기(스텁 v9)는 안 알려주므로 10초 뒤 처음부터
        got = self.resume_ev.wait(10.0)
        # 10-30: resume 이 안 오면 **확인받은 번호 다음부터** (예전: 1번부터). 겹치는 번호는 수집기가 중복으로 버림.
        #   '보낸 다음 번호' 부터 보내면 안 됨 — 보냈지만 수집기가 디스크에 내리기 전에 죽은 구간이 빠짐 (10-26 실측 53,741건)
        start = (self.resume or 0) + 1 if got else self.acked + 1
        print(f'[measurer] 수집기 연결 ({self.connects}번째) — '
              + (f'수집기가 {self.resume}번까지 보유 → {start}번부터 전송' if got
                 else f'resume 응답 없음 → 확인받은 {self.acked}번 다음({start}번)부터 전송'), flush=True)
        self.ack_t = time.monotonic()       # 새 연결 — ack 를 기다리는 시간은 여기부터
        return start

    def pump(self, nxt):
        """연결이 살아 있는 동안 스풀을 따라가며 보낸다. 끊기면 예외."""
        while not self.stop.is_set():
            if self.dead:
                raise ConnectionError('수집기 연결 끊김')
            self.check_ack(True)
            data, after = self.spool.read_from(nxt)
            if data:
                with self.send_lock:
                    self.sock.sendall(data)
                self.sent = after - 1
                nxt = after
                continue
            with self.spool.cv:
                if self.spool.done and nxt > self.spool.last:
                    return nxt
                self.spool.cv.wait(0.2)
        return nxt

    def run(self):
        while not self.stop.is_set():
            try:
                nxt = self.connect_once()
                self.pump(nxt)
                # 다 보냈다(측정 끝) — ack 를 기다리며 연결 유지. 그사이 끊기면 다시 붙어 남은 것을 보낸다
                while not self.stop.is_set():
                    if self.dead:
                        raise ConnectionError('수집기 연결 끊김')
                    self.check_ack(True)
                    time.sleep(0.1)
            except OSError as e:
                if self.sock is not None:
                    print(f'[measurer] 수집기 연결 끊김/실패 ({e}) — '
                          f'{self.reconnect_sec:g}초 뒤 재시도. 그동안 레코드는 스풀에만', flush=True)
                old, self.sock = self.sock, None    # 먼저 떼어 놓고 닫음 — 옛 읽기 스레드는 위 조건으로 무시됨
                try:
                    if old:
                        old.shutdown(socket.SHUT_RDWR)   # 읽기 스레드를 깨워 끝냄
                        old.close()
                except OSError:
                    pass
                # 끊긴 동안에도 종료 마감은 센다 (10-30)
                end = time.monotonic() + self.reconnect_sec
                while not self.stop.is_set() and time.monotonic() < end:
                    self.check_ack(False)        # 끊긴 동안에도 수집 끊김 선언은 셈
                    self.stop.wait(0.2)

    def close(self, linger):
        """측정 종료 후 — 수집기가 마지막 seq 까지 ack 할 때까지 기다린다.
           10-30: linger 는 **ack 가 멈춘 뒤** 기다리는 시간 — ack 가 전진하면 마감을 미룸 (따라잡는 중에 끊지 않게).
           수집 끊김 선언 상태(down)면 기다리지 않음 — 측정이 끝난 지금도 수집기가 없음."""
        seen = self.acked; deadline = time.monotonic() + linger
        while not self.down and time.monotonic() < deadline and self.acked < self.spool.last:
            if self.acked > seen:
                seen = self.acked; deadline = time.monotonic() + linger
            time.sleep(0.1)
        self.stop.set()
        try:
            if self.sock: self.sock.shutdown(socket.SHUT_RDWR); self.sock.close()
        except OSError:
            pass
        return self.acked
