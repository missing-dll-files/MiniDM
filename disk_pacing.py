"""Share an adaptive I/O budget among all transfers to a Windows volume."""

from collections import deque
import os
import struct
import threading
import time

MIB = 1 << 20
SAMPLE_INTERVAL = 0.75
START_RATE = 48 * MIB
MIN_RATE = 1 * MIB
MAX_RATE = 1024 * MIB
BUSY_MS = 8
RECOVERY_MS = 3
BURST = 2 * MIB

if os.name == "nt":
    import ctypes
    from ctypes import wintypes

    _kernel = ctypes.WinDLL("kernel32", use_last_error=True)
    _kernel.CreateFileW.argtypes = (wintypes.LPCWSTR, wintypes.DWORD, wintypes.DWORD,
                                   ctypes.c_void_p, wintypes.DWORD, wintypes.DWORD,
                                   wintypes.HANDLE)
    _kernel.CreateFileW.restype = wintypes.HANDLE
    _kernel.CloseHandle.argtypes = (wintypes.HANDLE,)
    _kernel.DeviceIoControl.argtypes = (wintypes.HANDLE, wintypes.DWORD,
                                        ctypes.c_void_p, wintypes.DWORD, ctypes.c_void_p,
                                        wintypes.DWORD, ctypes.POINTER(wintypes.DWORD),
                                        ctypes.c_void_p)
    _invalid_handle = ctypes.c_void_p(-1).value
    _disk_performance = 0x00070020
    _performance_fields = struct.Struct("<5q4I")


def _volume_sample(drive):
    if os.name != "nt" or len(drive) != 2 or drive[1] != ":":
        return None
    handle = _kernel.CreateFileW("\\\\.\\" + drive, 0, 7, None, 3, 0, None)
    if handle == _invalid_handle:
        return None
    try:
        buffer = ctypes.create_string_buffer(128)
        size = wintypes.DWORD()
        if not _kernel.DeviceIoControl(handle, _disk_performance, None, 0,
                                       buffer, len(buffer), ctypes.byref(size), None):
            return None
        if size.value < _performance_fields.size:
            return None
        _, _, read_time, write_time, _, reads, writes, queue, _ = (
            _performance_fields.unpack_from(buffer))
        return read_time, write_time, reads, writes, queue
    finally:
        _kernel.CloseHandle(handle)


class DiskPacer:
    def __init__(self, drive):
        self._drive = drive
        self._condition = threading.Condition()
        self._waiting = deque()
        self._previous = None
        self._sample_at = 0.0
        self._last_io = 0.0
        self._bytes = 0
        self._rate = START_RATE
        self._tokens = BURST
        self._refill_at = time.monotonic()
        self._busy = 0
        self._healthy = 0
        self._congested = False

    def _sample(self, now):
        elapsed = now - self._sample_at
        if elapsed < SAMPLE_INTERVAL:
            return
        # Rebaseline after a pause or an idle period, so old I/O doesn't
        # affect the next download.
        if elapsed > 4 * SAMPLE_INTERVAL:
            self._previous = None
            self._rate = START_RATE
            self._busy = self._healthy = 0
            self._congested = False
        sample = _volume_sample(self._drive)
        previous, self._previous = self._previous, sample
        self._sample_at = now
        offered_rate, self._bytes = self._bytes / elapsed, 0
        if sample is None:
            self._rate = min(self._rate, START_RATE)
            self._congested = False
            self._busy = self._healthy = 0
            return
        if previous is None:
            return

        read_time, write_time, reads, writes, queue = sample
        read_ops, write_ops = reads - previous[2], writes - previous[3]
        if read_ops < 0 or write_ops < 0:
            return
        read_ms = (read_time - previous[0]) / (10_000 * read_ops) if read_ops else 0
        write_ms = (write_time - previous[1]) / (10_000 * write_ops) if write_ops else 0
        latency = max(read_ms, write_ms)
        if queue >= 4 or latency >= BUSY_MS:
            self._busy += 1
            self._healthy = 0
            if self._busy >= 2:
                self._congested = True
                # Reduce actual recent traffic, even if we were far below
                # the cap because the server or network was slow.
                self._rate = max(MIN_RATE, min(self._rate, offered_rate or self._rate) * 0.55)
        else:
            self._busy = 0
            if queue <= 2 and latency <= RECOVERY_MS:
                self._healthy += 1
                if self._healthy >= 3:
                    self._congested = False
                    self._rate = min(MAX_RATE, self._rate * 1.45)
            else:
                self._healthy = 0

    def congested(self):
        with self._condition:
            now = time.monotonic()
            if now - self._last_io <= 4 * SAMPLE_INTERVAL:
                self._sample(now)
            return self._congested

    def allow(self, size, stop, interrupt=None):
        """Reserve budget immediately before I/O; blocked calls are interruptible."""
        ticket = object()
        with self._condition:
            self._waiting.append(ticket)
        try:
            return self._wait_for_budget(ticket, size, stop, interrupt)
        finally:
            with self._condition:
                self._waiting.remove(ticket)
                self._condition.notify_all()

    def _wait_for_budget(self, ticket, size, stop, interrupt):
        while not (stop.is_set() or (interrupt is not None and interrupt.is_set())):
            with self._condition:
                if self._waiting[0] is ticket:
                    now = time.monotonic()
                    self._tokens = min(BURST, self._tokens + (now - self._refill_at) * self._rate)
                    self._refill_at = now
                    self._last_io = now
                    self._sample(now)
                    if self._tokens >= size:
                        self._tokens -= size
                        self._bytes += size
                        return True
                    wait = (size - self._tokens) / self._rate
                else:
                    wait = 0.1
                self._condition.wait(min(wait, 0.1))
        return False


_lock = threading.Lock()
_volumes = {}


def for_path(path):
    drive = os.path.splitdrive(os.path.abspath(path))[0].upper()
    with _lock:
        if drive not in _volumes:
            _volumes[drive] = DiskPacer(drive)
        return _volumes[drive]
