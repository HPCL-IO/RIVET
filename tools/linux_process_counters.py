"""Count Linux userspace instructions and cycles for every existing server thread."""

import ctypes
import fcntl
import os
import platform
import struct
from pathlib import Path


class ProcessCounters:
    def __init__(self, pid, cache_events=False):
        self.pid = pid
        self.configs = {"cycles": 0, "instructions": 1}
        if cache_events:
            self.configs.update(
                cache_references=2, cache_misses=3, branches=4, branch_misses=5
            )
        self.events = {}
        self.errors = {}
        self.before = {}

    def switches(self):
        totals = {"voluntary": 0, "involuntary": 0}
        fields = {
            "voluntary_ctxt_switches:": "voluntary",
            "nonvoluntary_ctxt_switches:": "involuntary",
        }
        for path in Path(f"/proc/{self.pid}/task").glob("*/status"):
            try:
                for line in path.read_text().splitlines():
                    key, _, value = line.partition("\t")
                    if key in fields:
                        totals[fields[key]] += int(value)
            except FileNotFoundError:
                continue
        return totals

    def __enter__(self):
        libc = ctypes.CDLL(None, use_errno=True)
        syscall = {"x86_64": 298, "aarch64": 241}.get(platform.machine())
        if syscall is not None:
            for task in Path(f"/proc/{self.pid}/task").iterdir():
                for name, config in self.configs.items():
                    attr = ctypes.create_string_buffer(128)
                    struct.pack_into("=IIQ", attr, 0, 0, 128, config)
                    struct.pack_into("=Q", attr, 32, 3)
                    struct.pack_into("=Q", attr, 40, 1 | 2 | 32 | 64)
                    fd = libc.syscall(
                        syscall, ctypes.byref(attr), int(task.name), -1, -1, 0
                    )
                    if fd < 0:
                        self.errors.setdefault(name, set()).add(
                            os.strerror(ctypes.get_errno())
                        )
                    else:
                        self.events.setdefault(name, []).append(fd)
        self.before = self.switches()
        for fds in self.events.values():
            for fd in fds:
                fcntl.ioctl(fd, 0x2400, 0)
        return self

    def __exit__(self, exc_type, exc_value, traceback):
        for fds in self.events.values():
            for fd in fds:
                fcntl.ioctl(fd, 0x2401, 0)
        after = self.switches()
        self.result = {
            "context_switches": {
                key: after[key] - count for key, count in self.before.items()
            },
            "hardware": {},
            "unavailable": {key: sorted(errors) for key, errors in self.errors.items()},
        }
        for name, fds in self.events.items():
            values = []
            for fd in fds:
                try:
                    value, enabled, running = struct.unpack("=3Q", os.read(fd, 24))
                finally:
                    os.close(fd)
                values.append(
                    {"count": value, "enabled_ns": enabled, "running_ns": running}
                )
            self.result["hardware"][name] = values
