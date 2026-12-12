"""Run independent stock clients on distinct Linux CPUs with one start gate."""

from contextlib import ExitStack
import os
import selectors
import signal
import tempfile
import time


def child(cmd, cpu, seed, output, errors, gate, ready):
    try:
        os.close(gate[1])
        os.close(ready[0])
        os.dup2(output.fileno(), 1)
        os.dup2(errors.fileno(), 2)
        os.sched_setaffinity(0, {cpu})
        os.write(ready[1], b"r")
        os.close(ready[1])
        if os.read(gate[0], 1):
            os._exit(124)
        os.close(gate[0])
        os.execv(cmd[0], [*cmd, "--seed", str(seed)])
    except BaseException:
        os._exit(125)


def run_clients(cmd, cpus, first_seed, timeout=180):
    children = {}
    results = {}
    with ExitStack() as stack:
        poller = stack.enter_context(selectors.DefaultSelector())
        gate = os.pipe()
        ready = os.pipe()
        open_pipes = set(gate + ready)

        def close(fd):
            open_pipes.remove(fd)
            os.close(fd)

        try:
            for i, cpu in enumerate(cpus):
                stream = stack.enter_context(tempfile.TemporaryFile())
                errors = stack.enter_context(tempfile.TemporaryFile())
                seed = first_seed + i
                pid = os.fork()
                if pid == 0:
                    child(cmd, cpu, seed, stream, errors, gate, ready)
                children[pid] = (cpu, seed, stream, errors)
                fd = os.pidfd_open(pid)
                stack.callback(os.close, fd)
                poller.register(fd, selectors.EVENT_READ, pid)
            close(gate[0])
            close(ready[1])
            with selectors.DefaultSelector() as startup:
                startup.register(ready[0], selectors.EVENT_READ)
                pending = len(cpus)
                while pending:
                    if not startup.select(10) or not (acks := os.read(ready[0], pending)):
                        raise RuntimeError("A stock client failed to reach the start barrier")
                    pending -= len(acks)
            close(ready[0])
            start = time.monotonic_ns()
            close(gate[1])
            deadline = start + timeout * 1_000_000_000
            while children:
                events = poller.select(max(0, deadline - time.monotonic_ns()) / 1e9)
                if not events:
                    raise TimeoutError("Stock client process timed out")
                end = time.monotonic_ns()
                for event, _ in events:
                    pid = event.data
                    poller.unregister(event.fd)
                    _, status, usage = os.wait4(pid, 0)
                    cpu, seed, stream, errors = children.pop(pid)
                    stream.seek(0)
                    stdout = stream.read().decode()
                    errors.seek(0)
                    stderr = errors.read().decode()
                    if status:
                        raise RuntimeError(f"Client on CPU {cpu} exited with status {status}: {stderr}{stdout}")
                    results[cpu] = dict(cpu=cpu, seed=seed, wall_ns=end - start, stdout=stdout,
                                        user_s=usage.ru_utime, system_s=usage.ru_stime,
                                        voluntary_switches=usage.ru_nvcsw, involuntary_switches=usage.ru_nivcsw)
                    if stderr:
                        results[cpu]["stderr"] = stderr
            return [results[cpu] for cpu in cpus], end - start
        finally:
            for pid in children:
                try:
                    os.kill(pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass
                os.waitpid(pid, 0)
            for fd in open_pipes:
                os.close(fd)
