"""Exercise runtime settings, command observation and client controls."""
import argparse
from concurrent.futures import ThreadPoolExecutor
import os
from pathlib import Path
import socket
import tempfile
import time

import redis
from verify_network import port, process, wait_for
from verify_tracking import Wire


def verify_pipeline(port, control):
    wire = Wire(port)
    try:
        start = control.info("replication")
        wire.sock.sendall(b"SET batch 0\r\n" + b"INCR batch\r\n" * 80
                          + b"GET batch\r\nSELECT 5\r\nGET batch\r\nMULTI\r\n"
                          + b"SET batch other\r\nGET batch\r\nEXEC\r\nSELECT 0\r\nGET batch\r\n")
        assert wire.reply() == b"+OK"
        assert [wire.reply() for _ in range(80)] == list(range(1, 81))
        assert [wire.reply() for _ in range(9)] == [
            b"80", b"+OK", None, b"+OK", b"+QUEUED", b"+QUEUED",
            [b"+OK", b"other"], b"+OK", b"80",
        ]
        assert wire.call("RVREPLREV") == [start["master_replid"].encode(), start["master_repl_offset"] + 82]
        get = b"*2\r\n$3\r\nGET\r\n$5\r\nbatch\r\n"
        put = b"*3\r\n$3\r\nSET\r\n$5\r\nbatch\r\n$2\r\n81\r\n"
        wire.sock.sendall(get * 131 + put[:-1])
        assert [wire.reply() for _ in range(131)] == [b"80"] * 131
        wire.sock.sendall(put[-1:] + get * 33 + b"MULTI\r\n" + get + b"EXEC\r\n" + get)
        assert wire.reply() == b"+OK"
        assert [wire.reply() for _ in range(33)] == [b"81"] * 33
        assert [wire.reply() for _ in range(4)] == [b"+OK", b"+QUEUED", [b"81"], b"81"]
        control.set("batch", "80")
        wire.sock.sendall(b"GET batch\r\nGET bat")
        assert wire.reply() == b"80"
        wire.sock.sendall(b"ch\r\nQUIT\r\nSET batch discarded\r\n")
        assert wire.reply() == b"80" and wire.reply() == b"+OK"
        assert wire.stream.read(1) == b""
        value = bytes(range(256)) * 260
        control.set("large:batch", value)
        with control.pipeline(transaction=False) as mixed:
            mixed.get("batch").get("large:batch").mget("large:batch", "batch").get("batch")
            assert mixed.execute() == [b"80", value, [value, b"80"], b"80"]
    finally:
        wire.close()


def verify(executable):
    rp, np = port(), port()
    while rp == np:
        np = port()
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        env = dict(os.environ, RIVET_REDIS_BIND=f"127.0.0.1:{rp}", RIVET_NATIVE_BIND=f"127.0.0.1:{np}",
                   RIVET_CONFIG=str(root / "server.conf"), RIVET_SNAPSHOT=str(root / "state.rvt"))
        with process(executable, [], env, root / "first.log") as child:
            control = redis.Redis(port=rp, protocol=3, socket_timeout=4)
            wait_for(control.ping, [child])
            info = control.info("server")
            assert info["server_name"] == "rivet" and info["redis_version"] == "8.0.0"
            assert info["rivet_version"] and info["rivet_version"] != info["redis_version"]
            verify_pipeline(rp, control)
            assert control.get("batch") == b"80"
            control.config_resetstat()
            control.set("histogram", "sample")
            control.get("histogram")
            hist = control.execute_command("LATENCY", "HISTOGRAM", "set", "get")
            assert hist[b"set"][b"calls"] == hist[b"get"][b"calls"] == 1
            assert list(hist[b"get"][b"histogram_usec"].values())[-1] == 1
            stats = control.info("commandstats")
            assert stats["cmdstat_get"]["calls"] == 1
            assert control.client_setname("observer")
            details = control.client_info()
            assert details["name"] == "observer" and details["lib-name"] == "redis-py"
            assert str(details["resp"]) == "3" and details["cmd"] == "client|info"
            assert [int(row["id"]) for row in control.client_list(client_id=[details["id"]])] == [details["id"]]
            assert control.config_set("save", "") and control.save()
            assert control.config_set("save", "1 2 60 1")
            control.set("first", "change")
            time.sleep(1.2)
            assert control.info("persistence")["rdb_changes_since_last_save"] == 1
            control.set("second", "change")
            wait_for(lambda: control.info("persistence")["rdb_changes_since_last_save"] == 0, [child])
            assert control.config_set("slowlog-log-slower-than", 0)
            assert control.config_set("slowlog-max-len", 4)
            control.set("watched", "x")
            assert any(e["command"] == b"SET watched x" for e in control.slowlog_get())
            control.execute_command("sEt", "mixed", "case")
            assert any(e["command"] == b"sEt mixed case" for e in control.slowlog_get())
            control.execute_command("aCl", "GETUSER", "default")
            assert any(e["command"] == b"aCl GETUSER (redacted)" for e in control.slowlog_get())
            assert control.slowlog_len() <= 4
            assert control.config_rewrite()
            with socket.create_connection(("127.0.0.1", rp), timeout=2) as monitor:
                f = monitor.makefile("rb")
                monitor.sendall(b"MONITOR\r\n")
                assert f.readline() == b"+OK\r\n"
                control.set(b"sample", b"a\x00b")
                assert b'"sample" "a\\x00b"' in f.readline()
                control.eval("return redis.call('gEt',KEYS[1])", 1, "mixed")
                assert b'"EVAL"' in f.readline()
                assert b'lua] "gEt" "mixed"' in f.readline()
                f.close()
            with ThreadPoolExecutor(1) as pool:
                writer = redis.Redis(port=rp, protocol=2, socket_timeout=4)
                assert writer.ping()
                assert control.execute_command("CLIENT", "PAUSE", 2000, "WRITE")
                assert control.execute_command("CLIENT", "PAUSE", 1, "WRITE")
                assert writer.execute_command("SELECT", 0)
                with writer.pipeline() as reads:
                    assert reads.ping().get("during-pause").execute() == [True, None]
                assert writer.eval("#!lua flags=no-writes\nreturn 9", 0) == 9
                pending = pool.submit(writer.set, "during-pause", 1)
                assert control.get("during-pause") is None
                time.sleep(0.05)
                assert not pending.done()
                assert control.execute_command("CLIENT", "UNPAUSE")
                assert pending.result(2)
            with socket.create_connection(("127.0.0.1", rp), timeout=2) as victim:
                victim.sendall(b"CLIENT ID\r\n")
                with victim.makefile("rb") as f:
                    cid = int(f.readline()[1:])
                    assert control.execute_command("CLIENT", "KILL", "ID", cid) == 1
                    assert f.readline() == b""
            assert control.flushall()
            assert not control.exists("watched", "during-pause")
        settings = root / "server.conf"
        saved = settings.read_text()
        assert "save 1 2 60 1" in saved
        settings.write_text(saved.replace("save 1 2 60 1", 'save 3 4\nsave ""\nsave 1 2\nsave 60 1'))
        with process(executable, [], env, root / "second.log") as child:
            control = redis.Redis(port=rp, protocol=3)
            wait_for(control.ping, [child])
            assert control.config_get("slowlog-max-len") == {"slowlog-max-len": "4"}
            assert control.config_get("save") == {"save": "1 2 60 1"}
    print("Runtime config rewrite and restart, SLOWLOG, MONITOR, CLIENT PAUSE, UNPAUSE, KILL and FLUSHALL passed")


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--server", required=True, type=Path)
    verify(p.parse_args().server.resolve())
