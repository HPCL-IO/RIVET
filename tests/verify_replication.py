"""Verify replication cuts, revision catch-up, interruption, cascade, and durable acknowledgements."""
import argparse
import json
from contextlib import ExitStack, contextmanager
import os
from pathlib import Path
import secrets
import select
import socket
import socketserver
import tempfile
import threading
import time

import redis
from verify_network import port, process, wait_for, wait_for_port
from verify_tls import generate


@contextmanager
def relay(upstream):
    enabled = threading.Event()
    enabled.set()
    class Forward(socketserver.BaseRequestHandler):
        def handle(self):
            if not enabled.is_set():
                return
            try:
                with socket.create_connection(("127.0.0.1", upstream), timeout=4) as server:
                    while enabled.is_set():
                        ready, _, _ = select.select([server, self.request], [], [], 0.05)
                        for reader in ready:
                            data = reader.recv(65536)
                            if not data:
                                return
                            (self.request if reader is server else server).sendall(data)
            except OSError:
                return
    class Listener(socketserver.ThreadingTCPServer):
        daemon_threads = True
    with Listener(("127.0.0.1", 0), Forward) as listener:
        thread = threading.Thread(target=listener.serve_forever, daemon=True)
        thread.start()
        try:
            yield listener.server_address[1], enabled
        finally:
            enabled.clear()
            listener.shutdown()
            thread.join()


def verify(server, root):
    used = set()
    def allocate():
        n = port()
        while n in used:
            n = port()
        used.add(n)
        return n

    secret = secrets.token_hex(12)
    def node(stack, name, primary=None, journal=True, encrypt=False):
        listen = allocate()
        env = dict(os.environ, RIVET_REDIS_BIND=f"127.0.0.1:{listen}", RIVET_NATIVE_BIND=f"127.0.0.1:{allocate()}",
                   RIVET_PASSWORD=secret, RIVET_RING_CAPACITY="16")
        if name == "replica":
            (root / "namespace.acl").write_text(f"user default off\nuser app on >{secret} ~* &* +@all\n", encoding="ascii")
            manifest = root / "namespaces.json"
            manifest.write_text(json.dumps({"tenants": [dict(name="local", directory="namespace",
                acl_file="namespace.acl", memory_bytes=1024*1024, ops_per_second=1000, max_connections=4)]}), encoding="ascii")
            env["RIVET_TENANTS_FILE"] = str(manifest)
        if primary:
            env["RIVET_REPLICAOF"] = f"127.0.0.1:{primary}"
        if journal:
            env.update(RIVET_JOURNAL=str(root / f"{name}.journal"), RIVET_FSYNC="everysec")
        if encrypt:
            key = root / f"{name}.key"
            key.write_bytes(secrets.token_bytes(32))
            env["RIVET_STORAGE_KEY_FILE"] = str(key)
        child = stack.enter_context(process(server, [], env, root / f"{name}.log"))
        wait_for_port(listen, [child])
        client = stack.enter_context(redis.Redis(port=listen, password=secret, protocol=2, single_connection_client=True, socket_timeout=15))
        wait_for(client.ping, [child])
        return listen, client, child

    def info(c):
        return c.info("replication")

    with ExitStack() as stack:
        primary_port, p, _ = node(stack, "primary", encrypt=True)
        limited = secrets.token_hex(12)
        p.execute_command("ACL", "SETUSER", "scoped", "on", ">" + limited, "~scope:*", "+rvrepl", "+replicaof", "+wait", "+rvreplrev")
        with redis.Redis(port=primary_port, username="scoped", password=limited, protocol=2) as restricted:
            for request in (("RVREPL", "PULL", "node", 6381, "?", 0, -1), ("REPLICAOF", "NO", "ONE")):
                try:
                    restricted.execute_command(*request)
                except redis.exceptions.NoPermissionError:
                    pass
                else:
                    raise AssertionError("scoped principal could control global replication")
            assert restricted.wait(0, 100) == 0
        initial = p.execute_command("RVREV")
        with p.pipeline() as tx:
            tx.set("twice", "first").set("twice", "second").delete("twice").execute()
        beginning = p.execute_command("RVCHANGES", *initial, 3)
        assert [row[1:] for row in beginning] == [[b"twice", b"first"], [b"twice", b"second"], [b"twice", None]]
        p.set("persistent", b"\xff\x00")
        large = secrets.token_bytes(1024 * 1024)
        p.set("large", large)
        deadline = int(time.time()*1000) + 300000
        p.pexpireat("large", deadline)
        p.select(3)
        third = p.execute_command("RVREV")
        p.hset("hash", mapping={"a": "one", "b": "two"})
        p.execute_command("HPEXPIREAT", "hash", deadline, "FIELDS", 1, "a")
        p.select(0)
        p.xadd("stream", {"f": "v"}, id="1-1")
        p.execute_command("JSON.SET", "document", "$", '{"version":1,"tags":["ready"]}')
        p.function_load("#!lua name=readlib\nredis.register_function{function_name='lookup',callback=function(k,a) return redis.call('GET',k[1]) end,flags={'no-writes'}}")
        proxy, enabled = stack.enter_context(relay(primary_port))
        replica_port, r, _ = node(stack, "replica", proxy, encrypt=True)
        with redis.Redis(port=replica_port, username="local/app", password=secret, protocol=2) as scoped:
            assert scoped.set("tenant-only", "kept locally")
            for op in (("RVREPL", "PULL", "node", 6381, "?", 0, -1), ("SLAVEOF", "NO", "ONE")):
                try:
                    scoped.execute_command(*op)
                except redis.exceptions.NoPermissionError:
                    pass
                else:
                    raise AssertionError("tenant could control replication")
            assert r.get("tenant-only") is None
        tail_port, tail, _ = node(stack, "cascade", replica_port, journal=False)
        wait_for(lambda: info(p)["connected_slaves"] == 1 and info(r)["connected_slaves"] == 1, seconds=30)
        for db in (r, tail):
            assert db.execute_command("RVCHANGES", *initial, 3) == beginning
        assert r.get("persistent") == tail.get("persistent") == b"\xff\x00"
        assert r.get("large") == large and r.pexpiretime("large") == deadline
        assert r.xrange("stream") == p.xrange("stream")
        assert r.execute_command("JSON.GET", "document", "$.version") == b"[1]"
        assert r.execute_command("FCALL_RO", "lookup", 1, "persistent") == b"\xff\x00"
        assert r.fcall("lookup", 1, "persistent") == b"\xff\x00"
        assert r.eval("#!lua flags=no-writes\nreturn redis.call('get',KEYS[1])", 1, "persistent") == b"\xff\x00"

        r.select(3)
        assert r.execute_command("RVCHANGES", *third, 1)[0][1] == b"hash"
        assert r.hgetall("hash") == {b"a": b"one", b"b": b"two"}
        assert r.execute_command("HPEXPIRETIME", "hash", "FIELDS", 1, "a") == [deadline]
        r.select(0)
        for c in (r, tail):
            try:
                c.set("forbidden", "v")
            except redis.ReadOnlyError:
                pass
            else:
                raise AssertionError("replica accepted a client write")
        first = info(r)["rivet_full_syncs"]
        enabled.clear()
        wait_for(lambda: info(p)["connected_slaves"] == 0 and info(r)["master_link_status"] == "down")
        p.mset({"left": "next", "right": "next"})
        epoch, revision = p.execute_command("RVREPLREV")
        assert r.execute_command("RVWAITREV", epoch, revision, 55) == 0
        assert p.wait(1, 60) == 0
        enabled.set()
        assert r.execute_command("RVWAITREV", epoch, revision, 7000) == 1
        assert tail.execute_command("RVWAITREV", epoch, revision, 7000) == 1
        assert r.mget("left", "right") == [b"next", b"next"]
        assert p.wait(1, 5000) == 1
        assert p.execute_command("WAITAOF", 1, 1, 6000) == [1, 1]
        assert info(r)["rivet_full_syncs"] == first
        wait_for(lambda: info(r)["rivet_partial_syncs"] >= 1)
        assert r.execute_command("WAITAOF", 1, 1, 100) == [1, 0]
        p.set("large", large[::-1])
        p.execute_command("JSON.NUMINCRBY", "document", "$.version", 2)
        p.delete("persistent")
        private_start = p.execute_command("RVREV")
        p.eval("redis.set_repl(redis.REPL_AOF); redis.call('SET','only-log','local'); redis.set_repl(redis.REPL_REPLICA); return redis.call('SET','replicated','yes')", 0)
        wait_for(lambda: tail.get("replicated") == b"yes", seconds=15)
        for receiver in (r, tail):
            try:
                receiver.execute_command("RVCHANGES", *private_start, 10)
            except redis.ResponseError as error:
                assert "LAGGED" in str(error)
            else:
                raise AssertionError("replica accepted an interval containing private data")
            assert receiver.execute_command("RVCHANGES", private_start[0], private_start[1]+1, 10)[0][1:] == [b"replicated", b"yes"]
        assert r.get("only-log") is None and p.get("only-log") == b"local"
        assert not tail.exists("persistent")
        assert tail.get("large") == large[::-1]
        assert tail.execute_command("JSON.GET", "document", "$.version") == b"[3]"
        enabled.clear()
        wait_for(lambda: info(r)["master_link_status"] == "down")
        with p.pipeline(transaction=False) as pipeline:
            for _ in range(8205):
                pipeline.incr("history")
            pipeline.execute()
        epoch, revision = p.execute_command("RVREPLREV")
        enabled.set()
        assert tail.execute_command("RVWAITREV", epoch, revision, 20000) == 1
        assert r.get("history") == tail.get("history") == b"8205"
        assert info(r)["rivet_full_syncs"] == first + 1
        assert p.role()[0] == b"master" and r.role()[0] == b"slave"
        per_db = p.execute_command("RVREV")
        start = p.execute_command("RVREPL", "JOURNAL")
        with p.pipeline() as transaction:
            transaction.set("handover", "common")
            transaction.pexpireat("handover", deadline)
            transaction.set("order", "committed")
            transaction.execute()
        db_cut = p.execute_command("RVREV")
        db_rows = p.execute_command("RVCHANGES", *per_db, 16)
        old_history, fork = p.execute_command("RVREPLREV")
        assert fork == start[1] + 1
        assert tail.execute_command("RVWAITREV", old_history, fork, 5000) == 1
        common = p.execute_command("RVREPL", "JOURNAL", *start)
        assert common[:2] == [old_history, fork] and common[2][:2] == [old_history, fork]
        assert sorted(common[2][2]) == [[0, b"handover", b"string", b"common", deadline],
                                        [0, b"order", b"string", b"committed", None]]
        enabled.clear()
        wait_for(lambda: info(r)["master_link_status"] == "down")
        p.set("orphaned", "old primary only")
        orphan = p.execute_command("RVREPLREV")
        db_orphan = p.execute_command("RVREV")
        full_copies = info(tail)["rivet_full_syncs"]
        assert r.execute_command("REPLICAOF", "NO", "ONE")
        wait_for(lambda: info(p)["connected_slaves"] == 0)
        r.set("promoted", "yes")
        wait_for(lambda: tail.get("promoted") == b"yes")
        now = r.execute_command("RVREPLREV")
        assert now[0] != old_history and now[1] == orphan[1] == fork + 1
        assert r.get("orphaned") is None
        assert r.execute_command("RVWAITREV", old_history, fork, 100) == 1
        for node in (r, tail):
            assert node.execute_command("RVCHANGES", *per_db, 16) == db_rows
            assert node.execute_command("RVCHANGES", *per_db, 16, "MATCH", "unmatched:*") == [db_cut[1], []]
            try:
                node.execute_command("RVCHANGES", *db_cut, 16)
            except redis.ResponseError as e:
                handoff, epoch_after, cursor_after = str(e).split()
                assert handoff == "HISTORY" and int(cursor_after) == db_cut[1]
            else:
                raise AssertionError("missing database handoff")
            assert node.execute_command("RVCHANGES", epoch_after, cursor_after, 16) == [[db_orphan[1], b"promoted", b"yes"]]
            try:
                node.execute_command("RVCHANGES", *db_orphan, 16)
            except redis.ResponseError as e:
                assert "LAGGED" in str(e)
            else:
                raise AssertionError("accepted divergent database cursor")
            carried = node.execute_command("RVREPL", "JOURNAL", *start)
            assert carried == [now[0], fork, common[2]]
            fresh = node.execute_command("RVREPL", "JOURNAL", *carried[:2])
            assert fresh == [now[0], now[1], [now[0], now[1], [[0,b"promoted",b"string",b"yes",None]]]]
            assert node.execute_command("RVREPL", "JOURNAL", *fresh[:2]) == [*now,None]
            for req in (("RVREPL","JOURNAL",*orphan),("RVWAITREV",*orphan,50)):
                try:
                    node.execute_command(*req)
                except redis.ResponseError as e:
                    assert "divergent" in str(e) or "history changed" in str(e)
                else:
                    raise AssertionError("replica accepted a cursor from the orphaned suffix")
        assert info(tail)["rivet_full_syncs"] == full_copies
        assert p.get("promoted") is None and info(r)["role"] == "master"
        assert tail_port != replica_port
    print("Replication full copy, interrupted catch-up, cascade, Lua propagation, WAIT, WAITAOF and promotion passed")


def verify_mtls(server, openssl, root):
    generate(openssl, root)
    ports = set()
    while len(ports) < 4:
        ports.add(port())
    primary, native, replica, follower_native = ports
    secret = secrets.token_hex(16)
    env = dict(os.environ, RIVET_REDIS_BIND=f"127.0.0.1:{primary}", RIVET_NATIVE_BIND=f"127.0.0.1:{native}",
               RIVET_TLS_CERT=str(root / "server-a.crt"), RIVET_TLS_KEY=str(root / "server-a.key"),
               RIVET_TLS_CLIENT_CA=str(root / "client-ca-a.crt"), RIVET_PASSWORD=secret)
    follow = dict(os.environ, RIVET_REDIS_BIND=f"127.0.0.1:{replica}", RIVET_NATIVE_BIND=f"127.0.0.1:{follower_native}",
                  RIVET_REPLICAOF=f"127.0.0.1:{primary}", RIVET_REPL_PASSWORD=secret,
                  RIVET_REPL_TLS_CA=str(root / "server-ca.crt"), RIVET_REPL_TLS_NAME="localhost",
                  RIVET_REPL_TLS_CERT=str(root / "client-a.crt"), RIVET_REPL_TLS_KEY=str(root / "client-a.key"))
    with ExitStack() as stack:
        child = stack.enter_context(process(server, [], env, root / "secure-primary.log"))
        p = stack.enter_context(redis.Redis(port=primary, password=secret, protocol=2, ssl=True,
                                            ssl_ca_certs=str(root / "server-ca.crt"), ssl_certfile=str(root / "client-a.crt"),
                                            ssl_keyfile=str(root / "client-a.key")))
        wait_for(p.ping, [child])
        child = stack.enter_context(process(server, [], follow, root / "secure-replica.log"))
        r = stack.enter_context(redis.Redis(port=replica, protocol=2))
        wait_for(lambda: r.info("replication")["master_link_status"] == "up", [child])
        p.set("over-mtls", "verified")
        assert p.wait(1, 5000) == 1 and r.get("over-mtls") == b"verified"
    print("Replication authenticated the primary and presented its own client certificate")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--server", type=Path, required=True)
    parser.add_argument("--openssl", help="also verify an mTLS link with temporary OpenSSL identities")
    args = parser.parse_args()
    with tempfile.TemporaryDirectory() as folder:
        verify(args.server.resolve(), Path(folder))
        if args.openssl:
            verify_mtls(args.server.resolve(), args.openssl, Path(folder))
