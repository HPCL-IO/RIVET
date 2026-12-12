"""Verify live database and byte-key grants through RVT/2 on both server implementations."""

import argparse
from contextlib import ExitStack
import json
import os
from pathlib import Path
import struct
import tempfile

import redis

from verify_native_topology import Client, auth, batch, item, service
from verify_network import port, process, wait_for
from verify_rvt2 import GLOBAL, add, dot, put


KEY = b"\x00\xffpublic"
RULES = """rivet-access 1
grant app 0 read,write prefix-hex:00ff
grant app 0 write key:blind
grant app 0 add key:number
grant app 0 dot key:vector
grant app 0 delete key:removed
grant app 3 select *
grant app 3 read key:entered
grant next 3 read key:entered
grant default * read,write,delete,dot,add,select *
"""
ACCOUNTS = """user default off
user admin on >admin-pass ~* &* +@all
user app on >app-pass -@all
user next on >next-pass -@all
user unlisted on >unlisted-pass ~* &* +@all
"""


def replace(path, text):
    temp = path.with_name(path.name + ".new")
    temp.write_text(text, encoding="ascii")
    os.replace(temp, path)


def connect(stack, endpoint, name, password):
    client = stack.enter_context(Client(endpoint))
    assert client.request(auth(0, password, name))[1] == []
    return client


def call(client, database, *ops, epoch=b""):
    return client.request(batch(15, database, *ops, epoch=epoch))


def denied(response, index=GLOBAL):
    assert response == (b"", (index, 6)), response


def reload_policy(client, path, user):
    read = item(1, KEY)
    grant = f"rivet-access 1\ngrant {user} 0 read key-hex:{KEY.hex()}\n"
    def available():
        return call(client, 0, read)[1] == [(saved, 1, b"safe")]
    def blocked():
        return call(client, 0, read) == (b"", (GLOBAL, 6))

    _, [(saved, tag, value)] = call(client, 0, read)
    assert saved and (tag, value) == (1, b"safe")
    replace(path, grant + "unknown directive\n")
    wait_for(blocked)
    denied(call(client, 0, put(KEY, b"invalid-reload")))
    replace(path, grant)
    wait_for(available)
    denied(call(client, 0, put(KEY, b"read-only")), 0)
    path.unlink()
    wait_for(blocked)
    replace(path, grant)
    wait_for(available)


def full(server, folder, explicit):
    rp, np = port(), port()
    while rp == np:
        np = port()
    acl = folder / "users.acl"
    policy = folder / "access"
    env = {k: v for k, v in os.environ.items() if not k.startswith(("RIVET_", "OTEL_"))}
    env.update(RIVET_REDIS_BIND=f"127.0.0.1:{rp}", RIVET_NATIVE_BIND=f"127.0.0.1:{np}", RIVET_ACL_FILE=str(acl))
    replace(acl, ACCOUNTS)
    if explicit:
        replace(policy, RULES)
        tenant_file = folder / "tenant-access"
        replace(tenant_file, "rivet-access 1\ngrant app 0 read,write prefix:tenant:\n")
        replace(folder / "tenant.acl", "user default off\nuser app on >local-secret -@all\n")
        manifest = folder / "tenants.json"
        replace(manifest, json.dumps({"tenants": [
            dict(name="tenant", directory="tenant-data", acl_file="tenant.acl", native_access_file=tenant_file.name,
                 memory_bytes=1048576, ops_per_second=2000, max_connections=8)
        ]}))
        env.update(RIVET_NATIVE_ACCESS_FILE=str(policy), RIVET_TENANTS_FILE=str(manifest))
    with ExitStack() as stack:
        proc = stack.enter_context(process(server, [], env, folder / "full.log"))
        admin = stack.enter_context(redis.Redis(port=rp, username="admin", password="admin-pass", protocol=2))
        wait_for(admin.ping, [proc])
        app = connect(stack, np, b"app", b"app-pass")
        if not explicit:
            projected(admin, acl, app)
            return
        with Client(np) as anon:
            assert call(anon, 0, item(1, KEY)) == (b"", (GLOBAL, 10))
        extra = connect(stack, np, b"unlisted", b"unlisted-pass")
        denied(call(extra, 0))
        tenant = connect(stack, np, b"tenant/app", b"local-secret")
        assert call(tenant, 0, put(b"tenant:x", b"local"))[1][0][1] == 2
        denied(call(tenant, 0, put(KEY, b"outside")), 0)
        denied(call(app, 0, item(1, b"tenant:x")), 0)
        with Client(np) as wrong:
            assert wrong.request(auth(8, b"app-pass", b"tenant/app")) == (b"", (GLOBAL, 10))
        for key, val in [(b"number", b"4"), (b"vector", struct.pack("<2f", 3, 5)), (b"removed", b"v")]:
            assert admin.set(key, val)
        epoch, rows = call(app, 0, put(KEY, b"safe"), item(1, KEY))
        rev = rows[0][0]
        assert epoch and rows[1] == (rev, 1, b"safe")
        assert call(app, 0, put(KEY, b"safe", rev), epoch=epoch)[1][0][1] == 2
        denied(call(app, 0, put(KEY, b"staged"), put(b"blind", b"probe", 0), epoch=epoch), 1)
        assert admin.mget(KEY, b"blind") == [b"safe", None]
        assert call(app, 0, put(b"blind", b"hidden"))[1][0][1] == 2
        denied(call(app, 0, item(1, b"blind")), 0)
        assert call(app, 0, add(b"number", 2))[1][0][1:] == (4, 6)
        denied(call(app, 0, item(1, b"number")), 0)
        assert call(app, 0, dot(b"vector", [2., 1.]))[1][0][1:] == (5, 11.)
        denied(call(app, 0, item(1, b"vector")), 0)
        denied(call(app, 0, item(3, b"removed", expected=0), epoch=epoch), 0)
        assert call(app, 0, item(3, b"removed"))[1][0][1] == 3
        denied(call(app, 2))
        with redis.Redis(port=rp, db=3, username="admin", password="admin-pass", protocol=2) as db3:
            assert db3.set("entered", "private")
        assert call(app, 3, item(1, b"entered"))[1][0][2] == b"private"
        assert app.request(auth(90, b"next-pass", b"next"))[1] == []
        denied(call(app, 3, item(1, b"entered")))
        assert app.request(auth(91, b"app-pass", b"app"))[1] == []
        assert admin.execute_command("ACL", "SETUSER", "app", "off")
        denied(call(app, 0, item(1, KEY)))
        assert admin.execute_command("ACL", "SETUSER", "app", "on")
        reload_policy(app, policy, "app")
        assert admin.get(KEY) == b"safe"


def projected(admin, acl, app):
    denied(call(app, 0))
    admin.execute_command("ACL", "SETUSER", "app", "(+set %W~shared:*)", "(+get %R~read:*)",
                          "(+incrby %W~n)", "(+incrby %R~n)")
    epoch, written = call(app, 0, put(b"shared:key", b"value"))
    assert call(app, 0) == (epoch, [])
    assert written[0][1] == 2
    denied(call(app, 0, item(1, b"shared:key")), 0)
    denied(call(app, 0, put(b"shared:key", b"bad", written[0][0]), epoch=epoch), 0)
    denied(call(app, 0, add(b"n", 1)), 0)
    denied(call(app, 3, item(1, b"read:key")))
    assert call(app, 0, item(1, b"read:key"))[1][0][1] == 0
    admin.execute_command("ACL", "SETUSER", "app", "(+incrby ~n)")
    assert call(app, 0, add(b"n", 1))[1][0][1:] == (4, 1)
    replace(acl, ACCOUNTS.replace("user app on >app-pass -@all", "user app on >app-pass ~shared:* +get"))
    assert admin.execute_command("ACL", "LOAD")
    denied(call(app, 0, put(b"shared:key", b"revoked")), 0)
    assert call(app, 0, item(1, b"shared:key"))[1][0][2] == b"value"


def standalone(native, folder):
    policy = folder / "native-access"
    replace(policy, "rivet-access 1\ngrant default 0 read,write prefix-hex:00ff\n")
    with service(native, folder, "standalone-access", RIVET_PASSWORD="native-pass", RIVET_NATIVE_ACCESS_FILE=str(policy)) as (_, endpoint, _):
        with Client(endpoint) as anon:
            assert call(anon, 0) == (b"", (GLOBAL, 10))
        with ExitStack() as stack:
            client = connect(stack, endpoint, b"default", b"native-pass")
            assert call(client, 0, put(KEY, b"safe"))[1][0][1] == 2
            denied(call(client, 1))
            denied(call(client, 0, put(b"elsewhere", b"outside")), 0)
            reload_policy(client, policy, "default")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--server", required=True, type=Path)
    parser.add_argument("--native", type=Path)
    args = parser.parse_args()
    server = args.server.resolve()
    native = args.native or server.with_name("rivet-native" + server.suffix)
    with tempfile.TemporaryDirectory() as tmp:
        base = Path(tmp)
        full(server, base, True)
        full(server, base, False)
        standalone(native.resolve(), base)
    print("Native grants, live revocation, failed reload, tenant isolation, database guards and Redis ACL projections passed.")
