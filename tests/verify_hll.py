"""Compare HyperLogLog storage, registers and cardinality with a disposable Redis instance."""

import argparse
import os
from pathlib import Path
import tempfile

import redis

from verify_network import port, process, wait_for


def compare(local, reference):
    prefix = b"rivet:hll:\x00\xff:"
    sparse, dense, merged, restored = [prefix + suffix for suffix in (b"sparse", b"dense", b"merged", b"restored")]
    cases = 0

    def same(*args):
        nonlocal cases
        actual = local.execute_command(*args)
        expected = reference.execute_command(*args)
        assert actual == expected, (args[0], actual, expected)
        cases += 1
        return actual

    local.delete(sparse, dense, merged, restored)
    reference.delete(sparse, dense, merged, restored)
    same("PFADD", sparse, b"", b"x", b"y", b"z")
    assert same("GETRANGE", sparse, 15, 15) == b"\x80"
    assert same("PFCOUNT", sparse) == 4
    assert same("GETRANGE", sparse, 8, 15) == (4).to_bytes(8, "little")
    assert same("PFADD", sparse, b"y") == 0
    assert same("GETRANGE", sparse, 15, 15) == b"\x00"
    for block in range(12):
        members = [(block * 512 + i).to_bytes(4, "little") for i in range(512)]
        same("PFADD", dense, *members)
    same("PFCOUNT", dense, sparse)
    same("PFMERGE", merged, dense, sparse)
    combined = same("PFCOUNT", merged)
    assert combined > 5500
    for key in (sparse, dense, merged):
        ref_payload = reference.dump(key)
        rivet_payload = local.dump(key)
        local.restore(restored, 0, ref_payload, replace=True)
        reference.restore(restored, 0, rivet_payload, replace=True)
        assert local.get(restored) == reference.get(key)
        assert local.get(key) == reference.get(restored)
        same("PFCOUNT", restored)
    reference.delete(sparse, dense, merged, restored)
    print(f"{cases} HLL responses matched, including dense and sparse values exchanged by DUMP/RESTORE.")


def run(server, directory, port_ref):
    rp, np = port(), port()
    while rp == np:
        np = port()
    env = {k: v for k, v in os.environ.items() if not k.startswith("RIVET_")}
    env.update(RIVET_REDIS_BIND=f"127.0.0.1:{rp}", RIVET_NATIVE_BIND=f"127.0.0.1:{np}")
    with process(server, [], env, directory / "server.log") as child:
        for protocol in (2, 3):
            with redis.Redis(port=rp, protocol=protocol, db=12) as local, redis.Redis(port=port_ref, protocol=protocol, db=12) as reference:
                wait_for(local.ping, [child])
                compare(local, reference)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--server", type=Path, required=True)
    parser.add_argument("--reference-port", type=int, required=True)
    args = parser.parse_args()
    with tempfile.TemporaryDirectory() as directory:
        run(args.server.resolve(), Path(directory), args.reference_port)
