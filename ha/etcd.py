import base64
import json
import secrets
import ssl
import urllib.error
import urllib.parse
import urllib.request

RETENTION = 4096
TXN_BYTES = 1_450_000


class Unavailable(Exception):
    pass


def b64(raw):
    return base64.b64encode(raw).decode("ascii")


def raw(value):
    return base64.b64decode(value, validate=True)


def pack(value):
    return json.dumps(value, separators=(",", ":")).encode("ascii")


def upper(prefix):
    for i in range(len(prefix) - 1, -1, -1):
        if prefix[i] != 255:
            return prefix[:i] + bytes([prefix[i] + 1])
    return b"\0"


class Etcd:
    def __init__(self, args):
        self.urls = [url.rstrip("/") for url in args.etcd]
        for url in self.urls:
            parsed = urllib.parse.urlsplit(url)
            if (
                parsed.scheme not in ("http", "https")
                or not parsed.hostname
                or parsed.username
                or parsed.path
            ):
                raise ValueError("invalid etcd endpoint")
        self.start = 0
        self.prefix = b"/rivet/quorum/" + args.group.encode("ascii") + b"/"
        self.timeout = args.etcd_timeout
        self.token = (
            args.etcd_token_file.read_text().strip() if args.etcd_token_file else None
        )
        self.cluster_id = None
        tls = ssl.create_default_context(cafile=args.etcd_ca)
        if args.etcd_cert:
            tls.load_cert_chain(args.etcd_cert, args.etcd_key)
        self.http = urllib.request.build_opener(
            urllib.request.ProxyHandler({}), urllib.request.HTTPSHandler(context=tls)
        )

    def call(self, method, args):
        data = pack(args)
        if len(data) > TXN_BYTES:
            raise ValueError("transaction exceeds etcd request budget")
        last = None
        for step in range(len(self.urls)):
            i = (self.start + step) % len(self.urls)
            req = urllib.request.Request(
                self.urls[i] + "/v3/kv/" + method,
                data,
                {"Content-Type": "application/json"},
            )
            if self.token:
                req.add_header("Authorization", self.token)
            try:
                with self.http.open(req, timeout=self.timeout) as response:
                    reply = json.load(response)
                cluster = reply["header"]["cluster_id"]
                if self.cluster_id is not None and cluster != self.cluster_id:
                    raise Unavailable("etcd endpoints belong to different clusters")
                self.cluster_id = cluster
                self.start = i
                return reply
            except (OSError, ValueError, KeyError, urllib.error.URLError) as error:
                last = error
        raise Unavailable("etcd quorum unavailable") from last

    def entry(self, key):
        result = self.call("range", {"key": b64(key)})
        found = result.get("kvs", [])
        return (raw(found[0]["value"]) if found else None), int(
            result["header"]["revision"]
        )

    @staticmethod
    def put(key, value):
        return {"request_put": {"key": b64(key), "value": b64(value)}}

    @staticmethod
    def remove(key):
        return {"request_delete_range": {"key": b64(key)}}

    def head(self):
        key = self.prefix + b"head"
        blob, rev = self.entry(key)
        if blob is None:
            candidate = pack([secrets.token_hex(16), 0])
            self.call(
                "txn",
                {
                    "compare": [{"key": b64(key), "target": "VERSION", "version": "0"}],
                    "success": [self.put(key, candidate)],
                },
            )
            blob, rev = self.entry(key)
        if blob is None:
            raise Unavailable("quorum history has no head")
        epoch, n = json.loads(blob)
        return epoch, int(n), rev, blob

    def event(self, seq):
        return self.prefix + b"log/" + f"{seq:020}".encode("ascii")

    def objects(self):
        return self.prefix + b"objects/"

    def scan(self, start, end, revision, limit=128):
        while True:
            result = self.call(
                "range",
                {
                    "key": b64(start),
                    "range_end": b64(end),
                    "revision": str(revision),
                    "limit": str(limit),
                    "sort_order": "ASCEND",
                    "sort_target": "KEY",
                },
            )
            rows = result.get("kvs", [])
            for item in rows:
                yield raw(item["key"]), raw(item["value"])
            if not result.get("more"):
                return
            if not rows:
                raise Unavailable("incomplete etcd range")
            start = raw(rows[-1]["key"]) + b"\0"

    def commit(self, head, database, images, token):
        epoch, seen, _, previous = head
        seq = seen + 1
        head_key = self.prefix + b"head"
        rows = [
            [b64(key), None if image is None else b64(image)] for key, image in images
        ]
        record = pack([token, database, rows])
        ops = [
            self.put(head_key, pack([epoch, seq])),
            self.put(self.event(seq), record),
        ]
        for key, image in images:
            key = self.objects() + bytes([database]) + key
            ops.append(self.remove(key) if image is None else self.put(key, image))
        if seq > RETENTION:
            ops.append(self.remove(self.event(seq - RETENTION)))
        result = self.call(
            "txn",
            {
                "compare": [
                    {"key": b64(head_key), "target": "VALUE", "value": b64(previous)}
                ],
                "success": ops,
                "failure": [{"request_range": {"key": b64(self.event(seq))}}],
            },
        )
        if result.get("succeeded"):
            return True
        found = result["responses"][0]["response_range"].get("kvs", [])
        return bool(found and raw(found[0]["value"]) == record)
