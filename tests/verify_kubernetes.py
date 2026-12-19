"""Reconcile, scale and recover real StatefulSets in a dedicated kind cluster."""
import argparse
import contextlib
import json
import shutil
import subprocess
import tempfile
import time
import uuid
from pathlib import Path

import redis
from verify_network import port, wait_for


def check(kubeconfig, operator, database, tls_files):
    root = Path(__file__).resolve().parents[1]
    manifests = root / "deploy/kubernetes"
    namespace = "rivet-check-" + uuid.uuid4().hex[:10]
    base = ["kubectl", "--kubeconfig", str(Path(kubeconfig).resolve())]
    def kube(*words, body=None, scoped=True, timeout=180):
        args = base + (["--namespace", namespace] if scoped else []) + list(words)
        return subprocess.run(args, input=body, text=True, capture_output=True, check=True, timeout=timeout).stdout
    def get(kind, name):
        return json.loads(kube("get", kind, name, "-o", "json"))
    def ready(count):
        def probe():
            record = get("rvt", "orders")
            status = record.get("status", {})
            return status.get("readyReplicas") == count and status.get("observedGeneration") == record["metadata"]["generation"]
        wait_for(probe, [], seconds=240)
    @contextlib.contextmanager
    def connect(service, secure=False):
        local = port()
        args = base + ["-n", namespace, "port-forward", service, f"{local}:6379", "--address", "127.0.0.1"]
        proc = subprocess.Popen(args, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        try:
            tls = dict(ssl=True, ssl_check_hostname=True, ssl_ca_certs=str(tls_files / "ca.crt"),
                       ssl_certfile=str(tls_files / "tls.crt"), ssl_keyfile=str(tls_files / "tls.key")) if secure else {}
            with redis.Redis(host="localhost", port=local, password="fixture", socket_timeout=3, **tls) as client:
                wait_for(client.ping, [proc], seconds=45)
                yield client
        finally:
            proc.terminate()
            proc.wait(10)
    context = kube("config", "current-context", scoped=False).strip()
    if not context.startswith("kind-rivet-"):
        raise ValueError("this test requires a dedicated kind-rivet-* context")
    kube("apply", "-f", str(manifests / "crd.yaml"), scoped=False)
    kube("wait", "--for=condition=Established", "crd/rivetclusters.rivet.hpcl.io", scoped=False)
    kube("create", "namespace", namespace, scoped=False)
    try:
        kube("create", "secret", "generic", "orders-auth", "--from-literal=password=fixture")
        kube("apply", "-f", "-", body=(manifests / "operator.yaml").read_text().replace("rivet-operator:local", operator))
        kube("rollout", "status", "deployment/rivet-operator", "--timeout=150s")
        spec = {"apiVersion":"rivet.hpcl.io/v1alpha1","kind":"RivetCluster","metadata":{"name":"orders"},
                "spec":{"image":database,"credentialsSecret":"orders-auth","replicas":2,"storage":"64Mi","imagePullPolicy":"Never"}}
        kube("apply", "-f", "-", body=json.dumps(spec))
        ready(2)
        with connect("service/orders-primary") as primary, connect("service/orders-replica") as replica:
            assert primary.set("queued", b"durable")
            wait_for(lambda: replica.get("queued") == b"durable", [], seconds=20)
        kube("delete", "pod", "orders-primary-0", "--wait=true")
        kube("rollout", "status", "statefulset/orders-primary", "--timeout=180s")
        with connect("service/orders-primary") as primary:
            assert primary.get("queued") == b"durable"
        kube("patch", "rvt", "orders", "--type=merge", "-p", '{"spec":{"replicas":3}}')
        ready(3)
        assert get("statefulset", "orders-replica")["spec"]["replicas"] == 2
        kube("patch", "statefulset", "orders-replica", "--type=merge", "-p", '{"spec":{"replicas":0}}')
        wait_for(lambda: get("statefulset","orders-replica")["spec"]["replicas"] == 2, [], seconds=30)
        openssl = shutil.which("openssl") or str(Path("C:/Program Files/Git/usr/bin/openssl.exe"))
        def issue(*arguments):
            subprocess.run([openssl, *arguments], cwd=tls_files, check=True, capture_output=True)
        issue("req","-x509","-newkey","rsa:2048","-nodes","-days","2","-subj","/CN=RivetTestCA",
              "-keyout","ca.key","-out","ca.crt","-addext","basicConstraints=critical,CA:TRUE",
              "-addext","keyUsage=critical,keyCertSign,cRLSign")
        issue("req","-new","-newkey","rsa:2048","-nodes","-subj","/CN=RivetNode","-keyout","tls.key","-out","tls.csr")
        (tls_files / "extensions").write_text(f"subjectAltName=DNS:localhost,DNS:orders-primary.{namespace}.svc\n"
                                            "basicConstraints=critical,CA:FALSE\nkeyUsage=critical,digitalSignature\n"
                                            "extendedKeyUsage=serverAuth,clientAuth\n")
        issue("x509","-req","-in","tls.csr","-CA","ca.crt","-CAkey","ca.key","-CAcreateserial","-days","2",
              "-extfile","extensions","-out","tls.crt")
        for purpose in ("sslserver", "sslclient"):
            issue("verify", "-x509_strict", "-purpose", purpose, "-CAfile", "ca.crt", "tls.crt")
        kube("create","secret","generic","orders-tls",*(f"--from-file={v}={tls_files / v}" for v in ["ca.crt","tls.crt","tls.key"]))
        kube("patch","rvt","orders","--type=merge","-p",'{"spec":{"tls":{"secretName":"orders-tls","requireClientCertificate":true}}}')
        ready(3)
        with connect("service/orders-primary", True) as primary, connect("service/orders-replica", True) as replica:
            assert primary.set("encrypted", "yes")
            wait_for(lambda: replica.get("encrypted") == b"yes", [], seconds=30)
        kube("delete", "rvt", "orders", "--cascade=foreground")
        wait_for(lambda: not json.loads(kube("get", "statefulsets", "-o", "json"))["items"], [], seconds=90)
        assert len(json.loads(kube("get", "pvc", "-o", "json"))["items"]) == 3
        kube("create", "service", "clusterip", "ledger-primary", "--clusterip=None")
        kube("apply", "-f", "-", body=json.dumps({**spec, "metadata": {"name": "ledger"}, "spec": {**spec["spec"], "replicas": 1}}))
        def refused():
            status = get("rvt", "ledger").get("status", {})
            return status.get("phase") == "Error" and status.get("message") == "Service ledger-primary belongs to a different owner"
        wait_for(refused, [], seconds=60)
        assert not kube("get", "statefulset", "ledger-primary", "--ignore-not-found", "-o", "name").strip()
        kube("delete", "service", "ledger-primary", "--wait=true")
        owner = get("rvt", "ledger")["metadata"]["uid"]
        def owned():
            found = kube("get", "service", "ledger-primary", "--ignore-not-found", "-o", "json")
            references = json.loads(found)["metadata"].get("ownerReferences", []) if found.strip() else []
            return any(reference["uid"] == owner and reference.get("controller") for reference in references)
        wait_for(owned, [], seconds=30)
        kube("delete", "rvt", "ledger", "--cascade=foreground")
    except Exception:
        print(kube("get", "pods,statefulsets,rivetclusters", "-o", "wide"))
        print(kube("get", "events", "--sort-by=.metadata.creationTimestamp")[-4000:])
        raise
    finally:
        kube("delete", "namespace", namespace, scoped=False)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--kubeconfig", required=True)
    parser.add_argument("--operator-image", required=True)
    parser.add_argument("--server-image", required=True)
    args = parser.parse_args()
    with tempfile.TemporaryDirectory() as directory:
        check(args.kubeconfig, args.operator_image, args.server_image, Path(directory))
    print("Kubernetes reconciliation, authentication, replication, PVC recovery, scaling, ownership and adoption refusal passed")
