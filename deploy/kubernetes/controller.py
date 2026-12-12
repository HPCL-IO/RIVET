import json
import logging
import os
import re
import signal
import ssl
import threading
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path


GROUP = "rivet.hpcl.io"
VERSION = "v1alpha1"
ACCOUNT = Path("/var/run/secrets/kubernetes.io/serviceaccount")
RESOURCE = "rivetclusters"
FIELD_MANAGER = "rivet-operator"


class Api:
    def __init__(self):
        host = os.environ["KUBERNETES_SERVICE_HOST"]
        if ":" in host:
            host = f"[{host}]"
        self.url = f"https://{host}:{os.environ['KUBERNETES_SERVICE_PORT_HTTPS']}"
        self.context = ssl.create_default_context(cafile=str(ACCOUNT / "ca.crt"))

    def request(self, method, path, payload=None, content_type="application/json"):
        headers = {"Authorization": "Bearer " + (ACCOUNT / "token").read_text().strip(),
                   "Accept": "application/json", "Content-Type": content_type}
        body = None if payload is None else json.dumps(payload, separators=(",", ":")).encode()
        request = urllib.request.Request(self.url + path, data=body, headers=headers, method=method)
        with urllib.request.urlopen(request, context=self.context, timeout=10) as response:
            return json.load(response)


def resources(cluster):
    meta = cluster["metadata"]
    name, ns = meta["name"], meta["namespace"]
    spec = cluster["spec"]
    if len(name) > 45 or not re.fullmatch(r"[a-z0-9](?:[-a-z0-9]*[a-z0-9])?", name):
        raise ValueError("cluster name must be a DNS label of up to 45 characters")
    owner = {"apiVersion": f"{GROUP}/{VERSION}", "kind": "RivetCluster", "name": name,
             "uid": meta["uid"], "controller": True}
    def metadata(label, role):
        return {"name": label, "namespace": ns, "ownerReferences": [owner],
                "labels": {GROUP + "/cluster": name, GROUP + "/role": role}}
    for role, replicas in [("primary", 1), ("replica", spec.get("replicas", 1) - 1)]:
        label = f"{name}-{role}"
        labels = metadata(label, role)["labels"]
        ports = [{"name": "resp", "port": 6379, "targetPort": "resp"},
                 {"name": "native", "port": 6380, "targetPort": "native"}]
        service = {"apiVersion": "v1", "kind": "Service", "metadata": metadata(label, role),
                   "spec": {"clusterIP": "None", "selector": labels, "ports": ports}}
        yield f"/api/v1/namespaces/{ns}/services", service
        env = [{"name": "RIVET_PASSWORD", "valueFrom": {"secretKeyRef": {"name": spec["credentialsSecret"], "key": "password"}}}]
        values = {"RIVET_REDIS_BIND": "0.0.0.0:6379", "RIVET_NATIVE_BIND": "0.0.0.0:6380",
                  "RIVET_JOURNAL": "/data/changes.log", "RIVET_SNAPSHOT": "/data/store.rvt", "RIVET_FSYNC": "always"}
        if role == "replica":
            values["RIVET_REPLICAOF"] = f"{name}-primary.{ns}.svc:6379"
        tls = spec.get("tls")
        if tls:
            values.update(RIVET_TLS_CERT="/tls/tls.crt", RIVET_TLS_KEY="/tls/tls.key")
            if tls.get("requireClientCertificate"):
                values["RIVET_TLS_CLIENT_CA"] = "/tls/ca.crt"
            if role == "replica":
                values["RIVET_REPL_TLS_CA"] = "/tls/ca.crt"
                if tls.get("requireClientCertificate"):
                    values.update(RIVET_REPL_TLS_CERT="/tls/tls.crt", RIVET_REPL_TLS_KEY="/tls/tls.key")
        env.extend({"name": k, "value": v} for k, v in sorted(values.items()))
        probe = {"tcpSocket": {"port": "resp"}, "periodSeconds": 2}
        container = {"name": "rivet", "image": spec["image"], "imagePullPolicy": spec.get("imagePullPolicy", "IfNotPresent"),
                     "env": env, "ports": [{"name": p["name"], "containerPort": p["port"]} for p in ports],
                     "readinessProbe": probe, "startupProbe": {**probe, "failureThreshold": 150},
                     "securityContext": {"allowPrivilegeEscalation": False, "readOnlyRootFilesystem": True,
                                         "capabilities": {"drop": ["ALL"]}},
                     "volumeMounts": [{"name": "data", "mountPath": "/data"}]}
        storage = {"accessModes": ["ReadWriteOnce"], "resources": {"requests": {"storage": spec.get("storage", "1Gi")}}}
        if "storageClassName" in spec:
            storage["storageClassName"] = spec["storageClassName"]
        pod = {"automountServiceAccountToken": False, "terminationGracePeriodSeconds": 90,
               "securityContext": {"runAsNonRoot": True, "runAsUser": 65532, "runAsGroup": 65532,
                                   "fsGroup": 65532, "seccompProfile": {"type": "RuntimeDefault"}},
               "containers": [container]}
        if tls:
            pod["volumes"] = [{"name":"tls", "secret":{"secretName":tls["secretName"], "defaultMode":0o440}}]
            container["volumeMounts"].append({"name":"tls", "mountPath":"/tls", "readOnly":True})
        statefulset = {"apiVersion": "apps/v1", "kind": "StatefulSet", "metadata": metadata(label, role),
                       "spec": {"replicas": replicas, "serviceName": label, "selector": {"matchLabels": labels},
                                "template": {"metadata": {"labels": labels}, "spec": pod},
                                "volumeClaimTemplates": [{"metadata": {"name": "data"}, "spec": storage}]}}
        yield f"/apis/apps/v1/namespaces/{ns}/statefulsets", statefulset


def ensure(api, collection, desired):
    meta = desired["metadata"]
    path = collection + "/" + meta["name"]
    try:
        existing = api.request("GET", path)
    except urllib.error.HTTPError as error:
        if error.code != 404:
            raise
        return api.request("POST", collection + "?fieldManager=" + FIELD_MANAGER, desired)
    owners = existing["metadata"].get("ownerReferences", [])
    if not any(ref.get("controller") and ref["uid"] == meta["ownerReferences"][0]["uid"] for ref in owners):
        raise ValueError(f"{desired['kind']} {meta['name']} belongs to a different owner")
    meta["resourceVersion"] = existing["metadata"]["resourceVersion"]
    return api.request("PATCH", path + "?fieldManager=" + FIELD_MANAGER + "&force=true", desired,
                       "application/apply-patch+yaml")


def reconcile(api, cluster, collection):
    ready = 0
    generation = cluster["metadata"]["generation"]
    try:
        for path, desired in resources(cluster):
            observed = ensure(api, path, desired)
            if desired["kind"] == "StatefulSet":
                state = observed.get("status", {})
                if state.get("observedGeneration") == observed["metadata"]["generation"]:
                    ready += min(state.get("readyReplicas", 0), state.get("updatedReplicas", 0))
        total = cluster["spec"].get("replicas", 1)
        status = {"observedGeneration": generation, "readyReplicas": ready,
                  "phase": "Ready" if ready == total else "Progressing"}
    except (ValueError, urllib.error.HTTPError) as error:
        status = {"observedGeneration": generation, "readyReplicas": ready, "phase": "Error", "message": str(error)[:512]}
    if status != cluster.get("status"):
        name = cluster["metadata"]["name"]
        patch = {"metadata": {"resourceVersion": cluster["metadata"]["resourceVersion"]},
                 "status": {**status, "message": status.get("message")}}
        api.request("PATCH", f"{collection}/{name}/status", patch, "application/merge-patch+json")


def run():
    api = Api()
    ns = (ACCOUNT / "namespace").read_text().strip()
    collection = f"/apis/{GROUP}/{VERSION}/namespaces/{ns}/{RESOURCE}"
    stop = threading.Event()
    signal.signal(signal.SIGTERM, lambda *_: stop.set())
    signal.signal(signal.SIGINT, lambda *_: stop.set())
    while not stop.is_set():
        try:
            cursor = ""
            while True:
                page = api.request("GET", collection + "?" + urllib.parse.urlencode({"limit": 100, "continue": cursor}))
                for cluster in page["items"]:
                    if not cluster["metadata"].get("deletionTimestamp"):
                        try:
                            reconcile(api, cluster, collection)
                        except (OSError, ValueError) as error:
                            logging.error("%s: %s", cluster["metadata"]["name"], error)
                cursor = page["metadata"].get("continue", "")
                if not cursor or stop.is_set():
                    break
        except (OSError, ValueError) as error:
            logging.error("Kubernetes API: %s", error)
        stop.wait(2)


if __name__ == "__main__":
    run()
