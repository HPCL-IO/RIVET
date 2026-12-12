"""Record the routing and TCP parameters for an IPv4 localhost connection on Linux."""
import argparse
import json
from pathlib import Path
import socket
import subprocess


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", required=True, type=Path)
    args = parser.parse_args()
    destination = "127.0.0.1"
    route, = json.loads(subprocess.check_output(["ip", "-j", "route", "get", destination]))
    device = route["dev"]

    def mtu(name):
        link, = json.loads(subprocess.check_output(["ip", "-j", "link", "show", "dev", name]))
        return link["mtu"]

    def settings(sock):
        return {
            "tcp_maxseg": sock.getsockopt(socket.IPPROTO_TCP, socket.TCP_MAXSEG),
            "ip_mtu": sock.getsockopt(socket.IPPROTO_IP, getattr(socket, "IP_MTU", 14)),
        }

    def send_checked(sender, receiver):
        payload = bytes(range(256)) * 32
        sender.sendall(payload)
        received = bytearray()
        while len(received) < len(payload):
            part = receiver.recv(len(payload) - len(received))
            if not part:
                raise EOFError("IPv4 loopback connection closed")
            received.extend(part)
        if received != payload:
            raise ValueError("IPv4 loopback payload mismatch")

    with socket.socket() as listener, socket.socket() as client:
        listener.bind((destination, 0))
        listener.listen()
        client.settimeout(5)
        client.connect(listener.getsockname())
        server, _ = listener.accept()
        with server:
            server.settimeout(5)
            samples = {"connected": {"client": settings(client), "server": settings(server)}}
            send_checked(client, server)
            samples["client_sent_8192"] = {"client": settings(client), "server": settings(server)}
            send_checked(server, client)
            samples["each_sent_8192"] = {"client": settings(client), "server": settings(server)}
    result = {
        "destination": destination, "device": device, "route_type": route.get("type", "unicast"),
        "table": route.get("table"), "uses_gateway": "gateway" in route,
        "route_device_mtu": mtu(device), "lo_mtu": mtu("lo"), "tcp": samples,
    }
    with args.output.open("x", encoding="utf-8") as f:
        json.dump(result, f, indent=2)
        f.write("\n")


if __name__ == "__main__":
    main()
