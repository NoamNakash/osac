"""Replay DNS responses against real Envoy without modifying cluster DNS."""
import argparse
import json
import socket
import struct
import subprocess
import tempfile
import threading
import time
import urllib.request
from pathlib import Path

parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument("discovery", choices=("STRICT_DNS", "LOGICAL_DNS"))
parser.add_argument("--envoy", default="envoy")
parser.add_argument("--grpcurl", default="grpcurl")
parser.add_argument("--backend-port", type=int, default=28002)
parser.add_argument("--listener-port", type=int, default=28003)
parser.add_argument("--admin-port", type=int, default=29902)
args = parser.parse_args()
dns = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
dns.bind(("127.0.0.1", 0))
mode = "empty"
replies = {}
lock = threading.Lock()


def answer_dns():
    while True:
        query, peer = dns.recvfrom(4096)
        end = query.index(b"\0", 12) + 5
        with lock:
            state = mode
            replies[state] = replies.get(state, 0) + 1
        has_address = state == "ready" and query[end - 4:end - 2] == b"\0\1"
        flags = {"servfail": 0x8182, "nxdomain": 0x8183}.get(state, 0x8180)
        response = query[:2] + struct.pack("!HHHHH", flags, 1, has_address, 0, 0) + query[12:end]
        if has_address:
            response += bytes.fromhex("c00c000100010000000100047f000001")
        dns.sendto(response, peer)


threading.Thread(target=answer_dns, daemon=True).start()

def addr(host, port):
    return {"socket_address": {"address": host, "port_value": port}}


cluster = {
    "name": "grpc-server", "type": args.discovery, "connect_timeout": "1s",
    "dns_lookup_family": "V4_ONLY", "dns_refresh_rate": "0.25s",
    "typed_dns_resolver_config": {
        "name": "envoy.network.dns_resolver.cares",
        "typed_config": {
            "@type": "type.googleapis.com/envoy.extensions.network.dns_resolver.cares.v3.CaresDnsResolverConfig",
            "resolvers": [addr("127.0.0.1", dns.getsockname()[1])],
        },
    },
    "load_assignment": {"cluster_name": "grpc-server", "endpoints": [
        {"lb_endpoints": [{"endpoint": {"address": addr("fulfillment.test", args.backend_port)}}]}
    ]},
    "typed_extension_protocol_options": {"envoy.extensions.upstreams.http.v3.HttpProtocolOptions": {
        "@type": "type.googleapis.com/envoy.extensions.upstreams.http.v3.HttpProtocolOptions",
        "explicit_http_config": {"http2_protocol_options": {}},
    }},
    "transport_socket": {"name": "envoy.transport_sockets.tls", "typed_config": {
        "@type": "type.googleapis.com/envoy.extensions.transport_sockets.tls.v3.UpstreamTlsContext",
        "common_tls_context": {"tls_params": {"tls_minimum_protocol_version": "TLSv1_3", "tls_maximum_protocol_version": "TLSv1_3"}},
    }},
}
manager = {
    "@type": "type.googleapis.com/envoy.extensions.filters.network.http_connection_manager.v3.HttpConnectionManager",
    "stat_prefix": "replay",
    "route_config": {"name": "replay", "virtual_hosts": [{
        "name": "replay", "domains": ["*"],
        "routes": [{"match": {"prefix": "/"}, "route": {"cluster": "grpc-server"}}],
    }]},
    "http_filters": [{"name": "envoy.filters.http.router", "typed_config": {
        "@type": "type.googleapis.com/envoy.extensions.filters.http.router.v3.Router"
    }}],
}
config = {
    "admin": {"address": addr("127.0.0.1", args.admin_port)},
    "static_resources": {"clusters": [cluster], "listeners": [{
        "name": "replay", "address": addr("127.0.0.1", args.listener_port),
        "filter_chains": [{"filters": [{"name": "envoy.filters.network.http_connection_manager",
                                      "typed_config": manager}]}],
    }]},
}


def snapshot():
    with urllib.request.urlopen(f"http://127.0.0.1:{args.admin_port}/stats?filter=^cluster.grpc-server", timeout=1) as response:
        return dict(line.split(": ", 1) for line in response.read().decode().splitlines())


def phase(state):
    global mode
    with lock:
        mode = state
        target = replies.get(state, 0) + 4
    deadline = time.monotonic() + 10
    while True:
        with lock:
            if replies.get(state, 0) >= target:
                break
        if time.monotonic() > deadline:
            raise RuntimeError(f"DNS did not observe four {state} answers")
        time.sleep(0.05)
    stats = snapshot()
    result = subprocess.run(
        [args.grpcurl, "-plaintext", "-max-time", "3",
         f"127.0.0.1:{args.listener_port}", "describe", "osac.public.v1.DiskImages"],
        capture_output=True, text=True, timeout=5,
    )
    metrics = {key: stats.get(f"cluster.grpc-server.{key}") for key in (
        "membership_total", "membership_healthy", "update_success", "update_failure", "update_empty")}
    print(json.dumps({"dns": state, "metrics": metrics, "reflection": result.stderr.strip()}), flush=True)
    return metrics, result.stderr


with tempfile.TemporaryDirectory(prefix="osac-9033-") as directory:
    config_path = Path(directory) / "envoy.json"
    config_path.write_text(json.dumps(config, indent=2))
    envoy = subprocess.Popen(
        [args.envoy, "-c", str(config_path), "--concurrency", "1", "--log-level", "warning"],
        stdout=subprocess.DEVNULL,
    )
    try:
        _, cold_error = phase("empty")
        warm, warm_error = phase("ready")
        assert "no healthy upstream" in cold_error
        assert warm["membership_healthy"] == "1" and "Unauthenticated" in warm_error
        for fault in ("empty", "nxdomain", "servfail"):
            observed, error = phase(fault)
            if args.discovery == "STRICT_DNS" and fault != "servfail":
                assert observed["membership_total"] == "0" and "no healthy upstream" in error
            else:
                assert observed["membership_healthy"] == "1" and "Unauthenticated" in error
            restored, restored_error = phase("ready")
            assert restored["membership_healthy"] == "1" and "Unauthenticated" in restored_error
    finally:
        envoy.terminate()
        try:
            envoy.wait(timeout=10)
        except subprocess.TimeoutExpired:
            envoy.kill()
            envoy.wait()
