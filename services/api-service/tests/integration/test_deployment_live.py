"""Opt-in network checks for the dedicated root-Compose deployment fixture."""

import json
import os
import subprocess
from urllib.error import HTTPError
from urllib.request import Request, urlopen

import pytest

PROJECT = "api-audit-budget-1225"
API = "http://127.0.0.1:19883"


def inspect(service):
    result = subprocess.run(["docker", "inspect", f"{PROJECT}-{service}-1"],
                            capture_output=True, text=True, timeout=10, check=True)
    item = json.loads(result.stdout)[0]
    labels = item["Config"]["Labels"]
    assert labels.get("com.docker.compose.project") == PROJECT
    assert labels.get("com.docker.compose.service") == service
    return item


def execute(service, code, *arguments):
    return subprocess.run(["docker", "exec", f"{PROJECT}-{service}-1", "python", "-c", code, *arguments],
                          capture_output=True, text=True, timeout=15, check=True).stdout.strip()


@pytest.mark.skipif(os.environ.get("API_DEPLOYMENT_E2E") != "1", reason="dedicated deployment stack required")
def test_root_compose_live_network_boundaries():
    services = {name: inspect(name) for name in ("api", "frontier", "content", "fetcher", "postgres",
                                                   "rabbitmq", "elasticsearch", "redis", "minio")}
    api = services["api"]
    assert api["State"]["Health"]["Status"] == "healthy"
    assert api["NetworkSettings"]["Ports"]["8000/tcp"] == [{"HostIp": "127.0.0.1", "HostPort": "19883"}]
    assert "/var/lib/postgresql/data" in services["postgres"]["HostConfig"]["Tmpfs"]
    for path in ("/health", "/docs", "/openapi.json"):
        with urlopen(API + path, timeout=5) as response:
            assert response.status == 200
    with pytest.raises(HTTPError) as error:
        urlopen(Request(API + "/crawls", data=b'{}', headers={"Content-Type": "application/json"}), timeout=5)
    assert error.value.code == 401

    socket_probe = (
        "import socket,sys; s=socket.socket(); s.settimeout(2); "
        "result=s.connect_ex((sys.argv[1],int(sys.argv[2]))); s.close(); print(result)"
    )
    targets = [
        ("postgres", "frontier_postgres", "frontier", 5432),
        ("rabbitmq", "rabbitmq", "frontier", 5672),
        ("elasticsearch", "content_elasticsearch", "content", 9200),
        ("redis", "fetcher_redis", "fetcher", 6379),
        ("minio", "object_storage", "content", 9000),
    ]
    for service, network, allowed_source, port in targets:
        ip = services[service]["NetworkSettings"]["Networks"][f"{PROJECT}_{network}"]["IPAddress"]
        assert int(execute(allowed_source, socket_probe, ip, str(port))) == 0
        assert int(execute("api", socket_probe, ip, str(port))) != 0

    http_probe = (
        "import urllib.request,urllib.error,sys; "
        "r=urllib.request.Request(sys.argv[1]); "
        "response=urllib.request.urlopen(r,timeout=3); print(response.status)"
    )
    assert execute("api", http_probe, "http://content:8000/openapi.json") == "200"
    assert execute("api", http_probe, "http://frontier:8000/openapi.json") == "200"

    role_probe = '''
import os, urllib.error, urllib.request
for path, secret, data in [('/internal/crawls', 'FETCHER_INTERNAL_SECRET', b'{}'),
                           ('/internal/fetch-leases/claim', 'API_INTERNAL_SECRET', b'{}')]:
    request = urllib.request.Request('http://127.0.0.1:8000' + path, data=data,
        headers={'Content-Type': 'application/json', 'X-Internal-Secret': os.environ[secret]})
    try:
        urllib.request.urlopen(request, timeout=3)
        print('unexpected success')
    except urllib.error.HTTPError as error:
        print(error.code)
'''
    assert execute("frontier", role_probe).splitlines() == ["403", "403"]
