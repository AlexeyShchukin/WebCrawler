"""Check startup diagnostics in the actual Content image."""
import os
import subprocess
from urllib.parse import quote
from uuid import uuid4

import pytest


@pytest.mark.integration
@pytest.mark.parametrize("field", ["POSTGRES_PASSWORD", "RABBITMQ_PASSWORD", "OBJECT_STORAGE_SECRET_KEY",
                                   "DATABASE_URL", "RABBITMQ_URL", "ELASTICSEARCH_URL"])
def test_invalid_image_start_hides_sensitive_inputs(field):
    image = os.environ.get("CONTENT_TEST_LOGGING_IMAGE")
    if not image:
        pytest.skip("Set CONTENT_TEST_LOGGING_IMAGE to the isolated Content image")
    marker = "audit-password@private"
    value = f"invalid://{marker}" if field.endswith("_URL") else marker
    result = subprocess.run(["docker", "run", "--rm", "--network", "none", "-e", f"{field}={value}", image],
                            capture_output=True, text=True, timeout=30, check=False)
    output = result.stdout + result.stderr
    assert result.returncode != 0
    assert "Invalid Content settings" in output
    assert marker not in output
    assert quote(marker, safe="") not in output


@pytest.mark.integration
def test_managed_container_does_not_log_search_queries():
    if os.environ.get("CONTENT_TEST_LOGGING_MANAGED") != "1":
        pytest.skip("Requires the isolated Content acceptance stack")
    name = "content-audit-e2e-content-1"
    label = subprocess.check_output(
        ["docker", "inspect", "--format", '{{index .Config.Labels "com.docker.compose.project"}}', name], text=True,
    ).strip()
    assert label == "content-audit-e2e"
    index_uuid = subprocess.check_output(["docker", "exec", name, "cat", "/shared/index_uuid"], text=True).strip()
    import json
    command = json.loads(subprocess.check_output(
        ["docker", "image", "inspect", "--format", "{{json .Config.Cmd}}", "content-h2-audit:temporary"], text=True,
    ))
    replica = "content-h2-logging-" + uuid4().hex
    compose = ["docker", "compose", "--project-name", "content-audit-e2e", "--env-file", "../../.env.example",
               "-f", "tests/e2e/compose.yml"]
    try:
        subprocess.run([*compose, "run", "--detach", "--no-deps", "--name", replica,
                        "-e", f"ELASTICSEARCH_INDEX_UUID={index_uuid}", "content", *command],
                       capture_output=True, text=True, timeout=30, check=True)
        script = """import time, urllib.request, urllib.error
for _ in range(90):
 try:
  urllib.request.urlopen('http://127.0.0.1:8000/health', timeout=2)
  break
 except (OSError, urllib.error.HTTPError): time.sleep(.5)
else: raise RuntimeError('Content not ready')
assert urllib.request.urlopen('http://127.0.0.1:8000/internal/search?q=auditquerymarker').status == 200
try: urllib.request.urlopen('http://127.0.0.1:8000/internal/search?q=auditquerymarker&limit=0')
except urllib.error.HTTPError as error: assert error.code == 422
else: raise AssertionError('Expected invalid request')
"""
        subprocess.run(["docker", "exec", replica, "python", "-c", script], capture_output=True,
                       text=True, timeout=60, check=True)
        result = subprocess.run(["docker", "logs", replica], capture_output=True, text=True, timeout=10, check=True)
        assert "auditquerymarker" not in result.stdout + result.stderr
    finally:
        subprocess.run(["docker", "rm", "-f", replica], capture_output=True, timeout=30, check=False)
