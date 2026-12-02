import json
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer

import pytest

from rollouts.argocd import ArgoCD

APP = {"status": {"sync": {"revision": "v2"}, "health": {"status": "Healthy"},
                  "history": [{"id": 3, "revision": "v1"}, {"id": 4, "revision": "v2"}]}}
seen = []


class H(BaseHTTPRequestHandler):
    def _send(self, body):
        data = json.dumps(body).encode()
        self.send_response(200)
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self):
        seen.append(("GET", self.path, self.headers["Authorization"]))
        self._send(APP)

    def do_POST(self):
        body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        seen.append(("POST", self.path, body))
        self._send({})

    def log_message(self, *a):
        pass


@pytest.fixture
def argo():
    srv = HTTPServer(("127.0.0.1", 0), H)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    seen.clear()
    yield ArgoCD(f"http://127.0.0.1:{srv.server_port}", "tok")
    srv.shutdown()


def test_read_calls(argo):
    assert argo.current_revision("web") == "v2"
    assert argo.health("web") == "Healthy"
    assert argo.history_id_for("web", "v1") == 3
    assert seen[0] == ("GET", "/api/v1/applications/web", "Bearer tok")


def test_write_calls(argo):
    argo.sync("web", "v3")
    argo.rollback("web", 3)
    assert ("POST", "/api/v1/applications/web/sync", {"revision": "v3"}) in seen
    assert ("POST", "/api/v1/applications/web/rollback", {"id": 3}) in seen


def test_unknown_revision_raises(argo):
    with pytest.raises(RuntimeError):
        argo.history_id_for("web", "v9")
