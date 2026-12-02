"""Small Argo CD REST client. Uses only the standard library."""
import json
import urllib.request


class ArgoCD:
    def __init__(self, base_url: str, token: str):
        self.base = base_url.rstrip("/")
        self.token = token

    def _call(self, method: str, path: str, body: dict = None) -> dict:
        data = json.dumps(body).encode() if body is not None else None
        req = urllib.request.Request(self.base + path, data=data, method=method)
        req.add_header("Authorization", f"Bearer {self.token}")
        req.add_header("Content-Type", "application/json")
        with urllib.request.urlopen(req, timeout=30) as resp:
            return json.loads(resp.read() or b"{}")

    def current_revision(self, app: str) -> str:
        return self._call("GET", f"/api/v1/applications/{app}")["status"]["sync"]["revision"]

    def sync(self, app: str, revision: str) -> None:
        self._call("POST", f"/api/v1/applications/{app}/sync", {"revision": revision})

    def health(self, app: str) -> str:
        """Returns Healthy, Progressing, Degraded, Missing, and so on."""
        return self._call("GET", f"/api/v1/applications/{app}")["status"]["health"]["status"]

    def history_id_for(self, app: str, revision: str) -> int:
        history = self._call("GET", f"/api/v1/applications/{app}")["status"].get("history", [])
        for entry in reversed(history):
            if entry["revision"] == revision:
                return entry["id"]
        raise RuntimeError(f"{app}: revision {revision} not in history")

    def rollback(self, app: str, history_id: int) -> None:
        self._call("POST", f"/api/v1/applications/{app}/rollback", {"id": history_id})
