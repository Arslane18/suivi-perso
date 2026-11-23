"""Faux serveur ActivityWatch (API /api/0) pour les tests et la démo hors ligne.

Lancement manuel : `uv run python tests/fake_activitywatch.py 5666`
"""

from __future__ import annotations

import json
import sys
import threading
from datetime import UTC, date, datetime, timedelta
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, unquote, urlparse
from zoneinfo import ZoneInfo

PARIS = ZoneInfo("Europe/Paris")
HOST = "pc-test"


def _ev(i: int, start: datetime, minutes: float, data: dict) -> dict:
    return {
        "id": i,
        "timestamp": start.astimezone(UTC).isoformat(),
        "duration": minutes * 60,
        "data": data,
    }


def build_dataset(days: list[date]) -> dict[str, dict]:
    """Journée type : dev le matin, YouTube, jeu le soir qui déborde après minuit."""
    win, afk, web = [], [], []
    i = 0
    for d in days:

        def t(h: int, m: int = 0, d: date = d) -> datetime:
            return datetime(d.year, d.month, d.day, h, m, tzinfo=PARIS)

        # 09:00-11:00 VS Code, 11:00-12:00 Chrome (YouTube 40 min puis GitHub 20 min)
        win += [
            _ev(i := i + 1, t(9), 120, {"app": "Code.exe", "title": "suivi-perso"}),
            _ev(i := i + 1, t(11), 60, {"app": "chrome.exe", "title": "YouTube"}),
            # Jeu de 23:00 à 00:30 le lendemain (traverse minuit)
            _ev(i := i + 1, t(23), 90, {"app": "EldenRing.exe", "title": "ELDEN RING"}),
        ]
        web += [
            _ev(
                i := i + 1,
                t(11),
                40,
                {
                    "url": "https://www.youtube.com/watch?v=abc",
                    "title": "Vidéo",
                    "audible": True,
                    "incognito": False,
                },
            ),
            _ev(
                i := i + 1,
                t(11, 40),
                20,
                {
                    "url": "https://github.com/x/y",
                    "title": "repo",
                    "audible": False,
                    "incognito": False,
                },
            ),
            # Onglet YouTube pendant le jeu : ne compte PAS (navigateur pas au premier plan)
            _ev(
                i := i + 1,
                t(23),
                60,
                {
                    "url": "https://www.youtube.com/watch?v=zzz",
                    "title": "bg",
                    "audible": True,
                    "incognito": False,
                },
            ),
        ]
        # Présent 09:00-11:50, absent 11:50-12:00, présent 23:00-00:30
        afk += [
            _ev(i := i + 1, t(9), 170, {"status": "not-afk"}),
            _ev(i := i + 1, t(11, 50), 10, {"status": "afk"}),
            _ev(i := i + 1, t(23), 90, {"status": "not-afk"}),
        ]
    return {
        f"aw-watcher-window_{HOST}": {
            "meta": {
                "type": "currentwindow",
                "client": "aw-watcher-window",
                "hostname": HOST,
            },
            "events": win,
        },
        f"aw-watcher-afk_{HOST}": {
            "meta": {"type": "afkstatus", "client": "aw-watcher-afk", "hostname": HOST},
            "events": afk,
        },
        f"aw-watcher-web-chrome_{HOST}": {
            "meta": {
                "type": "web.tab.current",
                "client": "aw-client-web",
                "hostname": HOST,
            },
            "events": web,
        },
    }


def _ts(v: str) -> datetime:
    return datetime.fromisoformat(v)


def make_handler(dataset: dict[str, dict]):
    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *a):  # silencieux
            pass

        def _json(self, obj, code=200):
            body = json.dumps(obj).encode()
            self.send_response(code)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def do_GET(self):
            u = urlparse(self.path)
            q = {k: v[0] for k, v in parse_qs(u.query).items()}
            parts = [unquote(p) for p in u.path.strip("/").split("/")]
            if parts == ["api", "0", "info"]:
                return self._json({"hostname": HOST, "version": "fake"})
            if parts == ["api", "0", "buckets"]:
                return self._json({b: {"id": b, **v["meta"]} for b, v in dataset.items()})
            if len(parts) == 5 and parts[:3] == ["api", "0", "buckets"] and parts[4] == "events":
                evs = dataset[parts[3]]["events"]
                start, end = _ts(q["start"]), _ts(q["end"])
                out = [
                    e
                    for e in evs
                    if _ts(e["timestamp"]) < end
                    and _ts(e["timestamp"]) + timedelta(seconds=e["duration"]) > start
                ]
                return self._json(out)
            return self._json({"message": "not found"}, 404)

    return Handler


def serve(days: list[date], port: int = 0) -> tuple[ThreadingHTTPServer, str]:
    server = ThreadingHTTPServer(("127.0.0.1", port), make_handler(build_dataset(days)))
    threading.Thread(target=server.serve_forever, daemon=True).start()
    return server, f"http://127.0.0.1:{server.server_address[1]}"


if __name__ == "__main__":
    port = int(sys.argv[1]) if len(sys.argv) > 1 else 5666
    today = datetime.now(PARIS).date()
    _, url = serve([today - timedelta(days=k) for k in range(1, 8)], port)
    print(f"Faux ActivityWatch sur {url} (7 derniers jours). Ctrl+C pour arrêter.")
    threading.Event().wait()
