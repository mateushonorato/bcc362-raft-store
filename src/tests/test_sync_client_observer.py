"""
src/tests/test_sync_client_observer.py — Testes nas bordas públicas de node.py, client.py e observer.py
BCC362 — Sistemas Distribuídos | UFOP
"""

import json
import sys
import threading
import time
import unittest
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from unittest import mock

SRC_DIR = str(Path(__file__).resolve().parent.parent / "cluster")
if SRC_DIR not in sys.path:
    sys.path.insert(0, SRC_DIR)

import client as client_mod
import node as node_mod
import observer as observer_mod


def _start_stub_http(handler_cls) -> tuple[ThreadingHTTPServer, str]:
    srv = ThreadingHTTPServer(("127.0.0.1", 0), handler_cls)
    t = threading.Thread(target=srv.serve_forever, daemon=True)
    t.start()
    return srv, f"http://127.0.0.1:{srv.server_address[1]}"


def _stop_srv(srv: ThreadingHTTPServer) -> None:
    srv.shutdown()
    srv.server_close()


def _http_json(method: str, url: str, payload: dict | None = None) -> tuple[int, dict]:
    body = json.dumps(payload).encode("utf-8") if payload is not None else None
    headers = {"Content-Type": "application/json"} if payload is not None else {}
    req = urllib.request.Request(url, data=body, headers=headers, method=method)
    with urllib.request.urlopen(req, timeout=3.0) as resp:
        return resp.status, json.loads(resp.read().decode("utf-8"))


class TestNodeStoreSeam(unittest.TestCase):
    def setUp(self):
        self.orig = {
            "STORE_URLS": list(node_mod.STORE_URLS),
            "STORE_PREFERRED_URL": node_mod.STORE_PREFERRED_URL,
            "STORE_WRITE_TIMEOUT": node_mod.STORE_WRITE_TIMEOUT,
            "OBSERVER_URL": node_mod.OBSERVER_URL,
            "DASHBOARD_URL": node_mod.DASHBOARD_URL,
            "SYNC_ENABLED": node_mod.SYNC_ENABLED,
            "SIMULATE_CS_SLEEP": node_mod.SIMULATE_CS_SLEEP,
        }
        node_mod.DASHBOARD_URL = ""
        node_mod.SYNC_ENABLED = True
        node_mod.SIMULATE_CS_SLEEP = False
        node_mod.STORE_WRITE_TIMEOUT = 1.5
        self.servers: list[ThreadingHTTPServer] = []

        # Inicia um Observer real para capturar eventos BEGIN / END emitidos por node.py
        observer_mod.DASHBOARD_URL = ""
        self.obs_srv, self.obs_url = _start_stub_http(observer_mod.ObserverHandler)
        self.servers.append(self.obs_srv)
        _http_json("POST", f"{self.obs_url}/reset", {})
        node_mod.OBSERVER_URL = self.obs_url

        self.sync_node = node_mod.NaimiTrehelNode()
        with self.sync_node.state_lock:
            self.sync_node.father = None
            self.sync_node.has_token = True
            self.sync_node.token_event.set()
            self.sync_node.next_queue.clear()
            self.sync_node.requesting = False

    def tearDown(self):
        for srv in reversed(self.servers):
            _stop_srv(srv)
        for k, v in self.orig.items():
            setattr(node_mod, k, v)

    def _make_store_stub(self, responder):
        class _StoreStub(BaseHTTPRequestHandler):
            def log_message(self, format, *args):
                return

            def do_POST(self):
                ln = int(self.headers.get("Content-Length", 0))
                data = json.loads(self.rfile.read(ln).decode("utf-8")) if ln > 0 else {}
                code, raw_body = responder(self.path, data)
                body = raw_body if isinstance(raw_body, bytes) else json.dumps(raw_body).encode("utf-8")
                self.send_response(code)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

        srv, url = _start_stub_http(_StoreStub)
        self.servers.append(srv)
        return url

    def test_write_to_store_follows_307_redirect_and_updates_leader_hint(self):
        calls: list[str] = []

        def leader_resp(_path, data):
            calls.append("leader")
            return 200, {
                "status": "COMMITTED",
                "served_by": "store2",
                "term": 2,
                "log_index": 4,
                "r_value": 1,
                "deduplicated": False,
                "replicas_acked": 2,
                "cluster_size": 3,
            }

        leader_url = self._make_store_stub(leader_resp)

        def follower_resp(_path, _data):
            calls.append("follower")
            return 307, {"status": "NOT_LEADER", "leader_id": "store2", "leader_url": leader_url}

        follower_url = self._make_store_stub(follower_resp)

        node_mod.STORE_URLS = [follower_url, leader_url]
        node_mod.STORE_PREFERRED_URL = follower_url
        self.sync_node.store_leader_hint = follower_url

        code, resp = self.sync_node.write_to_store("R", "req-307", "c1", 1)
        self.assertEqual(code, 200)
        self.assertEqual(resp["status"], "COMMITTED")
        self.assertEqual(calls, ["follower", "leader"])
        self.assertEqual(self.sync_node.store_leader_hint, leader_url)

    def test_write_to_store_503_cooldown_failover_to_healthy_peer(self):
        broken_url = self._make_store_stub(
            lambda _p, _d: (503, {"status": "UNKNOWN", "reason": "COMMIT_TIMEOUT_NO_QUORUM"})
        )
        healthy_url = self._make_store_stub(
            lambda _p, _d: (
                200,
                {"status": "COMMITTED", "served_by": "store2", "term": 3, "log_index": 2, "r_value": 1},
            )
        )

        node_mod.STORE_URLS = [broken_url, healthy_url]
        node_mod.STORE_PREFERRED_URL = broken_url
        self.sync_node.store_leader_hint = broken_url

        before = time.monotonic()
        code, resp = self.sync_node.write_to_store("R", "req-503", "c1", 1)
        self.assertEqual(code, 200)
        self.assertEqual(resp["served_by"], "store2")
        self.assertGreater(self.sync_node.store_cooldown_until.get(broken_url, 0.0), before)
        self.assertEqual(self.sync_node.store_leader_hint, healthy_url)

    def test_write_to_store_409_stale_fencing_returns_immediately_without_retry(self):
        calls: list[str] = []

        def first_resp(_p, _d):
            calls.append("first")
            return 409, {"status": "STALE_FENCING_TOKEN", "fencing_token": 1, "max_fencing_token": 4}

        def second_resp(_p, _d):
            calls.append("second")
            return 200, {"status": "COMMITTED"}

        u1 = self._make_store_stub(first_resp)
        u2 = self._make_store_stub(second_resp)
        node_mod.STORE_URLS = [u1, u2]
        node_mod.STORE_PREFERRED_URL = u1
        self.sync_node.store_leader_hint = u1

        code, resp = self.sync_node.write_to_store("R", "req-409", "c1", 1)
        self.assertEqual(code, 409)
        self.assertEqual(resp["status"], "STALE_FENCING_TOKEN")
        self.assertEqual(calls, ["first"])

    def test_handle_client_write_notifies_observer_end_and_releases_mutex_when_store_malformed(self):
        # Store devolve JSON array inválido ([]) com status 307: deve degradar para 504 UNKNOWN,
        # notificar END ao Observer e liberar o mutex sem travar o nó Sync.
        node_mod.STORE_WRITE_TIMEOUT = 0.2
        bad_store = self._make_store_stub(lambda _p, _d: (307, b"[]"))
        node_mod.STORE_URLS = [bad_store]
        node_mod.STORE_PREFERRED_URL = bad_store
        self.sync_node.store_leader_hint = bad_store

        code, resp = self.sync_node.handle_client_write("R", "req-malformed", client_id="c1")
        self.assertEqual(code, 504)
        self.assertEqual(resp["status"], "UNKNOWN")

        self.assertFalse(self.sync_node.requesting)
        _, stats = _http_json("GET", f"{self.obs_url}/stats")
        self.assertEqual(stats["active_now"], [])
        self.assertEqual(stats["total_completed"], 1)

    def test_notify_observer_caps_retries_and_does_not_block_long(self):
        orig_retries = node_mod.OBSERVER_NOTIFY_RETRIES
        orig_timeout = node_mod.OBSERVER_NOTIFY_TIMEOUT
        orig_backoff = node_mod.OBSERVER_NOTIFY_BACKOFF
        try:
            self.assertLessEqual(orig_retries, 3)
            node_mod.OBSERVER_NOTIFY_TIMEOUT = 0.05
            node_mod.OBSERVER_NOTIFY_BACKOFF = 0.01
            node_mod.OBSERVER_URL = "http://127.0.0.1:9"
            with mock.patch.object(node_mod.urllib.request, "urlopen", side_effect=OSError("conn refused")) as m_open:
                t0 = time.monotonic()
                self.sync_node.notify_observer("END", "req-obs-fail")
                elapsed = time.monotonic() - t0
            self.assertEqual(m_open.call_count, node_mod.OBSERVER_NOTIFY_RETRIES)
            self.assertLess(elapsed, 0.5)
        finally:
            node_mod.OBSERVER_NOTIFY_RETRIES = orig_retries
            node_mod.OBSERVER_NOTIFY_TIMEOUT = orig_timeout
            node_mod.OBSERVER_NOTIFY_BACKOFF = orig_backoff

    def test_handle_client_write_local_dedup_short_circuits_and_override_bypasses(self):
        node_mod.STORE_WRITE_TIMEOUT = 0.25
        store_calls: list[dict] = []
        state = {"force_503": True}

        def store_resp(_path, data):
            store_calls.append(data)
            if state["force_503"]:
                return 503, {"status": "UNKNOWN", "reason": "CRASHED_BEFORE_ACK"}
            return 200, {
                "status": "COMMITTED",
                "served_by": "store1",
                "term": 2,
                "log_index": len(store_calls),
                "r_value": len(store_calls),
                "deduplicated": False,
                "replicas_acked": 2,
                "cluster_size": 3,
            }

        s_url = self._make_store_stub(store_resp)
        node_mod.STORE_URLS = [s_url]
        node_mod.STORE_PREFERRED_URL = s_url
        self.sync_node.store_leader_hint = s_url

        # 1a tentativa falha no Store -> NÃO popula recent_committed, logo retry alcança o Store
        code_fail, _ = self.sync_node.handle_client_write("R", "req-m2b", client_id="c1")
        self.assertEqual(code_fail, 504)
        self.assertNotIn("req-m2b", self.sync_node.recent_committed)

        state["force_503"] = False
        calls_before_ok = len(store_calls)
        code1, resp1 = self.sync_node.handle_client_write("R", "req-m2b", client_id="c1")
        self.assertEqual(code1, 200)
        self.assertEqual(resp1["status"], "COMMITTED")
        self.assertEqual(len(store_calls), calls_before_ok + 1)

        # Retry do mesmo request_id após commit conhecido deve responder via dedup local sem ir ao Store
        code2, resp2 = self.sync_node.handle_client_write("R", "req-m2b", client_id="c1")
        self.assertEqual(code2, 200)
        self.assertTrue(resp2["deduplicated"])
        self.assertTrue(resp2["local_dedup"])
        self.assertEqual(len(store_calls), calls_before_ok + 1)

        # Teste com override_fencing_token ignora cache local e vai até o Store
        code3, _ = self.sync_node.handle_client_write(
            "R", "req-m2b", client_id="fencing-test", override_fencing_token=1
        )
        self.assertEqual(code3, 200)
        self.assertEqual(len(store_calls), calls_before_ok + 2)


class TestClientAndObserverSeam(unittest.TestCase):
    def setUp(self):
        self.orig = {
            "TARGET_URL": client_mod.TARGET_URL,
            "OBSERVER_URL": client_mod.OBSERVER_URL,
            "CLIENT_ID": client_mod.CLIENT_ID,
            "CLIENT_TIMEOUT": client_mod.CLIENT_TIMEOUT,
            "CLIENT_MAX_RETRIES": client_mod.CLIENT_MAX_RETRIES,
            "RETRY_BASE_DELAY": client_mod.RETRY_BASE_DELAY,
            "RETRY_MAX_DELAY": client_mod.RETRY_MAX_DELAY,
            "CLIENT_LOG_DIR": client_mod.CLIENT_LOG_DIR,
        }
        observer_mod.DASHBOARD_URL = ""
        self.obs_srv, self.obs_url = _start_stub_http(observer_mod.ObserverHandler)
        _http_json("POST", f"{self.obs_url}/reset", {})
        self.servers: list[ThreadingHTTPServer] = [self.obs_srv]

        client_mod.OBSERVER_URL = self.obs_url
        client_mod.CLIENT_ID = "testclient"
        client_mod.CLIENT_LOG_DIR = ""
        client_mod.CLIENT_TIMEOUT = 2.0
        client_mod.RETRY_BASE_DELAY = 0.02
        client_mod.RETRY_MAX_DELAY = 0.05

    def tearDown(self):
        for srv in reversed(self.servers):
            _stop_srv(srv)
        for k, v in self.orig.items():
            setattr(client_mod, k, v)

    def _start_sync_stub(self, handler_fn):
        class _SyncStub(BaseHTTPRequestHandler):
            def log_message(self, format, *args):
                return

            def do_POST(self):
                ln = int(self.headers.get("Content-Length", 0))
                data = json.loads(self.rfile.read(ln).decode("utf-8")) if ln > 0 else {}
                code, payload = handler_fn(data)
                body = json.dumps(payload).encode("utf-8")
                self.send_response(code)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

        srv, url = _start_stub_http(_SyncStub)
        self.servers.append(srv)
        return url

    def test_client_preserves_request_id_and_records_dedup_report_in_observer(self):
        seen_ids: list[str] = []

        def sync_resp(data):
            seen_ids.append(data["request_id"])
            if len(seen_ids) == 1:
                return 503, {"status": "UNKNOWN", "reason": "LEADER_CRASHED"}
            return 200, {
                "status": "COMMITTED",
                "deduplicated": True,
                "r_value": 1,
                "term": 2,
                "log_index": 3,
                "store_leader": "store2",
            }

        client_mod.TARGET_URL = self._start_sync_stub(sync_resp)
        client_mod.CLIENT_MAX_RETRIES = 3

        final_rec = client_mod.execute_request_with_retries(1)
        self.assertEqual(final_rec["outcome"], "COMMITTED")
        self.assertEqual(seen_ids, ["testclient-001", "testclient-001"])

        _, rep = _http_json("GET", f"{self.obs_url}/audit/report")
        self.assertEqual(rep["summary"]["committed"], 1)
        self.assertEqual(rep["summary"]["total_attempts"], 2)
        self.assertEqual(rep["summary"]["total_retries"], 1)
        self.assertEqual(rep["summary"]["client_dedup_hits"], 1)

    def test_client_classifies_http_200_unknown_status_as_unknown_not_not_applied(self):
        client_mod.TARGET_URL = self._start_sync_stub(
            lambda _d: (200, {"status": "UNKNOWN", "reason": "INDETERMINATE"})
        )
        client_mod.CLIENT_MAX_RETRIES = 1

        final_rec = client_mod.execute_request_with_retries(7)
        self.assertEqual(final_rec["outcome"], "UNKNOWN")

    def test_observer_tracks_serialized_vs_overlapping_critical_sections(self):
        _http_json("POST", f"{self.obs_url}/event", {"event": "BEGIN", "node_id": "node1", "request_id": "r1"})
        _http_json("POST", f"{self.obs_url}/event", {"event": "END", "node_id": "node1", "request_id": "r1"})
        _http_json("POST", f"{self.obs_url}/event", {"event": "BEGIN", "node_id": "node2", "request_id": "r2"})
        _http_json("POST", f"{self.obs_url}/event", {"event": "END", "node_id": "node2", "request_id": "r2"})

        _, s1 = _http_json("GET", f"{self.obs_url}/stats")
        self.assertEqual(s1["overlap_events"], 0)
        self.assertEqual(s1["total_completed"], 2)
        self.assertEqual(s1["max_concurrent"], 1)

        # Sobreposição explícita deve disparar overlap_events == 1 e max_concurrent == 2
        _http_json("POST", f"{self.obs_url}/event", {"event": "BEGIN", "node_id": "node1", "request_id": "r3"})
        _http_json("POST", f"{self.obs_url}/event", {"event": "BEGIN", "node_id": "node2", "request_id": "r4"})
        _, s2 = _http_json("GET", f"{self.obs_url}/stats")
        self.assertEqual(s2["overlap_events"], 1)
        self.assertEqual(s2["max_concurrent"], 2)


if __name__ == "__main__":
    unittest.main()
