"""
tests/test_raft.py — Testes Unitários e de Integração do Cluster Store Raft e Verificador
BCC362 — Sistemas Distribuídos | UFOP
"""

import json
import os
import shutil
import tempfile
import threading
import time
import unittest
import urllib.error
import urllib.request
from http.server import ThreadingHTTPServer

from store import RaftStoreNode, make_store_handler
from verifier import verify_from_snapshots


def _post_json(url: str, payload: dict, timeout: float = 4.0) -> tuple[int, dict]:
    body = json.dumps(payload).encode("utf-8")
    req = urllib.request.Request(
        url,
        data=body,
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return resp.status, json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as e:
        try:
            raw = e.read().decode("utf-8", errors="replace")
            return e.code, (json.loads(raw) if raw else {})
        finally:
            e.close()


def _get_json(url: str, timeout: float = 3.0) -> tuple[int, dict]:
    try:
        with urllib.request.urlopen(url, timeout=timeout) as resp:
            return resp.status, json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as e:
        try:
            raw = e.read().decode("utf-8", errors="replace")
            return e.code, (json.loads(raw) if raw else {})
        finally:
            e.close()


class TestRaftUnit(unittest.TestCase):
    def setUp(self):
        self.tmpdir = tempfile.mkdtemp(prefix="raft_unit_")
        self.peers = {
            "store1": "http://127.0.0.1:17001",
            "store2": "http://127.0.0.1:17002",
            "store3": "http://127.0.0.1:17003",
        }

    def tearDown(self):
        shutil.rmtree(self.tmpdir, ignore_errors=True)

    def _make_node(self, sid="store1"):
        return RaftStoreNode(
            store_id=sid,
            port=17001,
            data_dir=self.tmpdir,
            peers=self.peers,
            dashboard_url="",
            heartbeat_ms=50,
            election_min_ms=150,
            election_max_ms=280,
            rpc_timeout_ms=200,
            commit_timeout_s=2.0,
        )

    def test_request_vote_log_up_to_date_restriction(self):
        node = self._make_node("store1")
        # Coloca uma entrada no termo 2 no log local
        node.current_term = 2
        node.log = [
            {"index": 1, "term": 1, "type": "NOOP"},
            {"index": 2, "term": 2, "type": "WRITE", "request_id": "c1-001"},
        ]

        # Candidato com termo menor de log (term 1, mesmo índice maior) deve ser rejeitado
        r1 = node.handle_request_vote(
            {"term": 3, "candidate_id": "store2", "last_log_index": 5, "last_log_term": 1}
        )
        self.assertFalse(r1["vote_granted"])
        self.assertEqual(node.current_term, 3)

        # Mesmo termo de log (2), índice menor (1 < 2) deve ser rejeitado
        r2 = node.handle_request_vote(
            {"term": 3, "candidate_id": "store2", "last_log_index": 1, "last_log_term": 2}
        )
        self.assertFalse(r2["vote_granted"])

        # Mesmo termo de log (2) e índice >= 2 deve ganhar voto
        r3 = node.handle_request_vote(
            {"term": 3, "candidate_id": "store2", "last_log_index": 2, "last_log_term": 2}
        )
        self.assertTrue(r3["vote_granted"])

        # Segundo candidato no mesmo termo deve ser rejeitado (voted_for já é store2)
        r4 = node.handle_request_vote(
            {"term": 3, "candidate_id": "store3", "last_log_index": 10, "last_log_term": 3}
        )
        self.assertFalse(r4["vote_granted"])

    def test_append_entries_conflict_truncation_and_persistence(self):
        node = self._make_node("store1")
        node.current_term = 1
        node.log = [
            {"index": 1, "term": 1, "type": "NOOP"},
            {"index": 2, "term": 1, "type": "WRITE", "request_id": "orphan-req"},
        ]
        # Persiste manualmente antes do conflito
        from store import atomic_rewrite_jsonl

        atomic_rewrite_jsonl(node.log_path, node.log)

        # Líder no termo 2 envia entradas que divergem no índice 2 (term 2 != term 1)
        resp = node.handle_append_entries(
            {
                "term": 2,
                "leader_id": "store2",
                "prev_log_index": 1,
                "prev_log_term": 1,
                "entries": [
                    {"index": 2, "term": 2, "type": "NOOP", "leader_id": "store2"},
                    {
                        "index": 3,
                        "term": 2,
                        "type": "WRITE",
                        "request_id": "c1-001",
                        "client_id": "c1",
                        "sync_node": "node1",
                        "fencing_token": 1,
                    },
                ],
                "leader_commit": 3,
            }
        )
        self.assertTrue(resp["success"])
        self.assertEqual(len(node.log), 3)
        self.assertEqual(node.log[1]["type"], "NOOP")
        self.assertEqual(node.log[2]["request_id"], "c1-001")
        self.assertEqual(node.log_conflicts_resolved, 1)
        self.assertEqual(node.counter, 1)

        # Simula restart recarregando do disco
        reloaded = self._make_node("store1")
        self.assertEqual(reloaded.current_term, 2)
        self.assertEqual(len(reloaded.log), 3)
        self.assertEqual(reloaded.log[2]["request_id"], "c1-001")

    def test_state_machine_atomic_dedup_and_fencing(self):
        node = self._make_node("store1")
        node.current_term = 2
        # Mesmo se um request_id aparecer em dois índices distintos no log,
        # a máquina de estados deve incrementar R apenas 1 vez!
        node.log = [
            {"index": 1, "term": 1, "type": "NOOP"},
            {
                "index": 2,
                "term": 1,
                "type": "WRITE",
                "request_id": "client1-001",
                "client_id": "client1",
                "sync_node": "node1",
                "fencing_token": 5,
            },
            {
                "index": 3,
                "term": 2,
                "type": "WRITE",
                "request_id": "client1-001",
                "client_id": "client1",
                "sync_node": "node1",
                "fencing_token": 6,
            },
            {
                "index": 4,
                "term": 2,
                "type": "WRITE",
                "request_id": "client2-001",
                "client_id": "client2",
                "sync_node": "node2",
                "fencing_token": 4,  # fencing antigo < 5 -> rejeitado!
            },
            {
                "index": 5,
                "term": 2,
                "type": "WRITE",
                "request_id": "client1-001",
                "client_id": "client1",
                "sync_node": "node1",
                "fencing_token": 3,  # reenvio de pedido já aplicado mesmo com fencing menor -> idempotente!
            },
        ]
        node.commit_index = 5
        node._apply_committed_locked()

        self.assertEqual(node.counter, 1)
        self.assertEqual(len(node.history), 1)
        self.assertEqual(node.history[0]["request_id"], "client1-001")
        self.assertEqual(node.dedup_hits, 2)
        self.assertEqual(node.fencing_rejections, 1)
        self.assertEqual(node.max_fencing_token, 5)

    def test_verifier_classifications_and_anomalies(self):
        obs = {"overlap_events": 0, "max_concurrent": 1, "total_completed": 3}
        audit = {
            "final_by_request": {
                "c1-001": {"outcome": "COMMITTED", "attempts": 1, "latency_ms": 12.0},
                "c2-001": {"outcome": "COMMITTED", "attempts": 2, "latency_ms": 50.0, "deduplicated": True},
                "c3-001": {"outcome": "UNKNOWN", "attempts": 3, "latency_ms": 1200.0},
                "c4-001": {"outcome": "STALE_FENCING_TOKEN", "attempts": 1, "latency_ms": 8.0},
            },
            "attempts": [],
        }
        hist = [
            {"request_id": "c1-001"},
            {"request_id": "c2-001"},
            {"request_id": "c3-001"},
        ]
        replicas = {
            "store1": {"store_id": "store1", "role": "LEADER", "term": 2, "commit_index": 4, "last_applied": 4, "counter": 3, "history": hist},
            "store2": {"store_id": "store2", "role": "FOLLOWER", "term": 2, "commit_index": 4, "last_applied": 4, "counter": 3, "history": hist},
            "store3": {"store_id": "store3", "role": "FOLLOWER", "term": 2, "commit_index": 4, "last_applied": 4, "counter": 3, "history": hist},
        }
        rep = verify_from_snapshots(obs, audit, replicas, total_cluster_replicas=3)
        self.assertTrue(rep["passed"])
        self.assertEqual(rep["classification_counts"]["applied_once"], 2)
        self.assertEqual(rep["classification_counts"]["applied_multiple"], 0)
        self.assertEqual(rep["classification_counts"]["not_applied"], 1)
        self.assertEqual(rep["classification_counts"]["unknown"], 1)
        self.assertEqual(rep["unknown_breakdown"]["present_in_r"], 1)
        self.assertEqual(rep["lost_confirmed_count"], 0)

        # Caso de falha: pedido duplicado em uma réplica
        bad_replicas = dict(replicas)
        bad_replicas["store1"] = {
            "store_id": "store1",
            "role": "LEADER",
            "term": 2,
            "commit_index": 5,
            "last_applied": 5,
            "counter": 4,
            "history": hist + [{"request_id": "c2-001"}],
        }
        bad_rep = verify_from_snapshots(obs, audit, bad_replicas, total_cluster_replicas=3)
        self.assertFalse(bad_rep["passed"])
        self.assertEqual(bad_rep["classification_counts"]["applied_multiple"], 1)


class TestRaftLocalClusterIntegration(unittest.TestCase):
    def setUp(self):
        self.tmpdir = tempfile.mkdtemp(prefix="raft_cluster_")
        self.servers: dict[str, ThreadingHTTPServer] = {}
        self.nodes: dict[str, RaftStoreNode] = {}
        self.threads: dict[str, threading.Thread] = {}

        # Cria 3 servidores em portas efêmeras (bind 0 -> descobre porta real)
        raw_servers = {}
        self.peers = {}
        for sid in ("store1", "store2", "store3"):
            srv = ThreadingHTTPServer(("127.0.0.1", 0), lambda *a: None)
            port = srv.server_address[1]
            raw_servers[sid] = (srv, port)
            self.peers[sid] = f"http://127.0.0.1:{port}"

        for sid, (srv, port) in raw_servers.items():
            self._start_node(sid, port, existing_server=srv)

    def _start_node(self, sid: str, port: int, existing_server=None):
        node = RaftStoreNode(
            store_id=sid,
            port=port,
            data_dir=self.tmpdir,
            peers=self.peers,
            dashboard_url="",
            heartbeat_ms=50,
            election_min_ms=160,
            election_max_ms=300,
            rpc_timeout_ms=200,
            commit_timeout_s=2.0,
        )
        handler = make_store_handler(node)
        if existing_server is not None:
            srv = existing_server
            srv.RequestHandlerClass = handler
        else:
            srv = ThreadingHTTPServer(("127.0.0.1", port), handler)
        node.start()
        t = threading.Thread(target=srv.serve_forever, daemon=True)
        t.start()
        self.nodes[sid] = node
        self.servers[sid] = srv
        self.threads[sid] = t

    def _stop_node(self, sid: str):
        node = self.nodes.pop(sid, None)
        srv = self.servers.pop(sid, None)
        if node:
            node.stop()
        if srv:
            srv.shutdown()
            srv.server_close()

    def tearDown(self):
        for sid in list(self.nodes.keys()):
            self._stop_node(sid)
        shutil.rmtree(self.tmpdir, ignore_errors=True)

    def _wait_leader(self, exclude: set[str] | None = None, timeout: float = 4.0) -> str:
        exclude = exclude or set()
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            leaders = []
            for sid, url in self.peers.items():
                if sid in exclude or sid not in self.nodes:
                    continue
                code, st = _get_json(f"{url}/store/status", timeout=0.5)
                if code == 200 and st.get("role") == "LEADER":
                    leaders.append((st.get("term", 0), sid))
            if leaders:
                leaders.sort(reverse=True)
                return leaders[0][1]
            time.sleep(0.05)
        self.fail("Nenhum líder Raft foi eleito dentro do timeout")

    def test_election_writes_failover_dedup_and_reintegration(self):
        leader = self._wait_leader()

        # Escreve em um follower e verifica 307 NOT_LEADER redirecionando ao líder
        followers = [s for s in self.peers if s != leader]
        code, redir = _post_json(
            f"{self.peers[followers[0]]}/store/write",
            {"request_id": "c1-001", "client_id": "c1", "sync_node": "node1", "fencing_token": 1},
        )
        self.assertEqual(code, 307)
        self.assertEqual(redir["leader_id"], leader)

        # Escrita real no líder
        code, w1 = _post_json(
            f"{self.peers[leader]}/store/write",
            {"request_id": "c1-001", "client_id": "c1", "sync_node": "node1", "fencing_token": 1},
        )
        self.assertEqual(code, 200)
        self.assertEqual(w1["status"], "COMMITTED")
        self.assertEqual(w1["r_value"], 1)

        # Leitura linearizável vs local
        code_r, rd = _get_json(f"{self.peers[leader]}/store/read?mode=linearizable")
        self.assertEqual(code_r, 200)
        self.assertEqual(rd["counter"], 1)

        # Derruba o líder (simula crash) e espera novo líder
        old_leader = leader
        old_port = self.servers[old_leader].server_address[1]
        self._stop_node(old_leader)

        new_leader = self._wait_leader(exclude={old_leader})
        self.assertNotEqual(new_leader, old_leader)

        # Reenvia mesmo request_id -> deve acionar deduplicação atômica sem incrementar R!
        code_dup, w_dup = _post_json(
            f"{self.peers[new_leader]}/store/write",
            {"request_id": "c1-001", "client_id": "c1", "sync_node": "node1", "fencing_token": 2},
        )
        self.assertEqual(code_dup, 200)
        self.assertTrue(w_dup["deduplicated"])
        self.assertEqual(w_dup["r_value"], 1)

        # Nova escrita com fencing token antigo (< 1 não, usamos fencing=1 mas max_fencing_token=1;
        # primeiro escreve com fencing=5 e depois tenta fencing=3!)
        code2, w2 = _post_json(
            f"{self.peers[new_leader]}/store/write",
            {"request_id": "c2-001", "client_id": "c2", "sync_node": "node2", "fencing_token": 5},
        )
        self.assertEqual(code2, 200)
        self.assertEqual(w2["r_value"], 2)

        code_stale, w_stale = _post_json(
            f"{self.peers[new_leader]}/store/write",
            {"request_id": "c3-001", "client_id": "c3", "sync_node": "node3", "fencing_token": 3},
        )
        self.assertEqual(code_stale, 409)
        self.assertEqual(w_stale["status"], "STALE_FENCING_TOKEN")

        # Reintegra o antigo líder e aguarda convergência total
        self._start_node(old_leader, old_port)
        deadline = time.monotonic() + 3.0
        converged = False
        while time.monotonic() < deadline:
            states = []
            for sid, url in self.peers.items():
                c, st = _get_json(f"{url}/store/state")
                if c == 200:
                    states.append(st)
            if len(states) == 3 and all(s["counter"] == 2 and len(s["history"]) == 2 for s in states):
                converged = True
                break
            time.sleep(0.1)
        self.assertTrue(converged)

    def test_log_conflict_resolution_after_unreplicated_leader_crash(self):
        leader = self._wait_leader()
        # Escreve 1 entrada válida antes do conflito
        code, w1 = _post_json(
            f"{self.peers[leader]}/store/write",
            {"request_id": "c1-001", "client_id": "c1", "sync_node": "node1", "fencing_token": 1},
        )
        self.assertEqual(code, 200)

        # Insere entrada não replicada apenas no WAL do líder atual (como em replicate_to_n=0) e derruba-o
        leader_node = self.nodes[leader]
        old_port = self.servers[leader].server_address[1]
        from store import append_jsonl

        with leader_node.lock:
            orphan_idx = len(leader_node.log) + 1
            orphan_entry = {
                "index": orphan_idx,
                "term": leader_node.current_term,
                "type": "WRITE",
                "request_id": "c1-002-orphan",
                "client_id": "c1",
                "sync_node": "node1",
                "fencing_token": 2,
                "leader_id": leader,
            }
            leader_node.log.append(orphan_entry)
            append_jsonl(leader_node.log_path, [orphan_entry])
        self._stop_node(leader)

        # Novo líder é eleito e escreve NOOP + c1-002-real no termo seguinte
        new_leader = self._wait_leader(exclude={leader})
        code2, w2 = _post_json(
            f"{self.peers[new_leader]}/store/write",
            {"request_id": "c1-002-real", "client_id": "c1", "sync_node": "node1", "fencing_token": 2},
        )
        self.assertEqual(code2, 200)
        self.assertEqual(w2["r_value"], 2)

        # Reintegra o antigo líder: ele deve detectar/truncar a entrada órfã e convergir!
        self._start_node(leader, old_port)
        deadline = time.monotonic() + 3.0
        reconciled = False
        while time.monotonic() < deadline:
            c, st = _get_json(f"{self.peers[leader]}/store/state")
            if (
                c == 200
                and st["counter"] == 2
                and st.get("log_conflicts_resolved", 0) >= 1
                and [h["request_id"] for h in st["history"]] == ["c1-001", "c1-002-real"]
            ):
                reconciled = True
                break
            time.sleep(0.1)
        self.assertTrue(reconciled)

    def test_during_replication_pause_and_omission_partition_readindex(self):
        leader = self._wait_leader()
        followers = [s for s in self.peers if s != leader]

        # Escrita base antes da pausa controlada
        code1, w1 = _post_json(
            f"{self.peers[leader]}/store/write",
            {"request_id": "p-001", "client_id": "p", "sync_node": "node1", "fencing_token": 1},
        )
        self.assertEqual(code1, 200)
        self.assertEqual(w1["r_value"], 1)

        # Mantém janela longa de eleição durante a subetapa de pause controlado (250ms)
        # para validar atomicidade de replication_paused antes de failover por omissão.
        for n in self.nodes.values():
            with n.lock:
                n.election_min_s = 0.9
                n.election_max_s = 1.3
                n.election_timeout_s = 1.1

        # Arma during_replication em modo pause (rep=0): trava replicação antes dos followers
        code_h, resp_h = _post_json(
            f"{self.peers[leader]}/admin/fault",
            {
                "action": "set_hook",
                "hook": "during_replication",
                "mode": "pause",
                "pause_ms": 250,
                "replicate_to_n": 0,
                "trigger_after": 1,
            },
        )
        self.assertEqual(code_h, 200)
        self.assertEqual(resp_h["status"], "ok")

        write_res = {}

        def _bg_write():
            write_res["resp"] = _post_json(
                f"{self.peers[leader]}/store/write",
                {"request_id": "p-002", "client_id": "p", "sync_node": "node1", "fencing_token": 2},
                timeout=6.0,
            )

        t_wr = threading.Thread(target=_bg_write, daemon=True)
        t_wr.start()

        # Enquanto pausado, replication_paused fica True e nenhum seguidor recebe p-002
        paused_observed = False
        deadline = time.monotonic() + 2.0
        while time.monotonic() < deadline:
            if self.nodes[leader].replication_paused:
                paused_observed = True
                break
            time.sleep(0.01)
        self.assertTrue(paused_observed)
        time.sleep(0.06)
        for f in followers:
            _, st_f = _get_json(f"{self.peers[f]}/store/state")
            log_reqs = [e.get("request_id") for e in st_f.get("log", [])]
            self.assertNotIn("p-002", log_reqs)

        t_wr.join(timeout=5.0)
        self.assertIn("resp", write_res)
        self.assertEqual(write_res["resp"][0], 200)
        self.assertEqual(write_res["resp"][1]["r_value"], 2)
        self.assertFalse(self.nodes[leader].replication_paused)

        # Restaura timers rápidos para testar eleição e ReadIndex sob omissão simétrica
        for n in self.nodes.values():
            with n.lock:
                n.election_min_s = 0.16
                n.election_max_s = 0.30
                n.election_timeout_s = 0.22

        # Omissão simétrica isolando o líder atual
        _post_json(
            f"{self.peers[leader]}/admin/fault",
            {"action": "set_omission", "drop_peers": followers, "drop_rate": 0.0},
        )
        for f in followers:
            _post_json(
                f"{self.peers[f]}/admin/fault",
                {"action": "set_omission", "drop_peers": [leader], "drop_rate": 0.0},
            )

        # Maioria restante elege novo líder; antigo líder falha ReadIndex (503) sem split-brain
        new_leader = self._wait_leader(exclude={leader}, timeout=5.0)
        self.assertNotEqual(new_leader, leader)
        code_rd, rd_err = _get_json(f"{self.peers[leader]}/store/read?mode=linearizable")
        self.assertEqual(code_rd, 503)
        self.assertEqual(rd_err.get("reason"), "READ_INDEX_QUORUM_FAILED")

        # Cura partição e valida STEP_DOWN + convergência
        for sid in self.peers:
            _post_json(
                f"{self.peers[sid]}/admin/fault",
                {"action": "set_omission", "drop_peers": [], "drop_rate": 0.0},
            )

        conv = False
        deadline = time.monotonic() + 4.0
        while time.monotonic() < deadline:
            states = [_get_json(f"{self.peers[sid]}/store/state")[1] for sid in self.peers]
            if (
                all(s["counter"] == 2 for s in states)
                and self.nodes[leader].role == "FOLLOWER"
            ):
                conv = True
                break
            time.sleep(0.08)
        self.assertTrue(conv)


if __name__ == "__main__":
    unittest.main()
