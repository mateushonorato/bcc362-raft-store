"""Testes unitários das correções transversais de métricas e logs do Dashboard TP3."""

import asyncio
import importlib.util
import sys
import types
import unittest
from pathlib import Path
from unittest import mock


def _install_fastapi_stubs():
    """Cria stubs mínimos para importar dashboard.server sem exigir FastAPI instalado no host."""
    if "fastapi" in sys.modules:
        return

    fastapi_mod = types.ModuleType("fastapi")
    responses_mod = types.ModuleType("fastapi.responses")
    staticfiles_mod = types.ModuleType("fastapi.staticfiles")

    class _DummyApp:
        def __init__(self, *args, **kwargs):
            pass

        def mount(self, *args, **kwargs):
            pass

        def _noop_dec(self, *args, **kwargs):
            return lambda fn: fn

        get = post = delete = websocket = _noop_dec

    fastapi_mod.FastAPI = _DummyApp
    fastapi_mod.Request = object
    fastapi_mod.WebSocket = object
    fastapi_mod.WebSocketDisconnect = Exception
    responses_mod.HTMLResponse = lambda *a, **k: None
    responses_mod.JSONResponse = lambda *a, **k: {"status_code": k.get("status_code"), "content": k.get("content")}
    staticfiles_mod.StaticFiles = lambda *a, **k: None

    sys.modules["fastapi"] = fastapi_mod
    sys.modules["fastapi.responses"] = responses_mod
    sys.modules["fastapi.staticfiles"] = staticfiles_mod


def _load_dashboard_server():
    _install_fastapi_stubs()
    repo_root = Path(__file__).resolve().parent.parent.parent
    srv_path = repo_root / "src" / "dashboard" / "server.py"
    spec = importlib.util.spec_from_file_location("dashboard.server", srv_path)
    mod = importlib.util.module_from_spec(spec)
    assert spec and spec.loader
    spec.loader.exec_module(mod)
    return mod


class TestDashboardMetricsAndLogs(unittest.TestCase):
    def setUp(self):
        self.srv = _load_dashboard_server()
        self.srv._replica_dedup_prev.clear()
        self.srv._replica_fencing_prev.clear()
        self.srv._cs_begin_mono.clear()
        self.srv._full_wal_cache.clear()
        self.srv._store_action_last_mono.clear()
        self.srv._store_peers_cache_mono = 0.0
        self.srv._store_peers_cache_val = {}
        self.srv.cluster_state["store"].update(
            {
                "replicas": {},
                "leader_id": None,
                "term": 0,
                "r_counter": 0,
                "dedup_hits": 0,
                "fencing_rejections": 0,
                "max_fencing_token": 0,
                "converged": False,
                "recent_history": [],
                "last_verifier": None,
            }
        )
        self.srv.cluster_state["metrics"].update(
            {
                "total_messages": 0,
                "sync_messages": 0,
                "cs_entries": 0,
                "overlap_count": 0,
                "node_wait_times": {},
                "cs_durations_ms": [],
                "cs_timestamps": [],
            }
        )
        self.srv.cluster_state["recent_logs"].clear()
        self.srv.cluster_state["recent_timeline"].clear()

    def test_dedup_and_fencing_counters_do_not_drop_on_crash_or_restart(self):
        """Contadores monotônicos não zeram quando líder cai ou réplica reinicia."""
        self.srv.cluster_state["store"]["replicas"] = {
            "store1": {
                "store_id": "store1",
                "alive": True,
                "role": "LEADER",
                "term": 10,
                "counter": 12,
                "commit_index": 13,
                "last_applied": 13,
                "dedup_hits": 5,
                "fencing_rejections": 2,
                "max_fencing_token": 30,
            },
            "store2": {
                "store_id": "store2",
                "alive": True,
                "role": "FOLLOWER",
                "term": 10,
                "counter": 12,
                "commit_index": 13,
                "last_applied": 13,
                "dedup_hits": 0,
                "fencing_rejections": 0,
                "max_fencing_token": 30,
            },
        }
        self.srv._recompute_store_summary()
        self.assertEqual(self.srv.cluster_state["store"]["dedup_hits"], 5)
        self.assertEqual(self.srv.cluster_state["store"]["fencing_rejections"], 2)

        # store1 cai e store2 assume com 0 hits em memória
        self.srv.cluster_state["store"]["replicas"]["store1"]["alive"] = False
        self.srv.cluster_state["store"]["replicas"]["store2"]["role"] = "LEADER"
        self.srv._recompute_store_summary()
        self.assertEqual(self.srv.cluster_state["store"]["dedup_hits"], 5)
        self.assertEqual(self.srv.cluster_state["store"]["fencing_rejections"], 2)

        # store1 reinicia (memória zerada -> 0, depois +1 dedup)
        self.srv.cluster_state["store"]["replicas"]["store1"].update(
            {"alive": True, "dedup_hits": 0, "fencing_rejections": 0}
        )
        self.srv._recompute_store_summary()
        self.assertEqual(self.srv.cluster_state["store"]["dedup_hits"], 5)

        self.srv.cluster_state["store"]["replicas"]["store1"]["dedup_hits"] = 1
        self.srv._recompute_store_summary()
        self.assertEqual(self.srv.cluster_state["store"]["dedup_hits"], 6)
        self.assertEqual(self.srv.cluster_state["store"]["fencing_rejections"], 2)

    def test_election_log_spam_collapses_without_dropping_sync_events(self):
        """Spam consecutivo de ELECTION é condensado em 1 entrada preservando eventos Sync/UNKNOWN."""
        self.srv.append_dashboard_log("[node1] ENTER seção crítica (req=w-1, fence=5)", sender="node1")
        for term in range(10, 25):
            self.srv.append_dashboard_log(
                f"[store3] ELECTION term={term} (last_idx=10, last_term=9)",
                sender="store3",
            )
        self.srv.append_dashboard_log("[node1] ⚠️ UNKNOWN req=w-1 (NO_QUORUM)", sender="node1")

        logs = self.srv.cluster_state["recent_logs"]
        self.assertEqual(len(logs), 3)
        self.assertIn("UNKNOWN", logs[0]["msg"])
        self.assertIn("T10 → T24 (×15)", logs[1]["msg"])
        self.assertTrue(logs[1].get("election_collapsed"))
        self.assertIn("ENTER", logs[2]["msg"])

    def test_sync_messages_and_cs_duration_metrics(self):
        """sync_messages ignora eventos Raft/Observer e cs_durations_ms mede BEGIN -> END."""
        self.srv.update_cluster_state(
            {"type": "TOPOLOGY", "node_id": "node2", "edges": [{"from": "node2", "to": "node1"}]}
        )
        self.srv.update_cluster_state(
            {"type": "LOG", "node_id": "node2", "message": "[node2] REQUEST r-1 -> enviado para node1"}
        )
        self.srv.update_cluster_state(
            {"type": "LOG", "store_id": "store1", "node_id": "store1", "message": "[store1] APPEND_ENTRIES ok"}
        )
        self.srv.update_cluster_state({"type": "OBSERVER", "event": "BEGIN", "node_id": "node2"})
        self.srv.update_cluster_state({"type": "OBSERVER", "event": "END", "node_id": "node2"})

        metrics = self.srv.cluster_state["metrics"]
        self.assertEqual(metrics["sync_messages"], 2)
        self.assertEqual(metrics["total_messages"], 5)
        self.assertEqual(metrics["cs_entries"], 1)
        self.assertEqual(len(metrics["cs_durations_ms"]), 1)
        self.assertGreaterEqual(metrics["cs_durations_ms"][0], 0.0)

    def test_protected_log_retention_preserves_raft_and_fault_under_sync_flood(self):
        """Retenção protegida impede que enxurrada de logs Sync expulse eventos Raft e Falhas."""
        self.srv.append_dashboard_log("[store2] 👑 LÍDER ELEITO (term=4, noop_idx=12)", sender="store2")
        self.srv.append_dashboard_log("[store1] 💀 CRASH F2 provocado via Dashboard", sender="store1")
        for i in range(160):
            self.srv.append_dashboard_log(f"[node1] REQUEST r-{i} -> enviado para node2", sender="node1")

        logs = self.srv.cluster_state["recent_logs"]
        msgs = [entry["msg"] for entry in logs]
        self.assertTrue(any("LÍDER ELEITO" in m for m in msgs))
        self.assertTrue(any("CRASH F2" in m for m in msgs))

        leader_entry = next(e for e in logs if "LÍDER ELEITO" in e["msg"])
        crash_entry = next(e for e in logs if "CRASH F2" in e["msg"])
        self.assertIn("raft", leader_entry["categories"])
        self.assertIn("raft", crash_entry["categories"])
        self.assertIn("fault", crash_entry["categories"])

    def test_merge_recent_log_into_full_wal_cache_handles_append_and_truncate(self):
        """Cache incremental preserva entradas antigas, anexa novas e trunca em conflito M3a."""
        initial = [{"index": i, "term": 1, "type": "WRITE", "request_id": f"r-{i}"} for i in range(1, 21)]
        merged1 = self.srv._merge_recent_log_into_cache("store1", 20, initial)
        self.assertEqual([e["index"] for e in merged1], list(range(1, 21)))

        tail = [{"index": i, "term": 2, "type": "WRITE", "request_id": f"r-{i}"} for i in range(18, 26)]
        merged2 = self.srv._merge_recent_log_into_cache("store1", 25, tail)
        self.assertEqual(len(merged2), 25)
        self.assertEqual(merged2[0]["index"], 1)
        self.assertEqual(merged2[-1]["index"], 25)

        # Conflito M3a truncou índices acima de 22 e sobrescreveu #21-#22 com novo termo
        conflict_tail = [
            {"index": 21, "term": 3, "type": "NOOP", "request_id": None},
            {"index": 22, "term": 3, "type": "WRITE", "request_id": "r-new"},
        ]
        merged3 = self.srv._merge_recent_log_into_cache("store1", 22, conflict_tail)
        self.assertEqual(len(merged3), 22)
        self.assertEqual(merged3[-2]["term"], 3)
        self.assertEqual(merged3[-1]["request_id"], "r-new")

    def test_wal_cache_has_gap_detects_internal_leading_and_large_gaps(self):
        """_wal_cache_has_gap detecta lacuna inicial, interna e em logs grandes."""
        self.assertFalse(self.srv._wal_cache_has_gap([], 0))

        # Lacuna interna (#52..#61 ausentes) com log_length=77
        internal_gap = [{"index": i, "term": 1, "type": "WRITE"} for i in range(1, 52)] + [
            {"index": i, "term": 2, "type": "WRITE"} for i in range(62, 78)
        ]
        self.assertTrue(self.srv._wal_cache_has_gap(internal_gap, 77))

        # Lacuna inicial (#1..#200 ausentes) com log_length=216
        leading_gap = [{"index": i, "term": 2, "type": "WRITE"} for i in range(201, 217)]
        self.assertTrue(self.srv._wal_cache_has_gap(leading_gap, 216))

        # Log grande (450 entradas) com apenas 1 índice (#220) faltando no meio
        large_gap = [{"index": i, "term": 2, "type": "WRITE"} for i in range(1, 451) if i != 220]
        self.assertTrue(self.srv._wal_cache_has_gap(large_gap, 450))

        # Log grande contíguo 1..450
        full_large = [{"index": i, "term": 2, "type": "WRITE"} for i in range(1, 451)]
        self.assertFalse(self.srv._wal_cache_has_gap(full_large, 450))

    def test_poll_stores_sync_backfills_internal_wal_gap_regardless_of_log_size(self):
        """poll_stores_sync preenche lacunas internas automaticamente em qualquer tamanho de log."""
        for total_len, cached_end in ((77, 51), (350, 310)):
            with self.subTest(total_len=total_len):
                self.srv._full_wal_cache.clear()
                self.srv._full_wal_cache["store1"] = [
                    {"index": i, "term": 1, "type": "WRITE", "request_id": f"r-{i}"}
                    for i in range(1, cached_end + 1)
                ]
                self.srv.cluster_state["store"]["replicas"] = {}
                full_log = [
                    {"index": i, "term": 2 if i > cached_end else 1, "type": "WRITE", "request_id": f"r-{i}"}
                    for i in range(1, total_len + 1)
                ]
                state_calls = []

                def fake_get_json(url, timeout=0.4):
                    if url.endswith("/store/status"):
                        return {
                            "store_id": "store1",
                            "role": "FOLLOWER",
                            "term": 2,
                            "log_length": total_len,
                            "commit_index": total_len,
                            "last_applied": total_len,
                            "counter": total_len,
                            "dedup_hits": 0,
                            "fencing_rejections": 0,
                            "log_conflicts_resolved": 0,
                            "recent_log": full_log[-16:],
                            "recent_history": [],
                            "active_hooks": [],
                        }
                    if url.endswith("/store/state"):
                        state_calls.append(url)
                        return {"store_id": "store1", "log": list(full_log)}
                    return None

                with (
                    mock.patch.object(self.srv, "get_store_peers", return_value={"store1": "http://store1:7001"}),
                    mock.patch.object(self.srv, "_get_json_sync", side_effect=fake_get_json),
                ):
                    self.srv.poll_stores_sync()
                    self.assertEqual(len(state_calls), 1)
                    cached_indices = [e["index"] for e in self.srv._full_wal_cache["store1"]]
                    self.assertEqual(cached_indices, list(range(1, total_len + 1)))

                    # Segunda sondagem sem lacuna ou transição não deve rechamar /store/state
                    state_calls.clear()
                    self.srv.poll_stores_sync()
                    self.assertEqual(len(state_calls), 0)

    def test_is_quorum_lost_or_cp_distinguishes_timeout_from_quorum_loss(self):
        """Timeout transitório com 3/3 vivas não deve ser classificado como Muro CP."""
        self.srv.cluster_state["store"]["replicas"] = {
            "store1": {"alive": True},
            "store2": {"alive": True},
            "store3": {"alive": True},
        }
        self.assertFalse(self.srv._is_quorum_lost_or_cp("<urlopen error timed out>"))
        self.assertTrue(self.srv._is_quorum_lost_or_cp("COMMIT_TIMEOUT_NO_QUORUM"))

        self.srv.cluster_state["store"]["replicas"]["store1"]["alive"] = False
        self.srv.cluster_state["store"]["replicas"]["store2"]["alive"] = False
        self.assertTrue(self.srv._is_quorum_lost_or_cp("<urlopen error timed out>"))

    def test_store_crash_and_recover_double_click_returns_429_during_cooldown(self):
        """Duplo clique rápido em crash/recover retorna 429 durante cooldown de 1,5s."""
        fake_snap = {"replicas": {"store1": {"alive": True}, "store2": {"alive": False}, "store3": {"alive": True}}}
        with (
            mock.patch.object(self.srv, "crash_store_sync", return_value={"status": "crashed", "store_id": "store2", "store": fake_snap}),
            mock.patch.object(self.srv, "recover_store_sync", return_value={"status": "recovered", "store_id": "store2", "store": fake_snap}),
        ):
            r1 = asyncio.run(self.srv.api_crash_store("store2"))
            self.assertEqual(r1["status"], "crashed")

            # Duplo clique imediato em crash ou recover deve retornar 429
            r2 = asyncio.run(self.srv.api_crash_store("store2"))
            self.assertEqual(r2["status_code"], 429)

            r3 = asyncio.run(self.srv.api_recover_store("store2"))
            self.assertEqual(r3["status_code"], 429)

            # Após encerrar o cooldown, recover funciona e o segundo clique rápido volta a retornar 429
            self.srv._store_action_last_mono.clear()
            r4 = asyncio.run(self.srv.api_recover_store("store2"))
            self.assertEqual(r4["status"], "recovered")
            r5 = asyncio.run(self.srv.api_recover_store("store2"))
            self.assertEqual(r5["status_code"], 429)

    def test_get_store_peers_autodiscovers_five_stores_compose_and_respects_swarm_azure(self):
        """Autodetecção cobre 5 stores no Compose local, 3 AZs no Swarm Azure e fallback seguro."""
        # 1) Compose local com 5 stores descobertos via env do container
        ps_out = "\n".join(
            f"sd3\tstore{i}\tsd3-store{i}-1" for i in range(1, 6)
        )
        env_json = '["STORE_PEERS=store1=http://store1:7000,store2=http://store2:7000,store3=http://store3:7000,store4=http://store4:7000,store5=http://store5:7000"]'

        def fake_run(cmd, *args, **kwargs):
            m = mock.MagicMock()
            m.returncode = 0
            if cmd[:2] == ["docker", "ps"]:
                m.stdout = ps_out
            elif cmd[:2] == ["docker", "inspect"]:
                m.stdout = env_json
            else:
                m.stdout = ""
            return m

        with (
            mock.patch.dict("os.environ", {"RUNNING_IN_DOCKER": "true", "STORE_PEERS": self.srv.DEFAULT_STORE_PEERS_RAW}, clear=False),
            mock.patch.object(self.srv, "is_docker_swarm", return_value=False),
            mock.patch.object(self.srv, "get_docker_project_name", return_value="sd3"),
            mock.patch.object(self.srv.subprocess, "run", side_effect=fake_run),
        ):
            peers = self.srv.get_store_peers(force_refresh=True)
            self.assertEqual(list(peers.keys()), ["store1", "store2", "store3", "store4", "store5"])
            self.assertEqual(peers["store5"], "http://store5:7000")

        # 2) Azure Docker Swarm Multi-AZ (3 serviços store)
        with (
            mock.patch.dict("os.environ", {"RUNNING_IN_DOCKER": "true", "STORE_PEERS": self.srv.DEFAULT_STORE_PEERS_RAW}, clear=False),
            mock.patch.object(self.srv, "is_docker_swarm", return_value=True),
            mock.patch.object(
                self.srv,
                "get_swarm_services_by_prefix",
                return_value={1: "tp3_store1", 2: "tp3_store2", 3: "tp3_store3"},
            ),
        ):
            peers_az = self.srv.get_store_peers(force_refresh=True)
            self.assertEqual(list(peers_az.keys()), ["store1", "store2", "store3"])
            self.assertEqual(peers_az["store2"], "http://store2:7000")

        # 3) Fallback seguro na Azure caso o CLI Swarm retorne vazio temporariamente
        with (
            mock.patch.dict("os.environ", {"RUNNING_IN_DOCKER": "true", "STORE_PEERS": self.srv.DEFAULT_STORE_PEERS_RAW}, clear=False),
            mock.patch.object(self.srv, "is_docker_swarm", return_value=True),
            mock.patch.object(self.srv, "get_swarm_services_by_prefix", return_value={}),
        ):
            peers_fallback = self.srv.get_store_peers(force_refresh=True)
            self.assertEqual(list(peers_fallback.keys()), ["store1", "store2", "store3"])

        # 4) STORE_PEERS customizado explícito tem precedência sem consultar Docker
        custom = "store1=http://s1:7000,store2=http://s2:7000,store3=http://s3:7000,store4=http://s4:7000,store5=http://s5:7000"
        with (
            mock.patch.dict("os.environ", {"RUNNING_IN_DOCKER": "true", "STORE_PEERS": custom}, clear=False),
            mock.patch.object(self.srv, "discover_docker_store_peers") as mock_disc,
        ):
            peers_custom = self.srv.get_store_peers(force_refresh=True)
            mock_disc.assert_not_called()
            self.assertEqual(peers_custom["store4"], "http://s4:7000")

    def test_five_stores_quorum_cp_and_stale_cache_pruning(self):
        """Com 5 réplicas, 3/5 mantém quórum (não CP), 2/5 ativa CP e voltar para 3 limpa caches órfãos."""
        self.srv.cluster_state["store"]["replicas"] = {
            f"store{i}": {"alive": i <= 3} for i in range(1, 6)
        }
        # 3/5 vivas -> tem maioria (3), timeout transitório não é Muro CP
        self.assertFalse(self.srv._is_quorum_lost_or_cp("<urlopen error timed out>"))

        # 2/5 vivas -> sem maioria (< 3), ativa Muro CP
        self.srv.cluster_state["store"]["replicas"]["store3"]["alive"] = False
        self.assertTrue(self.srv._is_quorum_lost_or_cp("<urlopen error timed out>"))

        # Simula cache de 5 stores e transição para 3 stores
        for i in range(1, 6):
            self.srv._full_wal_cache[f"store{i}"] = [{"index": 1, "term": 1, "type": "WRITE"}]
        with (
            mock.patch.object(
                self.srv,
                "get_store_peers",
                return_value={f"store{i}": f"http://store{i}:7000" for i in range(1, 4)},
            ),
            mock.patch.object(self.srv, "_get_json_sync", return_value=None),
        ):
            snap = self.srv.poll_stores_sync()
            self.assertEqual(sorted(snap["replicas"].keys()), ["store1", "store2", "store3"])
            self.assertNotIn("store4", self.srv._full_wal_cache)
            self.assertNotIn("store5", self.srv._full_wal_cache)


if __name__ == "__main__":
    unittest.main()
