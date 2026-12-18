/* ==========================================================================
   Dashboard Definitivo TP3 — Cluster Sync (Naimi–Tréhel) + Cluster Store (Raft)
   Layout promovido da Variante D: Dock (Livre / Demo 4 Cenas) + Palco Vivo
   + Raio-X WAL Completo com Scroll Sincronizado e Fade + Inspetor em Abas.
   ========================================================================== */

'use strict';

// ============================================================================
// CONSTANTES DE CENAS DE DEMONSTRAÇÃO E HOOKS
// ============================================================================
const DEMO_SCENES = [
    {
        id: 1,
        pill: '1. Normal (TP2+TP3)',
        summary: 'Sync distribui o token Naimi–Tréhel + fence crescente; Store commita R por maioria.'
    },
    {
        id: 2,
        pill: '2. Quedas M1 & Muro CP',
        summary: 'Maioria mantém quórum e elege novo líder; abaixo da maioria ergue Muro CP (UNKNOWN) preservando R.'
    },
    {
        id: 3,
        pill: '3. Hooks M2/M3',
        summary: 'Idempotência evita duplicata no retry; truncamento de sufixo preserva histórico commitado.'
    },
    {
        id: 4,
        pill: '4. Fencing & Auditoria',
        summary: 'Token atrasado rejeitado (409); auditoria prova 0 duplicatas, 0 perdas confirmadas e 0 violações.'
    }
];

const AZ_BY_STORE = { store1: 'AZ1', store2: 'AZ2', store3: 'AZ3' };

function getStoreNumber(sid) {
    const m = /^store(\d+)$/.exec(String(sid || ''));
    return m ? parseInt(m[1], 10) : 1000000;
}

function getStoreZoneTag(sid, totalCount = 3) {
    if (totalCount <= 3 && AZ_BY_STORE[sid]) return AZ_BY_STORE[sid];
    const num = getStoreNumber(sid);
    return num < 1000000 ? `R${num}` : 'R';
}

const HOOK_OPTIONS = [
    { value: 'm2b_crash', label: 'M2b: Crash pós-commit / pré-ACK (Dedup)' },
    { value: 'm2a_crash', label: 'M2a: Crash pré-WAL (Pedido perdido)' },
    { value: 'm3a_conflict', label: 'M3a: Crash pós-WAL rep=0 (Conflito Log)' },
    { value: 'm3b_partial', label: 'M3b: Crash rep=1 (Eleição + NOOP)' },
    { value: 'm2b_pause', label: 'M2b: Pausa 5s pré-ACK (Timeout cliente)' }
];

const LOG_RETENTION_LIMITS = { sync: 150, raft: 150, fault: 150, system: 40 };

// ============================================================================
// ESTADO CENTRAL REATIVO
// ============================================================================
const TP3State = {
    demoScene: 1,
    dMode: 'free', // 'free' | 'demo'
    mobileDockOpen: false,
    inspectorTab: 'audit', // 'audit' | 'logs' | 'tp2'
    logFilter: 'all', // 'all' | 'sync' | 'raft' | 'fault'

    wsConnected: false,
    totalMessages: 0,
    syncMessages: 0,
    csEntries: 0,
    overlapCount: 0,
    currentScale: 5,

    fathers: { node2: 'node1', node3: 'node1', node4: 'node1', node5: 'node1' },
    tokenHolder: 'node1',
    nodesInCS: new Set(),
    nextQueues: {},
    knownNodes: new Set(['node1', 'node2', 'node3', 'node4', 'node5']),
    nodeWaitTimes: {},
    csDurationsMs: [],
    csTimestamps: [],

    store: {
        replicas: {},
        leader_id: null,
        term: 0,
        r_counter: 0,
        dedup_hits: 0,
        fencing_rejections: 0,
        max_fencing_token: 0,
        converged: false,
        recent_history: [],
        last_verifier: null
    },
    lastVerifierRCounter: null,

    // WAL completo (mesclado entre /api/store/wal + snapshots incrementais)
    walLimit: 100, // 50 | 100 | 0 (Todas)
    walOrder: 'asc', // 'asc' (#1 -> #N) | 'desc' (#N -> #1)
    fullWalByStore: {},
    walReplicaMeta: {},
    lastWalFingerprint: '',
    walPinnedLatest: true,
    walSavedScrollLeft: null,
    walLastFetchMs: 0,
    walLastKnownMaxIdx: 0,

    // Histórico Observável de R sob demanda (50 / 100 / Todas + busca + ordem)
    historyLimit: 100,
    historySearch: '',
    historyOrder: 'asc', // 'asc' (#1 -> #N) | 'desc' (#N -> #1)
    historyPinnedBottom: true,
    lastHistoryFingerprint: '',
    fullHistory: [],
    fullHistoryTotal: 0,
    historyLastFetchMs: 0,

    workload: {
        running: false,
        scenario: 'normal',
        numRequests: 5,
        completed: 0,
        total: 0,
        unknown: 0,
        fencing_blocked: 0,
        message: 'Pronto'
    },

    hookPreset: 'm2b_crash',
    feedback: {
        text: 'Pronto. Use o dock ou dispare uma carga para auditar R.',
        isError: false,
        isCp: false
    },
    awaitingElectionFromLeader: null,

    bridge: {
        lastOutcome: null,
        cpBlockedCount: 0,
        fencingBlockedCount: 0,
        pulseUntilMs: 0
    },

    logItems: []
};

let isRecording = false;
let isReplayMode = false;
let replayEvents = [];
let replayInitialState = null;
let currentReplayIndex = 0;
let replayIntervalTimer = null;
let replaySpeed = 400;
let replayTrafficBuckets = {};
let replayEventSeconds = [];
let replaySessionStartSec = 0;
let replaySessionEndSec = 0;

let workloadStopInFlight = false;
let crashLeaderInFlight = false;
let recoverAllInFlight = false;
let forceQuorumLossInFlight = false;
const storeActionInFlight = new Set();
const storeActionCooldownUntil = new Map();
const storeActionCooldownTimers = new Map();
let singleWriteCursor = 0;
let singleWriteInFlight = false;
let singleWriteTargetNode = null;
let selectedScenario = 'normal';
let selectedNumReqs = 5;

let windowMsgs = 0;
let ws = null;
let patchTimer = null;
let topoRenderTimer = null;
let lastTopoRenderMs = 0;
let isRenderingMermaid = false;
let queuedRender = false;
let renderId = 0;
let toastTimer = null;
let isSyncingWalScroll = false;
let walScrollRestored = true;
let fullWalFetchInFlight = false;
let fullWalPendingRetry = false;
let fullWalRetryTimer = null;
let fullWalGapRetryCount = 0;
let fullHistoryFetchInFlight = false;

// ============================================================================
// UTILITÁRIOS DE FORMATAÇÃO E ESCAPE
// ============================================================================
function escapeHtml(raw) {
    return String(raw ?? '')
        .replace(/&/g, '&amp;')
        .replace(/</g, '&lt;')
        .replace(/>/g, '&gt;')
        .replace(/"/g, '&quot;');
}

function parseRecordedDate(rawTs) {
    if (!rawTs) return new Date();
    if (rawTs instanceof Date) return rawTs;
    if (typeof rawTs === 'number') return new Date(rawTs);
    let str = String(rawTs).trim();
    if (/^\d{2}:\d{2}:\d{2}$/.test(str)) {
        const now = new Date();
        const [h, m, s] = str.split(':').map(Number);
        now.setHours(h, m, s, 0);
        return now;
    }
    if (/^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}/.test(str) && !str.endsWith('Z') && !/[+-]\d{2}:?\d{2}$/.test(str)) {
        str = str + 'Z';
    }
    const d = new Date(str);
    return isNaN(d.getTime()) ? new Date() : d;
}

function formatTime24h(dateOrTs) {
    const d = parseRecordedDate(dateOrTs || new Date());
    return d.toLocaleTimeString('pt-BR', {
        hour12: false,
        hour: '2-digit',
        minute: '2-digit',
        second: '2-digit'
    });
}

function showToast(msg, durationMs = 2800) {
    const el = document.getElementById('tp3-toast');
    if (!el) return;
    el.textContent = msg;
    el.style.display = 'block';
    if (toastTimer) clearTimeout(toastTimer);
    toastTimer = setTimeout(() => {
        el.style.display = 'none';
    }, durationMs);
}

function openCustomDialog({ title, message, showInput = false, defaultValue = '', confirmLabel = 'Confirmar', cancelLabel = 'Cancelar', showCancel = true }) {
    return new Promise((resolve) => {
        const modal = document.getElementById('custom-dialog-modal');
        const tEl = document.getElementById('dialog-title');
        const mEl = document.getElementById('dialog-message');
        const inp = document.getElementById('dialog-input');
        const okBtn = document.getElementById('dialog-confirm-btn');
        const cancelBtn = document.getElementById('dialog-cancel-btn');

        tEl.textContent = title || 'Confirmação';
        mEl.textContent = message || '';
        okBtn.textContent = confirmLabel;
        cancelBtn.textContent = cancelLabel;
        cancelBtn.style.display = showCancel ? '' : 'none';

        if (showInput) {
            inp.style.display = 'block';
            inp.value = defaultValue || '';
        } else {
            inp.style.display = 'none';
            inp.value = '';
        }

        const cleanup = (val) => {
            modal.style.display = 'none';
            okBtn.onclick = null;
            cancelBtn.onclick = null;
            inp.onkeydown = null;
            resolve(val);
        };

        okBtn.onclick = () => cleanup(showInput ? inp.value : true);
        cancelBtn.onclick = () => cleanup(showInput ? null : false);
        inp.onkeydown = (e) => {
            if (e.key === 'Enter') cleanup(inp.value);
            if (e.key === 'Escape') cleanup(null);
        };

        modal.style.display = 'flex';
        setTimeout(() => (showInput ? inp : okBtn).focus(), 20);
    });
}

function getSortedSyncNodes() {
    return Array.from(TP3State.knownNodes).sort((a, b) => {
        const na = parseInt(a.replace('node', ''), 10) || 0;
        const nb = parseInt(b.replace('node', ''), 10) || 0;
        return na - nb;
    });
}

function getStoreMetaSummary() {
    const st = TP3State.store || {};
    const replicas = st.replicas || {};
    const ids = Object.keys(replicas).sort((a, b) => {
        const diff = getStoreNumber(a) - getStoreNumber(b);
        return diff !== 0 ? diff : a.localeCompare(b);
    });
    const aliveIds = ids.filter((id) => replicas[id]?.alive);
    const totalCount = ids.length || 3;
    const majority = Math.floor(totalCount / 2) + 1;
    const quorumLossTarget = Math.max(0, majority - 1);
    const hasQuorum = ids.length > 0 ? aliveIds.length >= majority : true;
    const aliveFollowerIds = aliveIds.filter((id) => id !== st.leader_id && replicas[id]?.role !== 'LEADER');
    const followerAliveId = aliveFollowerIds[0] || null;
    const crashesToLoseQuorum = Math.max(0, aliveIds.length - quorumLossTarget);
    return {
        st,
        replicas,
        ids,
        aliveIds,
        aliveFollowerIds,
        aliveCount: aliveIds.length,
        totalCount,
        majority,
        quorumLossTarget,
        crashesToLoseQuorum,
        hasQuorum,
        followerAliveId
    };
}

function setTp3Feedback(msg, isError = false, isCp = false) {
    TP3State.feedback = { text: msg, isError, isCp };
    document.querySelectorAll('[data-bind="feedback-strip"]').forEach((el) => {
        el.textContent = msg;
        el.className = `dock-status-strip${isError ? ' is-error' : (isCp ? ' is-cp' : '')}`;
    });
}

// ============================================================================
// CHART.JS & MERMAID (NO INSPETOR INFERIOR)
// ============================================================================
mermaid.initialize({
    startOnLoad: false,
    theme: 'dark',
    securityLevel: 'loose',
    suppressErrorRendering: true,
    flowchart: { useMaxWidth: true, curve: 'basis' }
});

const trafficCanvas = document.getElementById('trafficChart');
const trafficChart = trafficCanvas
    ? new Chart(trafficCanvas.getContext('2d'), {
        type: 'line',
        data: {
            labels: [],
            datasets: [{
                label: 'Msgs / seg',
                data: [],
                borderColor: '#00ffcc',
                backgroundColor: 'rgba(0,255,204,0.15)',
                borderWidth: 2,
                tension: 0.3,
                fill: true,
                pointRadius: 0
            }]
        },
        options: {
            responsive: true,
            maintainAspectRatio: false,
            animation: false,
            layout: { padding: { left: 4, right: 14, top: 8, bottom: 2 } },
            scales: {
                y: { beginAtZero: true, ticks: { color: '#aaa', font: { size: 10 } }, grid: { color: 'rgba(255,255,255,0.05)' } },
                x: { ticks: { color: '#aaa', maxTicksLimit: 7, maxRotation: 0, font: { size: 10 } }, grid: { display: false } }
            },
            plugins: { legend: { display: false } }
        }
    })
    : null;

setInterval(() => {
    if (isReplayMode || !trafficChart) return;
    const now = formatTime24h(new Date());
    trafficChart.data.labels.push(now);
    trafficChart.data.datasets[0].data.push(windowMsgs);
    if (trafficChart.data.labels.length > 25) {
        trafficChart.data.labels.shift();
        trafficChart.data.datasets[0].data.shift();
    }
    trafficChart.update();
    windowMsgs = 0;
}, 1000);

// ============================================================================
// NAVEGAÇÃO DE ABAS, MODO DEMO E CONTROLES DE HISTÓRICO
// ============================================================================
function setInspectorTab(tabKey) {
    TP3State.inspectorTab = tabKey;
    document.querySelectorAll('.inspector-tab').forEach((btn) => {
        const active = btn.dataset.tab === tabKey;
        btn.classList.toggle('active', active);
        btn.setAttribute('aria-selected', active ? 'true' : 'false');
    });
    document.querySelectorAll('.inspector-pane').forEach((pane) => {
        pane.classList.toggle('active', pane.id === `pane-${tabKey}`);
    });
    if (tabKey === 'tp2') {
        scheduleTopologyRender();
        renderHeatmap();
        if (trafficChart) setTimeout(() => trafficChart.resize(), 30);
    } else if (tabKey === 'logs') {
        renderLogsList();
    } else if (tabKey === 'audit') {
        maybeRefreshFullHistory(true);
    }
}

function setLogFilter(filterKey) {
    TP3State.logFilter = filterKey;
    document.querySelectorAll('.filter-chip').forEach((btn) => {
        btn.classList.toggle('active', btn.dataset.filter === filterKey);
    });
    renderLogsList();
}

function setHistoryLimit(limit) {
    TP3State.historyLimit = Number(limit);
    TP3State.historyPinnedBottom = TP3State.historyOrder === 'asc';
    document.querySelectorAll('[data-limit]').forEach((btn) => {
        btn.classList.toggle('active', Number(btn.dataset.limit) === TP3State.historyLimit);
    });
    if (!isReplayMode) {
        maybeRefreshFullHistory(true);
    } else {
        renderHistoryTable();
    }
}

function setHistorySearch(q) {
    TP3State.historySearch = String(q || '').trim().toLowerCase();
    renderHistoryTable();
}

function toggleHistoryOrder() {
    TP3State.historyOrder = TP3State.historyOrder === 'asc' ? 'desc' : 'asc';
    TP3State.historyPinnedBottom = TP3State.historyOrder === 'asc';
    const btn = document.getElementById('hist-order-btn');
    if (btn) {
        const isDesc = TP3State.historyOrder === 'desc';
        btn.textContent = isDesc ? '⇅ Decrescente' : '⇅ Crescente';
        btn.title = isDesc
            ? 'Ordem decrescente (#N → #1) — clique para inverter'
            : 'Ordem crescente (#1 → #N) — clique para inverter';
        btn.classList.toggle('is-desc', isDesc);
    }
    renderHistoryTable();
}

function setWalLimit(limit) {
    TP3State.walLimit = Number(limit);
    TP3State.walPinnedLatest = true;
    TP3State.walSavedScrollLeft = null;
    TP3State.lastWalFingerprint = '';
    document.querySelectorAll('[data-wal-limit]').forEach((btn) => {
        btn.classList.toggle('active', Number(btn.dataset.walLimit) === TP3State.walLimit);
    });
    const meta = getStoreMetaSummary();
    patchWalXrayTracks(meta);
    if (!isReplayMode && anyAliveReplicaHasWalGap(meta)) {
        fetchFullWal(false);
    }
}

function toggleWalOrder() {
    TP3State.walOrder = TP3State.walOrder === 'asc' ? 'desc' : 'asc';
    TP3State.walPinnedLatest = true;
    TP3State.walSavedScrollLeft = null;
    TP3State.lastWalFingerprint = '';
    const btn = document.getElementById('wal-order-btn');
    if (btn) {
        const isDesc = TP3State.walOrder === 'desc';
        btn.textContent = isDesc ? '⇅ Decrescente' : '⇅ Crescente';
        btn.title = isDesc
            ? 'Ordem decrescente (#N → #1) — clique para inverter'
            : 'Ordem crescente (#1 → #N) — clique para inverter';
        btn.classList.toggle('is-desc', isDesc);
    }
    patchWalXrayTracks(getStoreMetaSummary());
}

function setDemoScene(sceneId) {
    TP3State.demoScene = sceneId;
    if (TP3State.dMode === 'demo') {
        mountDashboard();
        patchAll();
    }
}

function setDMode(mode) {
    TP3State.dMode = mode === 'demo' ? 'demo' : 'free';
    mountDashboard();
    patchAll();
}

function toggleMobileDock() {
    TP3State.mobileDockOpen = !TP3State.mobileDockOpen;
    const dock = document.querySelector('.proto-dock');
    if (dock) dock.classList.toggle('is-mobile-collapsed', !TP3State.mobileDockOpen);
    const tog = document.querySelector('.mobile-dock-toggle');
    if (tog) tog.textContent = TP3State.mobileDockOpen ? '▲ Ocultar controles' : '⚙️ Controles & Falhas';
}

// ============================================================================
// MONTAGEM DO LAYOUT DEFINITIVO (EX-VARIANTE D REFINADA)
// ============================================================================
function renderSceneActionButtonsHTML(sceneId) {
    if (sceneId === 1) {
        return `
            <select class="dock-select" id="dock-scenario-select" onchange="selectedScenario = this.value">
                <option value="normal" ${selectedScenario === 'normal' ? 'selected' : ''}>📊 Carga Normal</option>
                <option value="contention" ${selectedScenario === 'contention' ? 'selected' : ''}>⚡ Alta Contenção</option>
                <option value="disabled" ${selectedScenario === 'disabled' ? 'selected' : ''}>⚠️ Prova Sync OFF</option>
            </select>
            <input type="number" class="dock-input" id="dock-req-count" min="1" max="200" value="${selectedNumReqs}" onchange="selectedNumReqs = parseInt(this.value,10) || 5" />
            <button class="btn-success dock-btn" data-bind="btn-workload" onclick="toggleWorkload()">▶️ Rodar Cenário</button>
            <button class="btn-primary dock-btn" data-bind="btn-single-write" onclick="triggerSingleWrite()">✍️ +1 Escrita</button>
            <button class="btn-danger dock-btn" data-bind="btn-sync-off-quick" onclick="runSyncOffQuick()">⚠️ Provar Violação (Sync OFF)</button>
        `;
    }
    if (sceneId === 2) {
        return `
            <button class="btn-danger dock-btn" data-bind="btn-crash-leader" onclick="crashLeader()">👑 Derrubar Líder</button>
            <button class="btn-warning dock-btn" data-bind="btn-force-cp" onclick="forceQuorumLoss()">💀 Derrubar 2ª Réplica (Forçar 1/3 CP)</button>
            <button class="btn-primary dock-btn" data-bind="btn-single-write" onclick="triggerSingleWrite()">✍️ +1 Escrita (Testar Muro CP)</button>
            <button class="tp3-btn-outline dock-btn" data-bind="btn-recover-smart" onclick="recoverAllStores()">🔄 Restaurar Todas</button>
        `;
    }
    if (sceneId === 3) {
        const hookOpts = HOOK_OPTIONS.map((h) => `<option value="${h.value}" ${TP3State.hookPreset === h.value ? 'selected' : ''}>${escapeHtml(h.label)}</option>`).join('');
        return `
            <button class="btn-warning dock-btn" data-bind="btn-quick-m2b" onclick="triggerHookPresetQuick('m2b_crash')">⚡ Rodar M2b (Dedup)</button>
            <button class="btn-warning dock-btn" data-bind="btn-quick-m3a" onclick="triggerHookPresetQuick('m3a_conflict')">⚡ Rodar M3a (Conflito)</button>
            <button class="btn-warning dock-btn" data-bind="btn-quick-m3b" onclick="triggerHookPresetQuick('m3b_partial')">⚡ Rodar M3b (NOOP)</button>
            <select class="dock-select" id="dock-hook-select" onchange="TP3State.hookPreset = this.value">${hookOpts}</select>
            <button class="btn-primary dock-btn" data-bind="btn-arm-write" onclick="armAndTriggerHook()">🪝 Armar + 1</button>
            <button class="tp3-btn-outline dock-btn" onclick="clearAllHooks()">Limpar</button>
            <button class="tp3-btn-outline dock-btn" data-bind="btn-recover-smart" onclick="recoverAllStores()">🔄 Restaurar Todas</button>
        `;
    }
    return `
        <button class="btn-info dock-btn" onclick="testFencingF1()">🛡️ Testar Fencing (F1 · 409)</button>
        <button class="btn-success dock-btn" onclick="runVerifierNow()">✅ Auditar 4 Classes</button>
        <button class="btn-warning dock-btn" onclick="resetAllMetrics()">🧹 Resetar Cluster</button>
    `;
}

function renderDockControlsHTML() {
    const isDemo = TP3State.dMode === 'demo';
    const hookOpts = HOOK_OPTIONS.map((h) => `<option value="${h.value}" ${TP3State.hookPreset === h.value ? 'selected' : ''}>${escapeHtml(h.label)}</option>`).join('');
    const collapsedCls = TP3State.mobileDockOpen ? '' : 'is-mobile-collapsed';

    let bodyHtml = '';
    if (isDemo) {
        const scene = DEMO_SCENES.find((s) => s.id === TP3State.demoScene) || DEMO_SCENES[0];
        bodyHtml = `
            <div class="proto-dock-row" style="justify-content:space-between;">
                <div class="scene-pills-inline">
                    ${DEMO_SCENES.map((s) => `
                        <button class="scene-pill-btn ${s.id === TP3State.demoScene ? 'active' : ''}" onclick="setDemoScene(${s.id})">${escapeHtml(s.pill)}</button>
                    `).join('')}
                </div>
                <span style="font-size:0.76em; color:#94a3b8;" data-bind="demo-scene-summary">${escapeHtml(scene.summary)}</span>
            </div>
            <div class="proto-dock-row">
                ${renderSceneActionButtonsHTML(scene.id)}
            </div>
        `;
    } else {
        bodyHtml = `
            <div class="proto-dock-row">
                <div class="dock-group">
                    <span class="dock-group-label">Carga</span>
                    <select class="dock-select" id="dock-scenario-select" onchange="selectedScenario = this.value">
                        <option value="normal" ${selectedScenario === 'normal' ? 'selected' : ''}>📊 Normal (0,4–1,4s)</option>
                        <option value="contention" ${selectedScenario === 'contention' ? 'selected' : ''}>⚡ Alta Contenção (0s)</option>
                        <option value="disabled" ${selectedScenario === 'disabled' ? 'selected' : ''}>⚠️ Sync OFF (Violação)</option>
                    </select>
                    <input type="number" class="dock-input" id="dock-req-count" min="1" max="200" value="${selectedNumReqs}" onchange="selectedNumReqs = parseInt(this.value,10) || 5" title="Requisições por nó Sync" />
                    <button class="btn-success dock-btn" data-bind="btn-workload" onclick="toggleWorkload()">▶️ Iniciar</button>
                    <button class="btn-primary dock-btn" data-bind="btn-single-write" onclick="triggerSingleWrite()" title="Disparar 1 escrita única pelo Sync → Raft">✍️ +1 Escrita</button>
                </div>

                <div class="dock-group">
                    <span class="dock-group-label">Hooks F2</span>
                    <select class="dock-select" id="dock-hook-select" onchange="TP3State.hookPreset = this.value" title="Selecionar Hook controlado F2">
                        ${hookOpts}
                    </select>
                    <button class="btn-warning dock-btn" onclick="armSelectedHook()">🪝 Armar</button>
                    <button class="btn-primary dock-btn" data-bind="btn-arm-write" onclick="armAndTriggerHook()">⚡ Armar + 1</button>
                    <button class="tp3-btn-outline dock-btn" onclick="clearAllHooks()">Limpar</button>
                </div>

                <div class="dock-group">
                    <span class="dock-group-label">Segurança</span>
                    <button class="btn-info dock-btn" onclick="testFencingF1()">🛡️ Fencing (F1)</button>
                    <button class="btn-success dock-btn" onclick="runVerifierNow()">✅ Auditar</button>
                </div>
            </div>
        `;
    }

    return `
        <section class="proto-dock ${collapsedCls}" id="proto-dock">
            <button class="mobile-dock-toggle" onclick="toggleMobileDock()">
                ${TP3State.mobileDockOpen ? '▲ Ocultar controles' : '⚙️ Controles & Falhas'}
            </button>
            <div class="proto-dock-head proto-dock-collapsible">
                <div style="display:flex; align-items:center; gap:8px; flex-wrap:wrap;">
                    <div class="mode-toggle" role="group" aria-label="Alternar modo do dock">
                        <button class="mode-toggle-btn ${TP3State.dMode === 'free' ? 'active' : ''}" onclick="setDMode('free')">🎛️ Modo Livre</button>
                        <button class="mode-toggle-btn ${TP3State.dMode === 'demo' ? 'active' : ''}" onclick="setDMode('demo')">🎬 Demo 4 Cenas</button>
                    </div>
                    <span class="tp3-status-pill" data-bind="hook-pill">Nenhum hook armado</span>
                </div>
                <div style="font-size:0.79em; color:#cbd5e1;" data-bind="workload-status-line">
                    Status: <b style="color:#00ffcc;">Pronto</b> · 0 / 0
                </div>
            </div>
            <div class="proto-dock-collapsible" style="display:flex; flex-direction:column; gap:7px;">
                ${bodyHtml}
                <div class="dock-status-strip" data-bind="feedback-strip">${escapeHtml(TP3State.feedback.text)}</div>
            </div>
        </section>
    `;
}

function renderKpiStripHTML() {
    return `
        <div class="kpi-strip">
            <div class="kpi-tile"><span>Líder Raft Atual</span><b data-bind="kpi-leader">--</b></div>
            <div class="kpi-tile"><span>Termo Atual</span><b data-bind="kpi-term">0</b></div>
            <div class="kpi-tile"><span>Recurso R (Contador)</span><b data-bind="kpi-r">0</b></div>
            <div class="kpi-tile"><span>Convergência Réplicas</span><b data-bind="kpi-conv">--</b></div>
            <div class="kpi-tile"><span>Dedup Hits (Acum.)</span><b data-bind="kpi-dedup">0</b></div>
            <div class="kpi-tile"><span>Fencing Max / Rej.</span><b data-bind="kpi-fence">0 / 0</b></div>
        </div>
    `;
}

function renderLiveStagePanelHTML() {
    return `
        <section class="panel stage-panel" id="live-stage-panel">
            <div class="wal-panel-head">
                <div>
                    <h2 data-bind="stage-panel-title">⚡ Palco Arquitetural Vivo: Sync (TP2) → Ponte / Muro CP → Triângulo Multi-AZ Raft (TP3)</h2>
                    <span class="tp3-hint" data-bind="stage-panel-hint">Sem quórum (1/3), o Store ergue o Muro CP (UNKNOWN) e o Sync continua entrando e saindo da SC sem deadlock.</span>
                </div>
                <div style="display:flex; gap:8px; flex-wrap:wrap; align-items:center;">
                    <span class="tp3-status-pill pill-ok" data-bind="quorum-pill">Quórum 3/3</span>
                    <button class="btn-danger dock-btn" data-bind="btn-crash-leader" onclick="crashLeader()">👑 Derrubar Líder</button>
                    <button class="tp3-btn-outline dock-btn" data-bind="btn-recover-smart" onclick="recoverAllStores()">🔄 Restaurar</button>
                </div>
            </div>

            <div class="live-stage-grid">
                <div class="stage-zone">
                    <div class="stage-zone-title">
                        <span>1. Cluster Sync (TP2)</span>
                        <span data-bind="stage-token-badge" style="color:#facc15;">👑 node1 · fence max 0</span>
                    </div>
                    <div class="sync-click-hint" data-bind="sync-click-hint">Clique em N1–N5 para disparar +1 escrita por esse nó</div>
                    <svg class="sync-ring-svg" viewBox="0 0 280 210" data-bind="sync-ring-svg" role="group" aria-label="Árvore lógica Naimi-Tréhel em anel — clique em um nó para disparar escrita"></svg>
                    <div class="sync-zone-foot" data-bind="sync-queue-hint">📬 Fila next: vazia</div>
                </div>

                <div class="stage-zone bridge-zone mode-ok" data-bind="bridge-zone">
                    <div class="stage-zone-title" style="width:100%;">
                        <span>2. Ponte Sync → Store</span>
                        <span data-bind="bridge-mode-pill" class="tp3-status-pill pill-ok">ABERTA</span>
                    </div>
                    <div class="bridge-track" data-bind="bridge-track">
                        <div class="bridge-rail"></div>
                        <div class="bridge-packet-pill" data-bind="bridge-packet">Pronto para escrever em R</div>
                    </div>
                    <div class="bridge-substats" data-bind="bridge-substats">
                        <span class="bridge-chip chip-safe">🔓 Token Sync livre</span>
                    </div>
                </div>

                <div class="stage-zone">
                    <div class="stage-zone-title">
                        <span data-bind="raft-zone-title">3. Cluster Store Raft (3 AZs)</span>
                        <span data-bind="raft-term-badge" style="color:#86efac;">Termo 0</span>
                    </div>
                    <div class="raft-graph-stage" data-bind="raft-graph-stage" role="group" aria-label="Topologia de replicação Raft">
                        <svg class="raft-graph-edges" viewBox="0 0 1000 1000" preserveAspectRatio="none" data-bind="raft-graph-edges" aria-hidden="true"></svg>
                        <div class="raft-quorum-center" data-bind="raft-quorum-center"></div>
                        <div class="raft-graph-nodes" data-bind="raft-graph-nodes"></div>
                    </div>
                </div>
            </div>
        </section>
    `;
}

function renderWalXrayPanelHTML() {
    return `
        <section class="panel wal-xray-panel" id="wal-xray-panel">
            <div class="wal-panel-head">
                <div>
                    <h2 data-bind="wal-xray-title">🧬 Raio-X do Log Replicado (WAL Completo das 3 Réplicas · RaftScope)</h2>
                    <span class="tp3-hint">Todas as entradas gravadas alinhadas por <code>log_index</code> · Role horizontalmente para ver do início (<code>#1</code>) ao fim.</span>
                </div>
                <div style="display:flex; gap:8px; flex-wrap:wrap; align-items:center;">
                    <span class="tp3-meta-pill" id="wal-window-pill">WAL: 0 entradas</span>
                    <div class="history-limit-pills" role="group" aria-label="Quantidade de entradas no WAL">
                        <button class="hist-limit-btn ${TP3State.walLimit === 50 ? 'active' : ''}" data-wal-limit="50" onclick="setWalLimit(50)">50</button>
                        <button class="hist-limit-btn ${TP3State.walLimit === 100 ? 'active' : ''}" data-wal-limit="100" onclick="setWalLimit(100)">100</button>
                        <button class="hist-limit-btn ${TP3State.walLimit === 0 ? 'active' : ''}" data-wal-limit="0" onclick="setWalLimit(0)" id="wal-limit-all-btn">Todas</button>
                    </div>
                    <button class="tp3-btn-order ${TP3State.walOrder === 'desc' ? 'is-desc' : ''}" id="wal-order-btn" onclick="toggleWalOrder()" title="${TP3State.walOrder === 'desc' ? 'Ordem decrescente (#N → #1) — clique para inverter' : 'Ordem crescente (#1 → #N) — clique para inverter'}">${TP3State.walOrder === 'asc' ? '⇅ Crescente' : '⇅ Decrescente'}</button>
                    <button class="tp3-btn-jump" id="btn-wal-start" style="display:none;" onclick="scrollWalToEdge('start')" title="Ir para o início da trilha WAL">⇤ Ir ao início</button>
                    <button class="tp3-btn-jump" id="btn-wal-end" style="display:none;" onclick="scrollWalToEdge('end')" title="Ir para o final da trilha WAL">Ir ao final ⇥</button>
                </div>
            </div>
            ${renderKpiStripHTML()}
            <div class="wal-tracks-wrap" data-bind="wal-tracks">
                <div style="color:#94a3b8; padding:10px;">Carregando entradas do WAL...</div>
            </div>
            <div class="wal-legend">
                <span class="wal-leg-badge">
                    <span class="wal-swatch-group">
                        <span class="wal-leg-swatch term-c0"></span>
                        <span class="wal-leg-swatch term-c1"></span>
                        <span class="wal-leg-swatch term-c5"></span>
                    </span>
                    Cor muda por Termo Raft (mesmo mandato = mesma cor)
                </span>
                <span class="wal-leg-badge"><span class="wal-leg-swatch" style="border:2px solid #94a3b8;"></span> Sólido = Commitado</span>
                <span class="wal-leg-badge"><span class="wal-leg-swatch" style="border:2px dashed #fbbf24;"></span> Tracejado = Não Commitado (M3a/M3b)</span>
                <span class="wal-leg-badge"><span class="wal-leg-swatch" style="border:2px dotted #a855f7; background:rgba(168,85,247,0.3);"></span> NOOP (Eleição de Líder)</span>
                <span class="wal-leg-badge"><span class="wal-leg-swatch" style="background:#2ecc71;"></span> Barra Verde = <code>commit_index</code></span>
                <span class="wal-leg-badge"><span class="wal-leg-swatch" style="border:1px dashed #64748b;"></span> <code>—</code> = Não replicado</span>
            </div>
        </section>
    `;
}

function mountDashboard() {
    const root = document.getElementById('dashboard-main');
    if (!root) return;
    TP3State.lastWalFingerprint = '';
    root.innerHTML = `
        ${renderDockControlsHTML()}
        ${renderLiveStagePanelHTML()}
        ${renderWalXrayPanelHTML()}
    `;
}

// ============================================================================
// BUSCA SOB DEMANDA DE WAL COMPLETO E HISTÓRICO COMPLETO
// ============================================================================
function hasWalGap(entries, logLen) {
    const target = Number(logLen || 0);
    if (target <= 0) return false;
    if (!Array.isArray(entries) || entries.length !== target) return true;
    return Number(entries[0].index) !== 1 || Number(entries[entries.length - 1].index) !== target;
}

function anyAliveReplicaHasWalGap(meta) {
    const { replicas, ids } = meta || getStoreMetaSummary();
    return ids.some((sid) => {
        const r = replicas[sid];
        if (!r || !r.alive) return false;
        return hasWalGap(TP3State.fullWalByStore[sid], Number(r.log_length || 0));
    });
}

async function fetchFullWal(force = false) {
    if (isReplayMode) return;
    if (fullWalFetchInFlight) {
        fullWalPendingRetry = true;
        return;
    }
    const now = Date.now();
    const elapsed = now - TP3State.walLastFetchMs;
    if (!force && elapsed < 800) {
        if (!fullWalRetryTimer) {
            const waitMs = Math.max(150, 800 - elapsed);
            fullWalRetryTimer = setTimeout(() => {
                fullWalRetryTimer = null;
                fetchFullWal(false);
            }, waitMs);
        }
        return;
    }
    if (fullWalRetryTimer) {
        clearTimeout(fullWalRetryTimer);
        fullWalRetryTimer = null;
    }
    fullWalFetchInFlight = true;
    TP3State.walLastFetchMs = now;
    try {
        const resp = await fetch('/api/store/wal');
        if (!resp.ok) return;
        const data = await resp.json();
        const reps = data?.replicas || {};
        Object.entries(reps).forEach(([sid, info]) => {
            const infoLogLen = Number(info?.log_length || 0);
            if (Array.isArray(info?.log) && (info.log.length > 0 || infoLogLen === 0)) {
                const map = new Map();
                info.log.forEach((e) => {
                    const idx = Number(e?.index);
                    if (Number.isInteger(idx) && idx >= 1) map.set(idx, e);
                });
                const curRep = TP3State.store?.replicas?.[sid];
                const curLogLen = Math.max(infoLogLen, Number(curRep?.log_length || 0));
                const curRecent = Array.isArray(curRep?.recent_log) ? curRep.recent_log : [];
                curRecent.forEach((e) => {
                    const idx = Number(e?.index);
                    if (Number.isInteger(idx) && idx > info.log.length && idx <= curLogLen) {
                        map.set(idx, e);
                    }
                });
                TP3State.fullWalByStore[sid] = Array.from(map.values()).sort(
                    (a, b) => Number(a.index) - Number(b.index)
                );
            }
        });
        patchWalXrayTracks(getStoreMetaSummary());
    } catch (_) {
        // Silencioso no melhor esforço
    } finally {
        fullWalFetchInFlight = false;
        const stillHasGap = anyAliveReplicaHasWalGap(getStoreMetaSummary());
        if (!stillHasGap) {
            fullWalGapRetryCount = 0;
        }
        if (!isReplayMode && (fullWalPendingRetry || (stillHasGap && fullWalGapRetryCount < 6))) {
            const retryDelay = fullWalPendingRetry ? 250 : 850;
            fullWalPendingRetry = false;
            if (stillHasGap) fullWalGapRetryCount += 1;
            if (!fullWalRetryTimer) {
                fullWalRetryTimer = setTimeout(() => {
                    fullWalRetryTimer = null;
                    fetchFullWal(false);
                }, retryDelay);
            }
        } else {
            fullWalPendingRetry = false;
        }
    }
}

function mergeSnapshotIntoFullWal(meta) {
    const { replicas, ids } = meta;
    let needsFullFetch = false;
    ids.forEach((sid) => {
        const r = replicas[sid];
        if (!r) return;
        const logLen = Number(r.log_length || 0);
        const recent = Array.isArray(r.recent_log) ? r.recent_log : [];
        const existing = TP3State.fullWalByStore[sid] || [];

        const map = new Map();
        existing.forEach((e) => {
            const idx = Number(e?.index);
            if (Number.isInteger(idx) && idx >= 1 && idx <= logLen) map.set(idx, e);
        });
        recent.forEach((e) => {
            const idx = Number(e?.index);
            if (Number.isInteger(idx) && idx >= 1 && idx <= logLen) map.set(idx, e);
        });

        const merged = Array.from(map.values()).sort((a, b) => Number(a.index) - Number(b.index));
        TP3State.fullWalByStore[sid] = merged;

        const prevMeta = TP3State.walReplicaMeta[sid];
        const aliveNow = Boolean(r.alive);
        const conflictsNow = Number(r.log_conflicts_resolved || 0);
        TP3State.walReplicaMeta[sid] = { alive: aliveNow, conflicts: conflictsNow };

        if (aliveNow) {
            const recoveredNow = Boolean(prevMeta && !prevMeta.alive);
            const conflictsChanged = Boolean(prevMeta && prevMeta.conflicts !== conflictsNow);
            if (recoveredNow || conflictsChanged) {
                fullWalGapRetryCount = 0;
            }
            if (hasWalGap(merged, logLen) || recoveredNow || conflictsChanged) {
                needsFullFetch = true;
            }
        }
    });
    if (needsFullFetch && !isReplayMode) {
        fetchFullWal(false);
    }
}

async function maybeRefreshFullHistory(force = false) {
    if (isReplayMode || fullHistoryFetchInFlight) return;
    const now = Date.now();
    if (!force && now - TP3State.historyLastFetchMs < 1100) return;
    fullHistoryFetchInFlight = true;
    TP3State.historyLastFetchMs = now;
    try {
        const resp = await fetch(`/api/store/history?limit=${TP3State.historyLimit}`);
        if (!resp.ok) return;
        const data = await resp.json();
        if (Array.isArray(data.history)) {
            TP3State.fullHistory = data.history;
            TP3State.fullHistoryTotal = Number(data.total ?? data.history.length);
            renderHistoryTable();
        }
    } catch (_) {
        // fallback permanece para recent_history
    } finally {
        fullHistoryFetchInFlight = false;
    }
}

// ============================================================================
// PATCH REATIVO DOS SLOTS DINÂMICOS
// ============================================================================
function schedulePatch() {
    if (patchTimer) return;
    patchTimer = setTimeout(() => {
        patchTimer = null;
        patchAll();
    }, 90);
}

function patchAll() {
    const meta = getStoreMetaSummary();
    const {
        st, replicas, ids, aliveCount, totalCount, majority,
        quorumLossTarget, crashesToLoseQuorum, hasQuorum, followerAliveId
    } = meta;

    mergeSnapshotIntoFullWal(meta);

    // 0. Títulos e legendas dinâmicas para 3 AZs vs 5 Réplicas
    const isMultiFive = totalCount > 3;
    document.querySelectorAll('[data-bind="header-store-spec"]').forEach((el) => {
        el.textContent = isMultiFive
            ? `Raft (${totalCount} Réplicas · WAL + Dedup + Fencing)`
            : 'Raft (3 AZs · WAL + Dedup + Fencing)';
    });
    document.querySelectorAll('[data-bind="stage-panel-title"]').forEach((el) => {
        el.textContent = isMultiFive
            ? `⚡ Palco Arquitetural Vivo: Sync (TP2) → Ponte / Muro CP → Cluster Raft (${totalCount} Réplicas · TP3)`
            : '⚡ Palco Arquitetural Vivo: Sync (TP2) → Ponte / Muro CP → Triângulo Multi-AZ Raft (TP3)';
    });
    document.querySelectorAll('[data-bind="stage-panel-hint"]').forEach((el) => {
        el.textContent = `Sem quórum (${quorumLossTarget}/${totalCount}), o Store ergue o Muro CP (UNKNOWN) e o Sync continua entrando e saindo da SC sem deadlock.`;
    });
    document.querySelectorAll('[data-bind="raft-zone-title"]').forEach((el) => {
        el.textContent = isMultiFive ? `3. Cluster Store Raft (${totalCount} Réplicas)` : '3. Cluster Store Raft (3 AZs)';
    });
    document.querySelectorAll('[data-bind="wal-xray-title"]').forEach((el) => {
        el.textContent = `🧬 Raio-X do Log Replicado (WAL Completo das ${totalCount} Réplicas · RaftScope)`;
    });
    if (TP3State.dMode === 'demo' && TP3State.demoScene === 2) {
        document.querySelectorAll('[data-bind="demo-scene-summary"]').forEach((el) => {
            el.textContent = `${majority}/${totalCount} mantém quórum e elege líder; ${quorumLossTarget}/${totalCount} ergue Muro CP (UNKNOWN) preservando segurança de R.`;
        });
    }

    // 1. Feedback & status de carga
    const fb = TP3State.feedback;
    document.querySelectorAll('[data-bind="feedback-strip"]').forEach((el) => {
        el.textContent = fb.text;
        el.className = `dock-status-strip${fb.isError ? ' is-error' : (fb.isCp ? ' is-cp' : '')}`;
    });

    const w = TP3State.workload;
    const wlText = w.running
        ? `Status: <b style="color:#f59e0b;">Executando</b> · ${w.completed} / ${w.total}`
        : `Status: <b style="color:#00ffcc;">${escapeHtml(w.message)}</b> · ${w.completed} / ${w.total}`;
    document.querySelectorAll('[data-bind="workload-status-line"]').forEach((el) => {
        el.innerHTML = wlText;
    });

    document.querySelectorAll('[data-bind="btn-workload"]').forEach((btn) => {
        btn.innerText = w.running ? '⏹️ Parar Teste' : '▶️ Iniciar';
        btn.className = `${w.running ? 'btn-danger' : 'btn-success'} dock-btn`;
    });
    document.querySelectorAll('[data-bind="btn-single-write"], [data-bind="btn-arm-write"], [data-bind="btn-sync-off-quick"], [data-bind="btn-quick-m2b"], [data-bind="btn-quick-m3a"], [data-bind="btn-quick-m3b"]').forEach((btn) => {
        btn.disabled = w.running || singleWriteInFlight || isReplayMode;
    });
    const scSel = document.getElementById('dock-scenario-select');
    const reqInp = document.getElementById('dock-req-count');
    if (scSel) scSel.disabled = w.running || isReplayMode;
    if (reqInp) reqInp.disabled = w.running || isReplayMode;

    // 2. Controles únicos de falha no cabeçalho do Palco
    document.querySelectorAll('[data-bind="btn-crash-leader"]').forEach((btn) => {
        btn.disabled = isReplayMode || crashLeaderInFlight || forceQuorumLossInFlight || !st.leader_id || !hasQuorum;
        btn.title = !hasQuorum
            ? `Sem quórum Raft (${aliveCount}/${totalCount}) — não há líder para derrubar`
            : 'Derrubar líder Raft atual';
        btn.textContent = crashLeaderInFlight ? '⏳ Derrubando...' : '👑 Derrubar Líder';
    });

    document.querySelectorAll('[data-bind="btn-force-cp"]').forEach((btn) => {
        btn.disabled = isReplayMode || forceQuorumLossInFlight || recoverAllInFlight || !hasQuorum || (!followerAliveId && crashesToLoseQuorum <= 0);
        if (forceQuorumLossInFlight) {
            btn.textContent = '⏳ Forçando CP...';
        } else if (!hasQuorum) {
            btn.textContent = `🔒 Muro CP Ativo (${aliveCount}/${totalCount})`;
        } else if (crashesToLoseQuorum === 1) {
            btn.textContent = `💀 Derrubar +1 Réplica (Forçar ${quorumLossTarget}/${totalCount} CP)`;
        } else {
            btn.textContent = `💀 Derrubar ${crashesToLoseQuorum} Réplicas (Forçar ${quorumLossTarget}/${totalCount} CP)`;
        }
    });

    document.querySelectorAll('[data-bind="btn-recover-smart"]').forEach((btn) => {
        btn.disabled = isReplayMode || recoverAllInFlight || aliveCount >= totalCount;
        btn.textContent = recoverAllInFlight ? '⏳ Restaurando...' : '🔄 Restaurar Todas';
        // Quando em 1/3 (sem quórum), o CTA fica na Ponte Muro CP para não duplicar botões Restaurar
        btn.style.display = (!hasQuorum || aliveCount >= totalCount) ? 'none' : 'inline-flex';
    });

    // 3. KPIs e Pílulas
    document.querySelectorAll('[data-bind="kpi-leader"]').forEach((el) => {
        el.textContent = st.leader_id ? `👑 ${st.leader_id}` : '⚠️ Sem Líder';
        el.style.color = st.leader_id ? '#2ecc71' : '#ef4444';
    });
    document.querySelectorAll('[data-bind="kpi-term"]').forEach((el) => { el.textContent = st.term ?? 0; });
    document.querySelectorAll('[data-bind="kpi-r"]').forEach((el) => { el.textContent = st.r_counter ?? 0; });
    document.querySelectorAll('[data-bind="kpi-conv"]').forEach((el) => {
        el.textContent = st.converged ? '✅ Convergido' : '⚠️ Divergente';
        el.style.color = st.converged ? '#2ecc71' : '#f59e0b';
    });
    document.querySelectorAll('[data-bind="kpi-dedup"]').forEach((el) => { el.textContent = st.dedup_hits ?? 0; });
    document.querySelectorAll('[data-bind="kpi-fence"]').forEach((el) => {
        el.textContent = `${st.max_fencing_token ?? 0} / ${st.fencing_rejections ?? 0}`;
    });

    const quorumLabel = `Líder: ${st.leader_id || 'Sem Líder'} • T${st.term ?? 0} • Quórum ${aliveCount}/${totalCount}`;
    document.querySelectorAll('[data-bind="quorum-pill"]').forEach((el) => {
        el.textContent = quorumLabel;
        el.className = `tp3-status-pill ${st.leader_id && hasQuorum ? 'pill-ok' : 'pill-warn'}`;
    });

    const armedHooks = [];
    ids.forEach((id) => {
        const hk = replicas[id]?.active_hooks || [];
        if (hk.length > 0) armedHooks.push(`${id}: ${hk.join(', ')}`);
    });
    document.querySelectorAll('[data-bind="hook-pill"]').forEach((el) => {
        el.textContent = armedHooks.length > 0 ? `Hook armado (${armedHooks.join(' | ')})` : 'Nenhum hook armado';
        el.className = `tp3-status-pill ${armedHooks.length > 0 ? 'pill-warn' : ''}`;
    });

    // 4. Atualização automática de feedback quando eleição conclui
    if (TP3State.awaitingElectionFromLeader) {
        if (ids.length > 0 && !hasQuorum) {
            setTp3Feedback(`🔒 Quórum perdido (${aliveCount}/${totalCount}) — Store pausado em modo CP. Escritas retornam UNKNOWN e Sync segue livre.`, false, true);
            TP3State.awaitingElectionFromLeader = null;
        } else if (st.leader_id && st.leader_id !== TP3State.awaitingElectionFromLeader) {
            setTp3Feedback(`👑 Novo líder eleito: ${st.leader_id} (Termo ${st.term ?? 0} · Quórum ${aliveCount}/${totalCount}).`);
            TP3State.awaitingElectionFromLeader = null;
        }
    }

    // 5. Render dos painéis visuais e inspetor
    patchQueueDisplay();
    patchBridgeAndCpWall(meta);
    patchSyncRingSvg();
    patchRaftTriangleSvgAndCards(meta);
    patchWalXrayTracks(meta);
    patchInspectorShared(meta);
}

function patchQueueDisplay() {
    const queueItems = [];
    Object.keys(TP3State.nextQueues).forEach((owner) => {
        const q = TP3State.nextQueues[owner] || [];
        let prev = owner;
        q.forEach((nxt) => {
            queueItems.push(`${prev} → ${nxt}`);
            prev = nxt;
        });
    });
    const queueText = queueItems.length > 0 ? queueItems.join(' | ') : 'vazia (nenhum nó aguardando)';
    document.querySelectorAll('[data-bind="sync-queue-hint"]').forEach((el) => {
        el.textContent = `📬 Fila FIFO (next): ${queueText}`;
        el.style.color = queueItems.length > 0 ? '#fb923c' : '#94a3b8';
    });
    const qDisp = document.getElementById('queue-display');
    if (qDisp) {
        qDisp.textContent = queueText;
        qDisp.style.color = queueItems.length > 0 ? '#fb923c' : '#cbd5e1';
    }
}

function patchBridgeAndCpWall(meta) {
    const { ids, aliveCount, totalCount, hasQuorum } = meta;
    const cpPaused = ids.length > 0 && !hasQuorum;
    const now = Date.now();
    const last = TP3State.bridge.lastOutcome;
    const recentPulse = last && now < TP3State.bridge.pulseUntilMs;
    const isFence = last && last.outcome === 'STALE_FENCING_TOKEN' && recentPulse;

    document.querySelectorAll('[data-bind="bridge-zone"]').forEach((zone) => {
        const modePill = zone.querySelector('[data-bind="bridge-mode-pill"]');
        const track = zone.querySelector('[data-bind="bridge-track"]');
        const subs = zone.querySelector('[data-bind="bridge-substats"]');
        if (!modePill || !track || !subs) return;

        if (cpPaused) {
            zone.className = 'stage-zone bridge-zone mode-cp';
            modePill.textContent = `🔒 MURO CP (${aliveCount}/${totalCount})`;
            modePill.className = 'tp3-status-pill pill-warn';

            const pktTxt = (last && last.outcome === 'UNKNOWN')
                ? `⚠️ ${escapeHtml(last.nodeId || 'node')} bateu no Muro CP → UNKNOWN`
                : '🔒 Store sem quórum: escritas bloqueadas (UNKNOWN)';
            const nextTrackHtml = `
                <div class="bridge-rail"></div>
                <div style="display:flex; flex-direction:column; align-items:center; gap:5px; z-index:2;">
                    <div class="cp-wall-bar">${pktTxt}</div>
                    ${!isReplayMode ? `<button class="tp3-btn-mini" ${recoverAllInFlight ? 'disabled' : ''} onclick="recoverAllStores()">${recoverAllInFlight ? '⏳ Restaurando...' : '🔄 Restaurar Quórum'}</button>` : ''}
                </div>
            `;
            const nextSubsHtml = `
                <span class="bridge-chip chip-safe">🔓 Sync entra e libera token (0 deadlock)</span>
                <span class="bridge-chip">Bloqueios CP: <b>${TP3State.bridge.cpBlockedCount}</b></span>
            `;
            if (track.dataset.lastHtml !== nextTrackHtml) {
                track.innerHTML = nextTrackHtml;
                track.dataset.lastHtml = nextTrackHtml;
            }
            if (subs.dataset.lastHtml !== nextSubsHtml) {
                subs.innerHTML = nextSubsHtml;
                subs.dataset.lastHtml = nextSubsHtml;
            }
        } else if (isFence) {
            zone.className = 'stage-zone bridge-zone mode-fence';
            modePill.textContent = '🛡️ ESCUDO 409';
            modePill.className = 'tp3-status-pill';
            const nextTrackHtml = `
                <div class="bridge-rail"></div>
                <div class="bridge-packet-pill pkt-fence">
                    🛡️ 409 STALE_FENCING_TOKEN (f=${last.fencingToken ?? '?'} &lt; ${last.maxFence ?? '?'})
                </div>
            `;
            const nextSubsHtml = `
                <span class="bridge-chip">Rejeições F1: <b>${TP3State.store.fencing_rejections ?? 0}</b></span>
                <span class="bridge-chip chip-safe">R protegido contra escrita atrasada</span>
            `;
            if (track.dataset.lastHtml !== nextTrackHtml) {
                track.innerHTML = nextTrackHtml;
                track.dataset.lastHtml = nextTrackHtml;
            }
            if (subs.dataset.lastHtml !== nextSubsHtml) {
                subs.innerHTML = nextSubsHtml;
                subs.dataset.lastHtml = nextSubsHtml;
            }
        } else {
            zone.className = 'stage-zone bridge-zone mode-ok';
            modePill.textContent = 'CANAL ATIVO';
            modePill.className = 'tp3-status-pill pill-ok';
            let pktCls = 'bridge-packet-pill';
            let pktMsg = `Pronto → Líder ${escapeHtml(TP3State.store.leader_id || 'Raft')}`;
            if (last && last.outcome === 'COMMITTED') {
                pktCls += ' pkt-committed';
                const ded = last.deduplicated ? ' · ♻️ DEDUP' : '';
                pktMsg = `✅ ${escapeHtml(last.nodeId)} · R=${last.rValue ?? TP3State.store.r_counter ?? 0}${ded}`;
            } else if (last && last.outcome === 'STALE_FENCING_TOKEN') {
                pktCls += ' pkt-fence';
                pktMsg = `🛡️ Último 409 Fencing bloqueado (${escapeHtml(last.requestId || 'F1')})`;
            }
            const nextTrackHtml = `<div class="bridge-rail"></div><div class="${pktCls}">${pktMsg}</div>`;
            const nextSubsHtml = `
                <span class="bridge-chip chip-safe">🔓 Exclusão mútua ativa</span>
                <span class="bridge-chip">Fence max: <b>${TP3State.store.max_fencing_token ?? 0}</b></span>
            `;
            if (track.dataset.lastHtml !== nextTrackHtml) {
                track.innerHTML = nextTrackHtml;
                track.dataset.lastHtml = nextTrackHtml;
            }
            if (subs.dataset.lastHtml !== nextSubsHtml) {
                subs.innerHTML = nextSubsHtml;
                subs.dataset.lastHtml = nextSubsHtml;
            }
        }
    });
}

function bindSyncRingInteractions(svg) {
    if (!svg || svg.dataset.syncClickBound === '1') return;
    svg.dataset.syncClickBound = '1';

    svg.addEventListener('click', (e) => {
        const nodeBtn = e.target?.closest?.('.sync-node-btn');
        if (!nodeBtn || nodeBtn.classList?.contains('is-disabled')) return;
        const nid = nodeBtn.getAttribute?.('data-node-id') || nodeBtn.dataset?.nodeId;
        if (nid) triggerSingleWrite(nid);
    });

    svg.addEventListener('keydown', (e) => {
        if (e.key !== 'Enter' && e.key !== ' ') return;
        const nodeBtn = e.target?.closest?.('.sync-node-btn');
        if (!nodeBtn || nodeBtn.classList?.contains('is-disabled')) return;
        e.preventDefault();
        const nid = nodeBtn.getAttribute?.('data-node-id') || nodeBtn.dataset?.nodeId;
        if (nid) triggerSingleWrite(nid);
    });
}

function patchSyncRingSvg() {
    const svgs = document.querySelectorAll('[data-bind="sync-ring-svg"]');
    if (svgs.length === 0) return;

    const nodes = getSortedSyncNodes().slice(0, 5);
    const coords = [
        { x: 140, y: 34 },
        { x: 236, y: 84 },
        { x: 202, y: 172 },
        { x: 78, y: 172 },
        { x: 44, y: 84 }
    ];
    const pos = {};
    nodes.forEach((n, i) => { pos[n] = coords[i % coords.length]; });

    const edgesSvg = Object.entries(TP3State.fathers).map(([child, parent]) => {
        const a = pos[child];
        const b = pos[parent];
        if (!a || !b || child === parent) return '';
        const dx = b.x - a.x;
        const dy = b.y - a.y;
        const len = Math.hypot(dx, dy) || 1;
        const ux = dx / len;
        const uy = dy / len;
        return `<line x1="${(a.x + ux * 20).toFixed(1)}" y1="${(a.y + uy * 20).toFixed(1)}" x2="${(b.x - ux * 22).toFixed(1)}" y2="${(b.y - uy * 22).toFixed(1)}" stroke="#64748b" stroke-width="1.8" marker-end="url(#tp3-arrow)" />`;
    }).join('');

    const isViolation = TP3State.nodesInCS.size > 1;
    const canClick = !TP3State.workload.running && !singleWriteInFlight && !isReplayMode;
    const nodesSvg = nodes.map((nid) => {
        const p = pos[nid];
        const hasTok = nid === TP3State.tokenHolder;
        const inCs = TP3State.nodesInCS.has(nid);
        const isPending = singleWriteTargetNode === nid;
        let fill = '#1e3a8a';
        let stroke = '#38bdf8';
        let sw = 2;
        if (inCs && isViolation) { fill = '#991b1b'; stroke = '#ef4444'; sw = 3.5; }
        else if (inCs) { fill = '#c2410c'; stroke = '#fb923c'; sw = 3.5; }
        else if (hasTok) { fill = '#15803d'; stroke = '#facc15'; sw = 3; }
        const badge = hasTok ? '👑' : (inCs ? (isViolation ? '⚠️' : '⚡') : '');
        const shortLabel = nid.replace('node', 'N');
        const tooltip = isReplayMode
            ? `${nid} (modo replay — somente leitura)`
            : (isPending
                ? `Disparando escrita via ${nid}...`
                : (canClick
                    ? `Clique para disparar +1 escrita via ${nid}`
                    : `${nid} — aguarde a execução atual finalizar`));
        const cls = `sync-node-btn${canClick ? '' : ' is-disabled'}${isPending ? ' is-pending' : ''}`;
        return `
            <g class="${cls}" data-node-id="${escapeHtml(nid)}" role="button" tabindex="${canClick ? '0' : '-1'}" aria-disabled="${canClick ? 'false' : 'true'}" aria-label="Disparar +1 escrita via ${escapeHtml(nid)}">
                <title>${escapeHtml(tooltip)}</title>
                <circle class="sync-node-hover-ring" cx="${p.x}" cy="${p.y}" r="23" fill="none" stroke="${stroke}" stroke-width="2" />
                ${isPending ? `<circle class="sync-node-pending-ring" cx="${p.x}" cy="${p.y}" r="25" fill="none" stroke="#38bdf8" stroke-width="2" stroke-dasharray="4 3" />` : ''}
                ${inCs ? `<circle cx="${p.x}" cy="${p.y}" r="25" fill="none" stroke="${stroke}" stroke-opacity="0.45" stroke-width="2" />` : ''}
                <circle class="sync-node-core" cx="${p.x}" cy="${p.y}" r="19" fill="${fill}" stroke="${stroke}" stroke-width="${sw}" />
                <text x="${p.x}" y="${p.y + 4}" text-anchor="middle" fill="#fff" font-size="10.5" font-weight="700">${escapeHtml(shortLabel)}${badge}</text>
            </g>
        `;
    }).join('');

    const svgInner = `
        <defs>
            <marker id="tp3-arrow" viewBox="0 0 10 10" refX="8" refY="5" markerWidth="6" markerHeight="6" orient="auto-start-reverse">
                <path d="M 0 1 L 10 5 L 0 9 z" fill="#94a3b8" />
            </marker>
        </defs>
        ${edgesSvg}
        ${nodesSvg}
    `;
    svgs.forEach((svg) => {
        bindSyncRingInteractions(svg);
        if (svg.dataset.lastSvg !== svgInner) {
            svg.innerHTML = svgInner;
            svg.dataset.lastSvg = svgInner;
        }
    });

    const hintText = isReplayMode
        ? 'Modo replay — visualização somente leitura'
        : (singleWriteInFlight && singleWriteTargetNode
            ? `⏳ Disparando escrita via ${singleWriteTargetNode}...`
            : (TP3State.workload.running
                ? '⏳ Aguarde a execução atual terminar para clicar em um nó'
                : 'Clique em N1–N5 para disparar +1 escrita por esse nó'));
    document.querySelectorAll('[data-bind="sync-click-hint"]').forEach((el) => {
        el.textContent = hintText;
    });

    document.querySelectorAll('[data-bind="stage-token-badge"]').forEach((el) => {
        el.textContent = `👑 ${TP3State.tokenHolder} · fence max ${TP3State.store.max_fencing_token ?? 0}`;
    });
}

function patchRaftTriangleSvgAndCards(meta) {
    const { st, replicas, ids, aliveCount, totalCount, hasQuorum } = meta;
    const storeIds = ids.length > 0 ? ids : ['store1', 'store2', 'store3'];
    const isMultiFive = storeIds.length > 3;

    document.querySelectorAll('[data-bind="raft-term-badge"]').forEach((el) => {
        el.textContent = `Termo ${st.term ?? 0} · R=${st.r_counter ?? 0}`;
    });

    const stages = document.querySelectorAll('[data-bind="raft-graph-stage"]');
    if (stages.length === 0) return;

    // Coordenadas normalizadas em % (x, y) — compartilhadas entre os cards-nós e as arestas SVG (viewBox 0..1000)
    const anchors = {};
    const edgeList = [];
    const edgeSet = new Set();
    const addEdge = (a, b) => {
        if (!anchors[a] || !anchors[b] || a === b) return;
        const key = a < b ? `${a}|${b}` : `${b}|${a}`;
        if (edgeSet.has(key)) return;
        edgeSet.add(key);
        edgeList.push([a, b]);
    };

    let quorumTopPct = 53;
    if (!isMultiFive) {
        const triPositions = [
            { x: 24, y: 79 }, // store1 (base esquerda)
            { x: 50, y: 20 }, // store2 (topo)
            { x: 76, y: 79 }  // store3 (base direita)
        ];
        storeIds.slice(0, 3).forEach((sid, idx) => {
            anchors[sid] = triPositions[idx] || { x: 50, y: 50 };
        });
        for (let i = 0; i < storeIds.length; i++) {
            for (let j = i + 1; j < storeIds.length; j++) {
                addEdge(storeIds[i], storeIds[j]);
            }
        }
    } else {
        quorumTopPct = 52;
        const n = storeIds.length;
        const fivePositions = [
            { x: 50, y: 14 }, // store1 (topo)
            { x: 82, y: 43 }, // store2 (dir. superior)
            { x: 71, y: 85 }, // store3 (dir. inferior)
            { x: 29, y: 85 }, // store4 (esq. inferior)
            { x: 18, y: 43 }  // store5 (esq. superior)
        ];
        storeIds.forEach((sid, idx) => {
            if (n === 5 && fivePositions[idx]) {
                anchors[sid] = fivePositions[idx];
            } else {
                const angle = (-Math.PI / 2) + (idx * 2 * Math.PI) / n;
                anchors[sid] = {
                    x: Math.round(50 + 34 * Math.cos(angle)),
                    y: Math.round(50 + 36 * Math.sin(angle))
                };
            }
        });
        for (let i = 0; i < n; i++) {
            addEdge(storeIds[i], storeIds[(i + 1) % n]);
        }
        const leaderId = st.leader_id && replicas[st.leader_id]?.alive ? st.leader_id : null;
        if (leaderId) {
            storeIds.forEach((sid) => {
                if (sid !== leaderId) addEdge(leaderId, sid);
            });
        }
    }

    const linesSvg = edgeList.map(([aId, bId]) => {
        const p1 = anchors[aId];
        const p2 = anchors[bId];
        const ra = replicas[aId];
        const rb = replicas[bId];
        const bothAlive = ra?.alive && rb?.alive;
        const hasLeader = bothAlive && (ra?.role === 'LEADER' || rb?.role === 'LEADER');
        const stroke = !bothAlive ? '#ef4444' : (hasLeader ? '#2ecc71' : '#38bdf8');
        const dash = !bothAlive ? 'stroke-dasharray="6 5" opacity="0.45"' : (hasLeader ? 'opacity="0.85"' : 'opacity="0.55"');
        const width = hasLeader ? 2.6 : 1.5;
        return `<line x1="${p1.x * 10}" y1="${p1.y * 10}" x2="${p2.x * 10}" y2="${p2.y * 10}" stroke="${stroke}" stroke-width="${width}" vector-effect="non-scaling-stroke" ${dash} />`;
    }).join('');

    const quorumPillHtml = `
        <span class="raft-quorum-pill ${hasQuorum ? 'is-ok' : 'is-cp'}">
            ${hasQuorum ? `Quórum ${aliveCount}/${totalCount}` : `${aliveCount}/${totalCount} · CP`}
        </span>
    `;

    const nodesHtml = storeIds.map((sid) => {
        const p = anchors[sid] || { x: 50, y: 50 };
        const r = replicas[sid] || { store_id: sid, role: 'CRASHED', alive: false };
        const isAlive = Boolean(r.alive);
        const role = isAlive ? (r.role || 'FOLLOWER') : 'CRASHED';
        const roleCls = `role-${role.toLowerCase()}`;
        const icon = role === 'LEADER' ? '👑' : (role === 'CRASHED' ? '💀' : (role === 'CANDIDATE' ? '🟠' : '🔵'));
        const tag = getStoreZoneTag(sid, totalCount);
        const logPreview = (r.recent_log || []).slice(-6).map((e) => {
            const uncommitted = Number(e.index) > Number(r.commit_index || 0);
            const noop = e.type === 'NOOP';
            return `<span class="mini-wal-dot ${uncommitted ? 'is-uncommitted' : ''} ${noop ? 'is-noop' : ''}" title="#${e.index} T${e.term} ${e.type}"></span>`;
        }).join('');
        const hooks = (r.active_hooks || []).length > 0
            ? `<div class="raft-node-hook" title="Hook armado: ${escapeHtml(r.active_hooks.join(', '))}">🪝 ${escapeHtml(r.active_hooks.join(', '))}</div>`
            : '';
        const metricsLine = isMultiFive
            ? `T${r.term ?? 0} · L${r.log_length ?? 0} · C${r.commit_index ?? 0} · R=${r.counter ?? 0}`
            : `T${r.term ?? 0} · Log ${r.log_length ?? 0} · C${r.commit_index ?? 0} · R=${r.counter ?? 0}`;

        return `
            <div class="raft-vertex-card raft-graph-node ${roleCls}" style="left:${p.x}%; top:${p.y}%;">
                <div class="raft-node-head">
                    <span class="raft-node-id">${icon} <b>${sid}</b><span class="az-tag">${tag}</span></span>
                    <span class="store-role-badge role-${role}" style="font-size:0.78em; padding:1px 6px;">${role}</span>
                </div>
                <div class="raft-node-metrics">${metricsLine}</div>
                <div class="mini-wal-dots">${logPreview || '<span style="color:#64748b;">WAL vazio</span>'}</div>
                ${hooks}
            </div>
        `;
    }).join('');

    stages.forEach((stage) => {
        stage.classList.toggle('is-five', isMultiFive);
        const edgesSvg = stage.querySelector('[data-bind="raft-graph-edges"]');
        if (edgesSvg) edgesSvg.innerHTML = linesSvg;
        const centerEl = stage.querySelector('[data-bind="raft-quorum-center"]');
        if (centerEl) {
            centerEl.style.top = `${quorumTopPct}%`;
            centerEl.innerHTML = quorumPillHtml;
        }
        const nodesEl = stage.querySelector('[data-bind="raft-graph-nodes"]');
        if (nodesEl) nodesEl.innerHTML = nodesHtml;
    });
}

// ============================================================================
// RAIO-X DO WAL COMPLETO + SCROLL SINCRONIZADO + FADE/BLUR NAS BORDAS
// ============================================================================
function isStoreActionBlocked(sid) {
    const until = storeActionCooldownUntil.get(sid) || 0;
    if (until > 0 && until <= Date.now()) {
        storeActionCooldownUntil.delete(sid);
    }
    return storeActionInFlight.has(sid)
        || recoverAllInFlight
        || (storeActionCooldownUntil.get(sid) || 0) > Date.now();
}

function setStoreCooldown(sid, ms = 1550) {
    if (!sid) return;
    const until = Date.now() + ms;
    storeActionCooldownUntil.set(sid, until);
    const prevTimer = storeActionCooldownTimers.get(sid);
    if (prevTimer) clearTimeout(prevTimer);
    const scheduleRelease = () => {
        const remaining = (storeActionCooldownUntil.get(sid) || 0) - Date.now();
        if (remaining > 0) {
            storeActionCooldownTimers.set(sid, setTimeout(scheduleRelease, remaining + 25));
            return;
        }
        storeActionCooldownUntil.delete(sid);
        storeActionCooldownTimers.delete(sid);
        patchAll();
    };
    storeActionCooldownTimers.set(sid, setTimeout(scheduleRelease, ms + 40));
}

function getWidestWalScroller() {
    const scrollers = Array.from(document.querySelectorAll('.wal-slots-scroll'));
    if (scrollers.length === 0) return null;
    return scrollers.reduce((best, cur) => (cur.scrollWidth > best.scrollWidth ? cur : best), scrollers[0]);
}

function isWalScrollAtLatest(sc) {
    if (TP3State.walOrder === 'desc') return sc.scrollLeft <= 28;
    return (sc.scrollWidth - sc.clientWidth - sc.scrollLeft) <= 28;
}

function updateWalFadeStates() {
    const scrollers = Array.from(document.querySelectorAll('.wal-slots-scroll'));
    if (scrollers.length === 0) return;

    let anyLeftHidden = false;
    let anyRightHidden = false;
    scrollers.forEach((sc) => {
        const vp = sc.closest('.wal-slots-viewport');
        if (!vp) return;
        const leftHidden = sc.scrollLeft > 8;
        const rightHidden = (sc.scrollWidth - sc.clientWidth - sc.scrollLeft) > 8;
        vp.classList.toggle('has-left-fade', leftHidden);
        vp.classList.toggle('has-right-fade', rightHidden);
        if (leftHidden) anyLeftHidden = true;
        if (rightHidden) anyRightHidden = true;
    });

    const btnStart = document.getElementById('btn-wal-start');
    if (btnStart) {
        btnStart.style.display = anyLeftHidden ? 'inline-flex' : 'none';
    }
    const btnEnd = document.getElementById('btn-wal-end');
    if (btnEnd) {
        btnEnd.style.display = anyRightHidden ? 'inline-flex' : 'none';
    }
}

function attachWalScrollSync() {
    const scrollers = Array.from(document.querySelectorAll('.wal-slots-scroll'));
    scrollers.forEach((sc) => {
        if (sc.dataset.scrollSyncBound === '1') return;
        sc.dataset.scrollSyncBound = '1';
        sc.addEventListener('scroll', () => {
            if (isSyncingWalScroll) return;
            isSyncingWalScroll = true;
            const targetLeft = sc.scrollLeft;
            TP3State.walSavedScrollLeft = targetLeft;
            TP3State.walPinnedLatest = isWalScrollAtLatest(sc);
            document.querySelectorAll('.wal-slots-scroll').forEach((other) => {
                if (other !== sc && Math.abs(other.scrollLeft - targetLeft) > 1) {
                    other.scrollLeft = targetLeft;
                }
            });
            updateWalFadeStates();
            isSyncingWalScroll = false;
        }, { passive: true });
    });
}

function scrollWalToEdge(edge) {
    if (walProgrammaticTimer) {
        clearTimeout(walProgrammaticTimer);
        walProgrammaticTimer = null;
    }
    isSyncingWalScroll = true;
    const isStart = edge === 'start';
    TP3State.walPinnedLatest = isStart
        ? (TP3State.walOrder === 'desc')
        : (TP3State.walOrder === 'asc');
    const scrollers = document.querySelectorAll('.wal-slots-scroll');
    let lastTarget = 0;
    scrollers.forEach((sc) => {
        const maxLeft = Math.max(0, sc.scrollWidth - sc.clientWidth);
        const target = isStart ? 0 : maxLeft;
        sc.scrollLeft = target;
        lastTarget = target;
    });
    TP3State.walSavedScrollLeft = lastTarget;
    updateWalFadeStates();
    requestAnimationFrame(() => {
        updateWalFadeStates();
        isSyncingWalScroll = false;
    });
}

function scrollWalToStart() {
    scrollWalToEdge('start');
}

function scrollWalToEnd() {
    scrollWalToEdge('end');
}

let walProgrammaticTimer = null;

function nudgeWalScroll(direction) {
    const scrollers = Array.from(document.querySelectorAll('.wal-slots-scroll'));
    if (scrollers.length === 0) return;
    const ref = scrollers[0];
    const maxScroll = Math.max(0, ref.scrollWidth - ref.clientWidth);
    const step = Math.max(264, Math.round(ref.clientWidth * 0.45));
    const target = Math.max(0, Math.min(maxScroll, ref.scrollLeft + direction * step));

    TP3State.walSavedScrollLeft = target;
    TP3State.walPinnedLatest = TP3State.walOrder === 'desc' ? (target <= 28) : ((maxScroll - target) <= 28);
    isSyncingWalScroll = true;
    scrollers.forEach((sc) => {
        sc.scrollTo({ left: target, behavior: 'smooth' });
    });
    if (walProgrammaticTimer) clearTimeout(walProgrammaticTimer);
    walProgrammaticTimer = setTimeout(() => {
        isSyncingWalScroll = false;
        scrollers.forEach((sc) => {
            if (Math.abs(sc.scrollLeft - target) > 2) sc.scrollLeft = target;
        });
        updateWalFadeStates();
    }, 320);
}

function buildWalTrackShellHTML(sid, totalCount) {
    return `
        <div class="wal-track role-follower" data-wal-store="${sid}">
            <div class="wal-meta-col">
                <div class="wal-meta-top">
                    <div style="display:flex; align-items:center; gap:6px;">
                        <b>${sid}</b>
                        <span class="az-tag" data-wal-field="zone">${getStoreZoneTag(sid, totalCount)}</span>
                    </div>
                    <span class="store-role-badge role-FOLLOWER" data-wal-field="role">FOLLOWER</span>
                </div>
                <div class="wal-meta-nums">
                    <span>T: <b data-wal-field="term">0</b></span>
                    <span>Log: <b data-wal-field="log">0</b></span>
                    <span>Commit: <b data-wal-field="commit">0</b></span>
                    <span>R: <b data-wal-field="counter">0</b></span>
                    <span>Confl.: <b data-wal-field="confl">0</b></span>
                </div>
                <div class="wal-meta-hook" data-wal-field="hook" style="display:none;"></div>
                <button type="button" class="store-card-action" data-wal-field="action-btn" style="margin-top:2px;" onclick="toggleStoreCrashRecover('${sid}')">💀 Derrubar ${sid}</button>
            </div>
            <div class="wal-slots-viewport">
                <button type="button" class="wal-scroll-btn wal-scroll-left" onclick="nudgeWalScroll(-1)" title="Rolar entradas à esquerda" aria-label="Rolar WAL para a esquerda"><svg width="14" height="14" viewBox="0 0 16 16" fill="none" aria-hidden="true"><polyline points="10.5,3 5.5,8 10.5,13" stroke="currentColor" stroke-width="2.2" stroke-linecap="round" stroke-linejoin="round"/></svg></button>
                <div class="wal-slots-scroll">
                    <div class="wal-slots-row" data-wal-field="slots"></div>
                </div>
                <button type="button" class="wal-scroll-btn wal-scroll-right" onclick="nudgeWalScroll(1)" title="Rolar entradas à direita" aria-label="Rolar WAL para a direita"><svg width="14" height="14" viewBox="0 0 16 16" fill="none" aria-hidden="true"><polyline points="5.5,3 10.5,8 5.5,13" stroke="currentColor" stroke-width="2.2" stroke-linecap="round" stroke-linejoin="round"/></svg></button>
            </div>
        </div>
    `;
}

function patchWalXrayTracks(meta) {
    const containers = document.querySelectorAll('[data-bind="wal-tracks"]');
    if (containers.length === 0) return;

    const { replicas, ids } = meta;
    const storeIds = ids.length > 0 ? ids : ['store1', 'store2', 'store3'];
    const storeIdsKey = storeIds.join(',');

    // Garante estrutura DOM persistente por trilha: só recria se a lista de stores mudar (3 <-> 5 ou mount inicial).
    // Assim os botões Derrubar/Reintegrar NUNCA são destruídos nem piscam quando chegam novos termos!
    let shellRebuilt = false;
    containers.forEach((c) => {
        if (c.dataset.walStoreIds !== storeIdsKey) {
            c.innerHTML = storeIds.map((sid) => buildWalTrackShellHTML(sid, storeIds.length)).join('');
            c.dataset.walStoreIds = storeIdsKey;
            shellRebuilt = true;
        }
    });
    if (shellRebuilt) {
        TP3State.lastWalFingerprint = '';
        attachWalScrollSync();
    }

    // Atualiza metadados e estado dos botões in-place SEMPRE (sem depender do fingerprint dos slots WAL).
    // Corrige definitivamente o botão travado em disabled após expirar cooldown sem carga.
    containers.forEach((c) => {
        storeIds.forEach((sid) => {
            const track = c.querySelector(`.wal-track[data-wal-store="${sid}"]`);
            if (!track) return;
            const r = replicas[sid] || { store_id: sid, role: 'CRASHED', alive: false };
            const isAlive = Boolean(r.alive);
            const role = isAlive ? (r.role || 'FOLLOWER') : 'CRASHED';
            const commitIdx = Number(r.commit_index || 0);
            const isPending = storeActionInFlight.has(sid) || (recoverAllInFlight && !isAlive);
            const btnCls = isAlive ? 'store-card-action' : 'store-card-action action-recover';
            const btnLbl = isPending
                ? (isAlive ? `⏳ Derrubando ${sid}...` : `⏳ Reintegrando ${sid}...`)
                : (isAlive ? `💀 Derrubar ${sid}` : `🔄 Reintegrar ${sid}`);
            const shouldDisable = isReplayMode || isStoreActionBlocked(sid);
            const hooksText = (r.active_hooks || []).length > 0 ? `🪝 Hook armado: ${r.active_hooks.join(', ')}` : '';

            const targetTrackCls = `wal-track role-${role.toLowerCase()}`;
            if (track.className !== targetTrackCls) track.className = targetTrackCls;

            const zoneEl = track.querySelector('[data-wal-field="zone"]');
            const nextZone = getStoreZoneTag(sid, storeIds.length);
            if (zoneEl && zoneEl.textContent !== nextZone) zoneEl.textContent = nextZone;

            const roleEl = track.querySelector('[data-wal-field="role"]');
            if (roleEl) {
                const nextRoleCls = `store-role-badge role-${role}`;
                if (roleEl.className !== nextRoleCls) roleEl.className = nextRoleCls;
                if (roleEl.textContent !== role) roleEl.textContent = role;
            }

            const setText = (field, val) => {
                const el = track.querySelector(`[data-wal-field="${field}"]`);
                const s = String(val);
                if (el && el.textContent !== s) el.textContent = s;
            };
            setText('term', r.term ?? 0);
            setText('log', r.log_length ?? 0);
            setText('commit', commitIdx);
            setText('counter', r.counter ?? 0);
            setText('confl', r.log_conflicts_resolved ?? 0);

            const hookEl = track.querySelector('[data-wal-field="hook"]');
            if (hookEl) {
                if (hooksText) {
                    if (hookEl.textContent !== hooksText) hookEl.textContent = hooksText;
                    hookEl.style.display = '';
                } else {
                    hookEl.style.display = 'none';
                }
            }

            const btnEl = track.querySelector('[data-wal-field="action-btn"]');
            if (btnEl) {
                if (btnEl.className !== btnCls) btnEl.className = btnCls;
                if (btnEl.textContent !== btnLbl) btnEl.textContent = btnLbl;
                if (btnEl.disabled !== shouldDisable) btnEl.disabled = shouldDisable;
            }
        });
    });

    let maxIdx = 0;
    const byStoreMap = {};
    const noopSet = new Set();

    storeIds.forEach((sid) => {
        const r = replicas[sid] || {};
        const full = TP3State.fullWalByStore[sid];
        const entries = (Array.isArray(full) && full.length > 0)
            ? full
            : (Array.isArray(r.recent_log) ? r.recent_log : []);
        const map = {};
        entries.forEach((e) => {
            const idx = Number(e.index);
            if (!isNaN(idx) && idx > 0) {
                map[idx] = e;
                if (idx > maxIdx) maxIdx = idx;
                if (e.type === 'NOOP') noopSet.add(idx);
            }
        });
        byStoreMap[sid] = map;
        const ll = Number(r.log_length || 0);
        if (ll > maxIdx) maxIdx = ll;
    });

    const startIdx = (maxIdx > 0 && TP3State.walLimit > 0)
        ? Math.max(1, maxIdx - TP3State.walLimit + 1)
        : 1;
    const endIdx = maxIdx;

    const allWalBtn = document.getElementById('wal-limit-all-btn');
    if (allWalBtn) {
        allWalBtn.textContent = maxIdx > 0 ? `Todas (${maxIdx})` : 'Todas';
    }

    // Atualiza pill informativo no cabeçalho
    const walPill = document.getElementById('wal-window-pill');
    if (walPill) {
        walPill.textContent = maxIdx > 0
            ? `WAL: #${startIdx}–#${endIdx} (${maxIdx} slots · ${noopSet.size} NOOP)`
            : 'WAL: 0 entradas';
    }

    // Dirty-check exclusivamente para os slots do WAL (mudanças de termo/role sem alterar slots não re-renderizam nada)
    const fpParts = storeIds.map((sid) => {
        const r = replicas[sid] || {};
        const eMap = byStoreMap[sid] || {};
        let windowHash = 2166136261;
        let visibleCount = 0;
        for (let i = startIdx; i <= endIdx; i++) {
            const en = eMap[i];
            if (!en) continue;
            visibleCount += 1;
            const tCode = en.type === 'NOOP' ? 2 : 1;
            const reqLen = en.request_id ? String(en.request_id).length : 0;
            windowHash ^= (i & 0xffff) ^ ((Number(en.term || 0) & 0xff) << 16) ^ (tCode << 24) ^ ((reqLen & 0x1f) << 26);
            windowHash = Math.imul(windowHash, 16777619) >>> 0;
        }
        return [
            sid, r.log_length, r.commit_index,
            Object.keys(eMap).length,
            visibleCount,
            windowHash
        ].join(';');
    });
    const fingerprint = `${storeIdsKey}:${TP3State.walLimit}:${TP3State.walOrder}:${maxIdx}::${fpParts.join('||')}`;
    if (fingerprint === TP3State.lastWalFingerprint) {
        return;
    }

    // Preserva scroll atual apenas se a restauração anterior já concluiu (evita ler scrollLeft=0 de DOM recém-recriado)
    if (walScrollRestored) {
        const widestBefore = getWidestWalScroller();
        if (widestBefore) {
            TP3State.walPinnedLatest = isWalScrollAtLatest(widestBefore);
            TP3State.walSavedScrollLeft = widestBefore.scrollLeft;
        }
    }
    TP3State.lastWalFingerprint = fingerprint;

    const indices = [];
    if (maxIdx > 0) {
        if (TP3State.walOrder === 'desc') {
            for (let i = endIdx; i >= startIdx; i--) indices.push(i);
        } else {
            for (let i = startIdx; i <= endIdx; i++) indices.push(i);
        }
    }

    const slotsByStore = {};
    storeIds.forEach((sid) => {
        const r = replicas[sid] || { store_id: sid, role: 'CRASHED', alive: false };
        const commitIdx = Number(r.commit_index || 0);
        const eMap = byStoreMap[sid] || {};

        let slotsHTML = '';
        if (maxIdx === 0) {
            slotsHTML = '<div class="wal-slot is-empty" style="width:200px;">Nenhuma entrada WAL ainda</div>';
        } else {
            let commitDividerPlaced = false;
            const dividerHtml = `
                <div class="commit-divider-wrap" title="Fronteira de commit_index = ${commitIdx}">
                    <span class="commit-divider-pill">✔ ${commitIdx}</span>
                    <div class="commit-divider-line"></div>
                </div>
            `;
            for (const idx of indices) {
                if (TP3State.walOrder === 'desc' && !commitDividerPlaced && idx === commitIdx) {
                    slotsHTML += dividerHtml;
                    commitDividerPlaced = true;
                }
                const entry = eMap[idx];
                if (entry) {
                    const tNum = Number(entry.term || 0);
                    const termCls = `term-c${Math.abs(tNum) % 6}`;
                    const isNoop = entry.type === 'NOOP';
                    const isUncommitted = idx > commitIdx;
                    const cls = ['wal-slot', termCls, isNoop ? 'is-noop' : '', isUncommitted ? 'is-uncommitted' : ''].filter(Boolean).join(' ');
                    const nodeText = isNoop ? 'Eleição' : (entry.sync_node || 'R');
                    const tagText = isNoop ? 'NOOP' : 'WRITE';
                    const footLabel = isNoop
                        ? `T${tNum} líder`
                        : (entry.fencing_token ? `f=${entry.fencing_token}` : (entry.request_id || '').slice(-8));
                    slotsHTML += `
                        <div class="${cls}" title="#${idx} Termo ${tNum} | ${entry.type} | req=${entry.request_id || '-'} | fence=${entry.fencing_token ?? '-'}">
                            <div class="wal-slot-head"><span>#${idx}</span><span>T${tNum}</span></div>
                            <div class="wal-slot-body"><span>${escapeHtml(nodeText)}</span><span class="wal-op-tag">${tagText}</span></div>
                            <div class="wal-slot-foot">${escapeHtml(footLabel)}</div>
                        </div>
                    `;
                } else {
                    const beforeLog = idx <= Number(r.log_length || 0);
                    slotsHTML += `
                        <div class="wal-slot is-empty" title="#${idx} ${beforeLog ? 'carregando histórico...' : 'não replicado nesta réplica'}">
                            <span>#${idx}</span>
                            <small>${beforeLog ? '•••' : '—'}</small>
                        </div>
                    `;
                }
                if (TP3State.walOrder === 'asc' && !commitDividerPlaced && idx === commitIdx) {
                    slotsHTML += dividerHtml;
                    commitDividerPlaced = true;
                }
            }
        }
        slotsByStore[sid] = slotsHTML;
    });

    containers.forEach((c) => {
        storeIds.forEach((sid) => {
            const slotsRow = c.querySelector(`.wal-track[data-wal-store="${sid}"] [data-wal-field="slots"]`);
            if (slotsRow) slotsRow.innerHTML = slotsByStore[sid];
        });
    });

    walScrollRestored = false;
    isSyncingWalScroll = true;
    const applyScrollPosition = () => {
        document.querySelectorAll('.wal-slots-scroll').forEach((sc) => {
            const maxLeft = Math.max(0, sc.scrollWidth - sc.clientWidth);
            if (TP3State.walPinnedLatest || TP3State.walSavedScrollLeft === null) {
                sc.scrollLeft = TP3State.walOrder === 'desc' ? 0 : maxLeft;
            } else {
                sc.scrollLeft = Math.min(maxLeft, Math.max(0, TP3State.walSavedScrollLeft));
            }
        });
        updateWalFadeStates();
    };
    applyScrollPosition();
    requestAnimationFrame(() => {
        isSyncingWalScroll = true;
        applyScrollPosition();
        walScrollRestored = true;
        isSyncingWalScroll = false;
    });
}

// ============================================================================
// INSPETOR INFERIOR: HISTÓRICO COMPLETO DE R + VERIFICADOR + EVENTOS FILTRADOS
// ============================================================================
function renderHistoryTable() {
    const histEl = document.getElementById('store-history-container');
    const histMeta = document.getElementById('history-meta-badge');
    const allBtn = document.getElementById('hist-limit-all-btn');
    if (!histEl) return;

    const st = TP3State.store || {};
    const sourceList = (TP3State.fullHistory && TP3State.fullHistory.length > 0)
        ? TP3State.fullHistory
        : (st.recent_history || []);
    const totalCount = Math.max(sourceList.length, TP3State.fullHistoryTotal || 0);

    if (allBtn) {
        allBtn.textContent = totalCount > 0 ? `Todas (${totalCount})` : 'Todas';
    }

    if (sourceList.length === 0) {
        if (histMeta) histMeta.textContent = 'Aguardando escritas';
        if (TP3State.lastHistoryFingerprint !== 'empty') {
            TP3State.lastHistoryFingerprint = 'empty';
            histEl.innerHTML = '<p style="color:#94a3b8;">Nenhuma operação aplicada em R ainda.</p>';
        }
        return;
    }

    // Fonte vem em ordem cronológica (#1 -> #N)
    let items = sourceList.slice();
    if (TP3State.historySearch) {
        const q = TP3State.historySearch;
        items = items.filter((h) => (
            String(h.request_id || '').toLowerCase().includes(q)
            || String(h.sync_node || '').toLowerCase().includes(q)
            || `r=${h.value_after}`.toLowerCase().includes(q)
            || `f=${h.fencing_token}`.toLowerCase().includes(q)
        ));
    }

    const totalFiltered = items.length;
    if (TP3State.historyLimit > 0 && items.length > TP3State.historyLimit) {
        items = items.slice(-TP3State.historyLimit);
    }
    if (TP3State.historyOrder === 'desc') {
        items = items.slice().reverse();
    }

    if (histMeta) {
        histMeta.textContent = TP3State.historySearch
            ? `R=${st.r_counter ?? 0} · ${items.length} de ${totalFiltered} filtradas (${totalCount} total)`
            : `R=${st.r_counter ?? 0} · mostrando ${items.length} de ${totalCount} operações`;
    }

    if (items.length === 0) {
        if (TP3State.lastHistoryFingerprint !== 'no-match') {
            TP3State.lastHistoryFingerprint = 'no-match';
            histEl.innerHTML = '<p style="color:#94a3b8;">Nenhuma operação corresponde ao filtro.</p>';
        }
        return;
    }

    const fp = `${TP3State.historyOrder}|${TP3State.historyLimit}|${TP3State.historySearch}|${items.length}|${items[0]?.seq_applied}|${items[items.length - 1]?.seq_applied}`;
    if (fp === TP3State.lastHistoryFingerprint) return;

    const wasNearBottom = (histEl.scrollHeight - histEl.clientHeight - histEl.scrollTop) <= 28;
    const prevScrollTop = histEl.scrollTop;
    TP3State.lastHistoryFingerprint = fp;

    const rows = items.map((h) => `
        <tr>
            <td>#${h.seq_applied}</td>
            <td><code>${escapeHtml(h.request_id)}</code></td>
            <td>${escapeHtml(h.sync_node || '-')}</td>
            <td>T${h.term} / idx ${h.log_index}</td>
            <td>f=${h.fencing_token ?? '-'}</td>
            <td><b>R=${h.value_after}</b></td>
        </tr>
    `).join('');

    histEl.innerHTML = `
        <table class="store-history-table">
            <thead><tr><th>Seq</th><th>request_id</th><th>Sync</th><th>Raft</th><th>Fencing</th><th>Valor</th></tr></thead>
            <tbody>${rows}</tbody>
        </table>
    `;

    requestAnimationFrame(() => {
        if (TP3State.historyOrder === 'asc' && (wasNearBottom || TP3State.historyPinnedBottom)) {
            histEl.scrollTop = Math.max(0, histEl.scrollHeight - histEl.clientHeight);
            TP3State.historyPinnedBottom = false;
        } else {
            histEl.scrollTop = prevScrollTop;
        }
    });
}

function patchInspectorShared(meta) {
    const { st } = meta;
    renderHistoryTable();
    renderVerifierBox(st.last_verifier);

    const syncMsgsEl = document.getElementById('sync-msgs-stat');
    const totMsgsEl = document.getElementById('total-msgs');
    const csEl = document.getElementById('cs-entries-stat');
    const ovEl = document.getElementById('overlap-stat');
    if (syncMsgsEl) syncMsgsEl.textContent = TP3State.syncMessages;
    if (totMsgsEl) totMsgsEl.textContent = TP3State.totalMessages;
    if (csEl) csEl.textContent = TP3State.csEntries;
    if (ovEl) {
        ovEl.textContent = TP3State.overlapCount;
        ovEl.style.color = TP3State.overlapCount > 0 ? '#ef4444' : '#2ecc71';
    }
    updateCalculatedMetrics();
    updateLogCountsAndView();

    if (TP3State.inspectorTab === 'tp2') {
        scheduleTopologyRender();
        renderHeatmap();
    }
}

function renderVerifierBox(rep) {
    const box = document.getElementById('verifier-report-container');
    if (!box) return;
    const curR = Number(TP3State.store?.r_counter || 0);
    if (!rep) {
        box.innerHTML = `<div class="verifier-neutral">⏳ Aguardando auditoria (R=${curR}) — clique em <b>✅ Auditar</b> ou finalize uma carga.</div>`;
        return;
    }

    const c = rep.classification_counts || {};
    const cs = rep.client_summary || {};
    const syncV = rep.sync_verification || {};
    const isStale = TP3State.lastVerifierRCounter !== null && curR !== TP3State.lastVerifierRCounter;
    const staleHtml = isStale
        ? `<div class="verifier-stale-badge">⚠️ Auditoria feita com R=${TP3State.lastVerifierRCounter} (atual R=${curR}) — clique em Reauditar para atualizar.</div>`
        : '';

    const statusColor = rep.passed ? '#2ecc71' : '#ef4444';
    const statusText = rep.passed ? '✅ APROVADO (0 duplicatas, 0 perdas, 0 violações)' : '⚠️ ATENÇÃO — verificar divergências';
    box.innerHTML = `
        ${staleHtml}
        <div style="margin-bottom:8px; font-weight:bold; color:${statusColor};">${statusText}</div>
        <div class="verifier-grid">
            <div class="verifier-item"><span>Aplicado 1x</span><b style="color:#2ecc71;">${c.applied_once ?? 0}</b></div>
            <div class="verifier-item"><span>Duplicado (&gt;1x)</span><b style="color:${(c.applied_multiple || 0) > 0 ? '#ef4444' : '#2ecc71'};">${c.applied_multiple ?? 0}</b></div>
            <div class="verifier-item"><span>Não Aplicado</span><b>${c.not_applied ?? 0}</b></div>
            <div class="verifier-item"><span>Desconhecido</span><b style="color:#f59e0b;">${c.unknown ?? 0}</b></div>
            <div class="verifier-item"><span>Perdas Confirmadas</span><b style="color:${(rep.lost_confirmed_count || 0) > 0 ? '#ef4444' : '#2ecc71'};">${rep.lost_confirmed_count ?? 0}</b></div>
            <div class="verifier-item"><span>Violações Mutex</span><b style="color:${(syncV.overlap_events || 0) > 0 ? '#ef4444' : '#2ecc71'};">${syncV.overlap_events ?? 0}</b></div>
            <div class="verifier-item"><span>Latência p50 / p95</span><b>${cs.latency_p50_ms ?? 0} / ${cs.latency_p95_ms ?? 0} ms</b></div>
            <div class="verifier-item"><span>Reenvios / Dedup</span><b>${cs.total_retries ?? 0} / ${rep.store_metrics?.dedup_hits ?? 0}</b></div>
        </div>
    `;
}

// ============================================================================
// LOGS MULTI-TAG COM RETENÇÃO PROTEGIDA E CONTADORES NOS CHIPS
// ============================================================================
function getLogClass(msg) {
    if (msg.includes('CRASH') || msg.includes('VIOLACAO') || msg.includes('STALE_FENCING') || msg.includes('Fencing F1') || msg.includes('derrubado') || msg.includes('UNKNOWN') || msg.includes('Muro CP')) return 'error';
    if (msg.includes('STORE') || msg.includes('LÍDER') || msg.includes('HOOK') || msg.includes('Hook F2') || msg.includes('DEDUP') || msg.includes('REINTEGRAÇÃO') || msg.includes('restauradas') || msg.includes('Eleição sem quórum') || msg.includes('STEP_DOWN')) return 'warning';
    if (msg.includes('REV_PATH')) return 'revpath';
    if (msg.includes('TOKEN')) return 'token';
    if (msg.includes('REQUEST')) return 'request';
    if (msg.includes('ENTER')) return 'enter';
    if (msg.includes('EXIT') || msg.includes('RELEASE')) return 'exit';
    if (msg.includes('COMMITTED') || msg.includes('COMMIT R=')) return 'committed';
    return 'info';
}

function classifyLogCategories(msg, sender = '') {
    const text = String(msg || '');
    const snd = String(sender || '');
    const cats = [];

    const isFault = ['CRASH', 'derrubado', 'FENCING', 'STALE_FENCING', 'Fencing F1', 'UNKNOWN', 'Muro CP', 'VIOLACAO', 'Eleição sem quórum', 'Hook F2', 'HOOK_PAUSE', 'HOOK_CRASH', 'TRUNCATE_CONFLICT'].some((kw) => text.includes(kw));
    const isRaft = snd.startsWith('store') || ['[store', '[STORE]', 'LÍDER', 'STEP_DOWN', 'DEDUP', 'REINTEGRAÇÃO', 'restauradas', 'COMMIT R=', 'TRUNCATE_CONFLICT', 'Hook F2', 'HOOK_', 'Eleição sem quórum', 'CRASH'].some((kw) => text.includes(kw));
    const isSync = !snd.startsWith('store') && (snd.startsWith('node') || ['[node', 'REV_PATH', 'TOKEN', 'REQUEST', 'ENTER', 'EXIT', 'RELEASE', 'COMMITTED'].some((kw) => text.includes(kw)));

    if (isSync) cats.push('sync');
    if (isRaft) cats.push('raft');
    if (isFault) cats.push('fault');
    if (cats.length === 0) cats.push('system');
    return cats;
}

function trimClientLogsByCategory() {
    const counts = { sync: 0, raft: 0, fault: 0, system: 0 };
    const keptRev = [];
    // Varre do mais novo para o mais antigo para sempre reter eventos mais recentes de cada categoria
    for (let i = TP3State.logItems.length - 1; i >= 0; i--) {
        const item = TP3State.logItems[i];
        const cats = Array.isArray(item.categories) && item.categories.length > 0 ? item.categories : ['system'];
        const keep = cats.some((c) => (counts[c] || 0) < (LOG_RETENTION_LIMITS[c] || 40));
        if (keep) {
            keptRev.push(item);
            cats.forEach((c) => { counts[c] = (counts[c] || 0) + 1; });
        }
    }
    TP3State.logItems = keptRev.reverse();
}

function updateLogCountsAndView() {
    const total = TP3State.logItems.length;
    const syncN = TP3State.logItems.filter((it) => it.categories.includes('sync')).length;
    const raftN = TP3State.logItems.filter((it) => it.categories.includes('raft')).length;
    const faultN = TP3State.logItems.filter((it) => it.categories.includes('fault')).length;

    const setTxt = (id, val) => { const el = document.getElementById(id); if (el) el.textContent = val; };
    setTxt('tab-log-count', total);
    setTxt('flt-count-all', total);
    setTxt('flt-count-sync', syncN);
    setTxt('flt-count-raft', raftN);
    setTxt('flt-count-fault', faultN);

    if (TP3State.inspectorTab === 'logs') renderLogsList();
}

function pushLogItem(msg, tsRaw, preCollapsed = null, explicitCategories = null, sender = '') {
    const tStr = formatTime24h(tsRaw || new Date());
    const elecMatch = String(msg).match(/^\[([^\]]+)\]\s+ELECTION\s+term=(\d+)/);
    if (elecMatch) {
        const sid = elecMatch[1];
        const term = Number(elecMatch[2]);
        for (let i = TP3State.logItems.length - 1; i >= Math.max(0, TP3State.logItems.length - 6); i--) {
            const prev = TP3State.logItems[i];
            if (prev.electionCollapsed && prev.elecStore === sid) {
                prev.count += 1;
                prev.lastTerm = term;
                prev.text = `[${tStr}] [${sid}] 🔁 Eleição sem quórum: termos T${prev.firstTerm} → T${term} (×${prev.count})`;
                updateLogCountsAndView();
                return;
            }
        }
        TP3State.logItems.push({
            text: `[${tStr}] [${sid}] 🔁 Eleição sem quórum: termos T${term} → T${term} (×1)`,
            cls: 'warning',
            categories: ['raft', 'fault'],
            electionCollapsed: true,
            elecStore: sid,
            firstTerm: term,
            lastTerm: term,
            count: 1
        });
    } else {
        const cats = explicitCategories || (Array.isArray(preCollapsed?.categories) ? preCollapsed.categories : classifyLogCategories(msg, sender || preCollapsed?.sender || ''));
        TP3State.logItems.push({
            text: `[${tStr}] ${msg}`,
            cls: getLogClass(msg),
            categories: cats,
            electionCollapsed: Boolean(preCollapsed?.election_collapsed),
            elecStore: preCollapsed?.sender,
            firstTerm: preCollapsed?.first_term,
            lastTerm: preCollapsed?.last_term,
            count: preCollapsed?.count || 1
        });
    }

    trimClientLogsByCategory();
    updateLogCountsAndView();
}

function renderLogsList() {
    const c = document.getElementById('log-container');
    if (!c) return;
    const flt = TP3State.logFilter;
    const visible = flt === 'all'
        ? TP3State.logItems
        : TP3State.logItems.filter((it) => Array.isArray(it.categories) && it.categories.includes(flt));
    if (visible.length === 0) {
        c.innerHTML = '<div class="log-entry log-system">Nenhum evento neste filtro ainda.</div>';
        return;
    }
    c.innerHTML = visible.map((it) => `<div class="log-entry log-${it.cls}">${escapeHtml(it.text)}</div>`).join('');
    c.scrollTop = c.scrollHeight;
}

// ============================================================================
// DETALHES LEGADOS TP2 (MERMAID + MÉTRICAS SINGHAL + HEATMAP)
// ============================================================================
function scheduleTopologyRender() {
    if (TP3State.inspectorTab !== 'tp2') return;
    const now = Date.now();
    const elapsed = now - lastTopoRenderMs;
    if (elapsed >= 150 && !topoRenderTimer) {
        lastTopoRenderMs = now;
        renderTopology();
        return;
    }
    if (!topoRenderTimer) {
        topoRenderTimer = setTimeout(() => {
            topoRenderTimer = null;
            lastTopoRenderMs = Date.now();
            renderTopology();
        }, Math.max(20, 150 - elapsed));
    }
}

async function renderTopology() {
    if (TP3State.inspectorTab !== 'tp2') return;
    lastTopoRenderMs = Date.now();
    if (isRenderingMermaid) { queuedRender = true; return; }
    isRenderingMermaid = true;
    try {
        const sortedNodes = getSortedSyncNodes();
        let code = 'graph TD\n';
        sortedNodes.forEach((nodeId) => {
            let label = nodeId;
            if (nodeId === TP3State.tokenHolder) label += ' 👑 (Token)';
            if (TP3State.nodesInCS.has(nodeId)) label += TP3State.nodesInCS.size > 1 ? ' ⚠️ (SC)' : ' ⚡ (SC)';
            code += `    ${nodeId}["${label}"]\n`;
        });
        Object.keys(TP3State.fathers).forEach((child) => {
            const parent = TP3State.fathers[child];
            if (parent && child !== parent && TP3State.knownNodes.has(parent) && TP3State.knownNodes.has(child)) {
                code += `    ${child} -->|father| ${parent}\n`;
            }
        });
        Object.keys(TP3State.nextQueues).forEach((node) => {
            const q = TP3State.nextQueues[node] || [];
            let prev = node;
            q.forEach((nextN) => {
                if (TP3State.knownNodes.has(prev) && TP3State.knownNodes.has(nextN)) {
                    code += `    ${prev} -.->|next| ${nextN}\n`;
                }
                prev = nextN;
            });
        });
        code += '\n';
        sortedNodes.forEach((nodeId) => {
            const inCS = TP3State.nodesInCS.has(nodeId);
            const isViolation = inCS && TP3State.nodesInCS.size > 1;
            if (isViolation) code += `    style ${nodeId} fill:#c0392b,stroke:#ff0000,stroke-width:3px,color:#fff\n`;
            else if (inCS) code += `    style ${nodeId} fill:#e67e22,stroke:#ffffff,stroke-width:3px,color:#fff\n`;
            else if (nodeId === TP3State.tokenHolder) code += `    style ${nodeId} fill:#2ecc71,stroke:#f1c40f,stroke-width:3px,color:#fff\n`;
            else code += `    style ${nodeId} fill:#2980b9,stroke:#ffffff,stroke-width:1px,color:#fff\n`;
        });

        const uniqueId = `mermaid-svg-${++renderId}`;
        const { svg } = await mermaid.render(uniqueId, code);
        const container = document.getElementById('mermaid-graph');
        if (container) container.innerHTML = svg;
    } catch (_) {
        document.querySelectorAll('[id^="dmermaid-"]').forEach((el) => el.remove());
    } finally {
        isRenderingMermaid = false;
        if (queuedRender) { queuedRender = false; renderTopology(); }
    }
}

function renderHeatmap() {
    const container = document.getElementById('heatmap-container');
    if (!container) return;
    const targetNodes = [];
    for (let i = 1; i <= (TP3State.currentScale || 5); i++) targetNodes.push(`node${i}`);
    const hasAny = targetNodes.some((n) => (TP3State.nodeWaitTimes[n] || []).length > 0);
    if (!hasAny) {
        container.innerHTML = '<p style="color:#94a3b8;">Aguardando medições...</p>';
        return;
    }
    const stats = targetNodes.map((nid) => {
        const times = TP3State.nodeWaitTimes[nid] || [];
        if (times.length === 0) return { nid, median: null, mean: null, count: 0 };
        const sorted = [...times].sort((a, b) => a - b);
        const len = sorted.length;
        const median = len % 2 === 0 ? (sorted[len / 2 - 1] + sorted[len / 2]) / 2 : sorted[Math.floor(len / 2)];
        const mean = times.reduce((acc, v) => acc + v, 0) / len;
        return { nid, median, mean, count: len };
    });
    const maxMed = Math.max(...stats.map((s) => s.median || 0), 1);

    container.innerHTML = stats.map(({ nid, median, mean, count }) => {
        if (median === null) {
            return `<div class="heatmap-row"><span class="heatmap-node">${nid}</span><div class="heatmap-bar" style="background:rgba(255,255,255,0.05); border:1px solid rgba(255,255,255,0.15); width:18%; color:#888;">-- ms</div></div>`;
        }
        const barW = Math.max((median / maxMed) * 95, 18);
        const [bg, brd] = median < 25
            ? ['rgba(46,204,113,0.4)', '#2ecc71']
            : median < 150
                ? ['rgba(241,196,15,0.4)', '#f1c40f']
                : median < 250
                    ? ['rgba(230,126,34,0.5)', '#e67e22']
                    : ['rgba(231,76,60,0.55)', '#e74c3c'];
        return `
            <div class="heatmap-row">
                <span class="heatmap-node">${nid}</span>
                <div class="heatmap-bar" style="background:${bg}; border:1px solid ${brd}; width:${barW.toFixed(1)}%;" title="${nid}: Mediana ${median.toFixed(1)} ms | Média ${mean.toFixed(1)} ms (${count} amostras)">
                    ${median.toFixed(1)} ms
                </div>
            </div>
        `;
    }).join('');
}

function updateCalculatedMetrics() {
    const allWaits = Object.values(TP3State.nodeWaitTimes).flat().sort((a, b) => a - b);
    const rtEl = document.getElementById('avg-rt');
    if (rtEl) {
        if (allWaits.length > 0) {
            const len = allWaits.length;
            const med = len % 2 === 0 ? (allWaits[len / 2 - 1] + allWaits[len / 2]) / 2 : allWaits[Math.floor(len / 2)];
            rtEl.textContent = `${med.toFixed(1)} ms`;
        } else {
            rtEl.textContent = '0 ms';
        }
    }
    const msgsEl = document.getElementById('msgs-per-cs');
    if (msgsEl) msgsEl.textContent = TP3State.csEntries > 0 ? (TP3State.syncMessages / TP3State.csEntries).toFixed(2) : '0.00';

    const sdEl = document.getElementById('avg-sd');
    if (sdEl) {
        const durs = [...(TP3State.csDurationsMs || [])].sort((a, b) => a - b);
        if (durs.length > 0) {
            const len = durs.length;
            const med = len % 2 === 0 ? (durs[len / 2 - 1] + durs[len / 2]) / 2 : durs[Math.floor(len / 2)];
            sdEl.textContent = `${med.toFixed(1)} ms`;
        } else {
            sdEl.textContent = '0 ms';
        }
    }

    const tpEl = document.getElementById('throughput');
    if (tpEl) {
        const nowSec = Date.now() / 1000;
        const recent = (TP3State.csTimestamps || []).filter((t) => nowSec - t <= 10.0);
        const rate = recent.length > 0 ? (recent.length / 10.0).toFixed(1) : '0.0';
        tpEl.textContent = `${rate}/s · ${TP3State.csEntries}`;
    }
}

// ============================================================================
// WEBSOCKET & PROCESSAMENTO DE EVENTOS AO VIVO
// ============================================================================
function connectWS() {
    const proto = window.location.protocol === 'https:' ? 'wss:' : 'ws:';
    ws = new WebSocket(`${proto}//${window.location.host}/ws`);
    ws.onopen = () => {
        TP3State.wsConnected = true;
        const el = document.getElementById('global-status');
        if (el) { el.textContent = 'ONLINE'; el.className = 'status-online'; }
    };
    ws.onclose = () => {
        TP3State.wsConnected = false;
        const el = document.getElementById('global-status');
        if (el) { el.textContent = 'OFFLINE'; el.className = 'status-disconnected'; }
        setTimeout(connectWS, 2000);
    };
    ws.onmessage = (event) => {
        try {
            const data = JSON.parse(event.data);
            if (!isReplayMode) handleIncomingEvent(data);
        } catch (e) {
            console.error('Erro WebSocket:', e);
        }
    };
}

function applyNodesInCs(val) {
    if (Array.isArray(val)) TP3State.nodesInCS = new Set(val);
    else if (typeof val === 'string' && val.trim() !== '') TP3State.nodesInCS = new Set([val]);
    else TP3State.nodesInCS = new Set();
}

function isSyncMessageClientCheck(evType, sender, msg) {
    if (evType === 'TOPOLOGY' || evType === 'QUEUE') return true;
    if ((evType === 'LOG' || msg) && sender && String(sender).startsWith('node') && msg) {
        return ['REQUEST', 'TOKEN', 'REV_PATH', 'RELEASE'].some((kw) => msg.includes(kw));
    }
    return false;
}

function handleIncomingEvent(data) {
    if ((data.type === 'INIT' || data.type === 'RESET') && data.state) {
        if (data.scale !== undefined) TP3State.currentScale = data.scale;
        const s = data.state;
        if (s.topology) {
            TP3State.fathers = { ...(s.topology.edges || {}) };
            TP3State.tokenHolder = s.topology.token_holder || 'node1';
            applyNodesInCs(s.topology.in_cs);
            TP3State.nextQueues = { ...(s.topology.next_queues || {}) };
            if (s.topology.known_nodes) TP3State.knownNodes = new Set(s.topology.known_nodes);
        }
        if (s.metrics) {
            TP3State.totalMessages = s.metrics.total_messages || 0;
            TP3State.syncMessages = s.metrics.sync_messages || 0;
            TP3State.csEntries = s.metrics.cs_entries || 0;
            TP3State.overlapCount = s.metrics.overlap_count || 0;
            TP3State.nodeWaitTimes = { ...(s.metrics.node_wait_times || {}) };
            TP3State.csDurationsMs = [...(s.metrics.cs_durations_ms || [])];
            TP3State.csTimestamps = [...(s.metrics.cs_timestamps || [])];
        }
        if (data.workload) updateWorkloadUI(data.workload);

        TP3State.logItems = [];
        if (s.recent_logs && s.recent_logs.length > 0) {
            s.recent_logs.slice().reverse().forEach((l) => pushLogItem(l.msg, l.ts, l, null, l.sender || ''));
        } else if (data.type === 'RESET') {
            dismissViolationBanner();
            TP3State.nodesInCS.clear();
            TP3State.bridge = { lastOutcome: null, cpBlockedCount: 0, fencingBlockedCount: 0, pulseUntilMs: 0 };
            TP3State.lastVerifierRCounter = null;
            TP3State.awaitingElectionFromLeader = null;
            TP3State.fullWalByStore = {};
            TP3State.walReplicaMeta = {};
            fullWalPendingRetry = false;
            fullWalGapRetryCount = 0;
            if (fullWalRetryTimer) {
                clearTimeout(fullWalRetryTimer);
                fullWalRetryTimer = null;
            }
            TP3State.lastWalFingerprint = '';
            storeActionCooldownTimers.forEach((t) => clearTimeout(t));
            storeActionCooldownTimers.clear();
            storeActionCooldownUntil.clear();
            TP3State.walPinnedLatest = true;
            TP3State.walSavedScrollLeft = null;
            TP3State.fullHistory = [];
            TP3State.fullHistoryTotal = 0;
            TP3State.lastHistoryFingerprint = '';
            TP3State.historyPinnedBottom = TP3State.historyOrder === 'asc';
            if (trafficChart) {
                trafficChart.data.labels = [];
                trafficChart.data.datasets[0].data = [];
                trafficChart.update();
            }
            const repCount = Object.keys(s.store?.replicas || {}).length || 3;
            setTp3Feedback(`Cluster resetado (${repCount}/${repCount} réplicas ativas, R=0).`);
        }

        if (s.store) {
            TP3State.store = s.store;
            if (s.store.last_verifier) TP3State.lastVerifierRCounter = Number(s.store.r_counter || 0);
        }
        patchAll();
        if (data.type === 'INIT') {
            fetchFullWal(true);
            maybeRefreshFullHistory(true);
        }
        return;
    }

    if (data.type === 'STORE_SNAPSHOT' && data.store) {
        const prevR = Number(TP3State.store?.r_counter || 0);
        TP3State.store = data.store;
        schedulePatch();
        if (Number(data.store.r_counter || 0) !== prevR) {
            maybeRefreshFullHistory(false);
        }
        return;
    }

    if (data.type === 'VERIFIER_REPORT' && data.report) {
        TP3State.store.last_verifier = data.report;
        TP3State.lastVerifierRCounter = Number(TP3State.store.r_counter || 0);
        schedulePatch();
        return;
    }

    if (data.type === 'WRITE_OUTCOME') {
        TP3State.bridge.lastOutcome = {
            nodeId: data.node_id || 'node1',
            requestId: data.request_id,
            outcome: data.outcome,
            fencingToken: data.fencing_token,
            maxFence: data.max_fencing_token ?? TP3State.store.max_fencing_token,
            rValue: data.r_value,
            deduplicated: Boolean(data.deduplicated),
            reason: data.reason
        };
        TP3State.bridge.pulseUntilMs = Date.now() + 4500;
        if (data.outcome === 'COMMITTED') {
            const leaderSid = data.store_leader || TP3State.store.leader_id || 'store';
            const dedTag = data.deduplicated ? ' · ♻️ DEDUP' : '';
            pushLogItem(
                `[${leaderSid}] ✅ COMMIT R=${data.r_value} (T${data.term}/idx ${data.log_index} · ${data.node_id || 'node1'} · f=${data.fencing_token}${dedTag})`,
                data.ts || new Date(),
                null,
                ['raft'],
                leaderSid
            );
            maybeRefreshFullHistory(false);
        } else if (data.outcome === 'UNKNOWN') {
            const reasonStr = data.reason || 'NO_QUORUM';
            const isCp = data.cp_blocked === true
                || (data.cp_blocked === undefined && (!getStoreMetaSummary().hasQuorum || String(reasonStr).toUpperCase().includes('NO_QUORUM')));
            if (isCp) {
                TP3State.bridge.cpBlockedCount += 1;
                pushLogItem(
                    `[${data.node_id || 'node1'}] 🔒 Muro CP → UNKNOWN (${data.request_id || ''} · ${reasonStr})`,
                    data.ts || new Date(),
                    null,
                    ['fault'],
                    data.node_id || 'node1'
                );
                setTp3Feedback(`🔒 Muro CP ativo: ${data.node_id || 'node'} recebeu UNKNOWN (sem quórum Raft) e liberou o token Sync.`, false, true);
            } else {
                pushLogItem(
                    `[${data.node_id || 'node1'}] ⚠️ UNKNOWN (${data.request_id || ''} · ${reasonStr})`,
                    data.ts || new Date(),
                    null,
                    ['fault'],
                    data.node_id || 'node1'
                );
                setTp3Feedback(`⚠️ ${data.node_id || 'node'} recebeu UNKNOWN (${reasonStr}) e liberou o token Sync.`, false, true);
            }
        } else if (data.outcome === 'STALE_FENCING_TOKEN') {
            TP3State.bridge.fencingBlockedCount += 1;
        }
        schedulePatch();
        return;
    }

    if (data.type === 'WORKLOAD_START' || data.type === 'WORKLOAD_PROGRESS' || data.type === 'WORKLOAD_DONE') {
        updateWorkloadUI(data.status);
        if (data.type === 'WORKLOAD_DONE') {
            pushLogItem(`[CARGA] ${data.status.message}`, new Date(), null, ['system'], 'sistema');
            if (data.status.unknown > 0 && data.status.completed === 0) {
                setTp3Feedback(data.status.message, false, true);
            }
            maybeRefreshFullHistory(true);
            fetchFullWal(true);
        }
        schedulePatch();
        return;
    }

    TP3State.totalMessages += 1;
    windowMsgs += 1;
    const sender = data.node_id || data.node || 'sistema';
    if (sender.startsWith('node')) TP3State.knownNodes.add(sender);
    if (isSyncMessageClientCheck(data.type, sender, data.message)) TP3State.syncMessages += 1;

    if (data.type === 'TOPOLOGY') {
        if (data.edges) {
            data.edges.forEach((e) => {
                if (e.to === null || e.to === '') delete TP3State.fathers[e.from];
                else {
                    TP3State.fathers[e.from] = e.to;
                    if (e.from?.startsWith('node')) TP3State.knownNodes.add(e.from);
                    if (e.to?.startsWith('node')) TP3State.knownNodes.add(e.to);
                }
            });
        }
        if (data.token_holder) TP3State.tokenHolder = data.token_holder;
        if (data.in_cs !== undefined) applyNodesInCs(data.in_cs);
    }

    if (data.type === 'QUEUE') {
        const node = data.node || data.node_id;
        const q = data.next_queue || [];
        if (node) {
            if (q.length > 0) TP3State.nextQueues[node] = q;
            else delete TP3State.nextQueues[node];
        }
    }

    if (data.type === 'OBSERVER') {
        if (data.active_nodes) TP3State.nodesInCS = new Set(data.active_nodes);
        else if (data.event === 'BEGIN' && data.node_id) TP3State.nodesInCS.add(data.node_id);
        else if (data.event === 'END' && data.node_id) {
            TP3State.nodesInCS.delete(data.node_id);
            TP3State.csTimestamps.push(Date.now() / 1000);
            if (data.cs_duration_ms !== undefined) {
                TP3State.csDurationsMs.push(data.cs_duration_ms);
                if (TP3State.csDurationsMs.length > 50) TP3State.csDurationsMs.shift();
            }
        }
        if (data.overlap) {
            TP3State.overlapCount += 1;
            const banner = document.getElementById('violation-banner');
            if (banner) banner.style.display = 'flex';
        }
    }

    if (data.type === 'WAIT_TIME' && data.wait_ms !== undefined) {
        if (!TP3State.nodeWaitTimes[sender]) TP3State.nodeWaitTimes[sender] = [];
        TP3State.nodeWaitTimes[sender].push(data.wait_ms);
        if (TP3State.nodeWaitTimes[sender].length > 50) TP3State.nodeWaitTimes[sender].shift();
    }

    if (data.type === 'LOG' || data.message || data.type === 'STORE_CRASHED' || data.type === 'FENCING_REJECTED' || data.type === 'STORE_STATUS') {
        const msg = data.message || '';
        if (msg) {
            if (msg.includes('ENTER')) TP3State.nodesInCS.add(sender);
            else if (msg.includes('EXIT') || msg.includes('RELEASE')) TP3State.nodesInCS.delete(sender);
            else if (msg.includes('COMMITTED')) TP3State.csEntries += 1;
            if (msg.includes('TRUNCATE_CONFLICT') || msg.includes('REINTEGRAÇÃO')) {
                fetchFullWal(true);
            }
            pushLogItem(msg, data.ts || new Date(), null, null, sender);
        }
    }

    schedulePatch();
}

function dismissViolationBanner() {
    const b = document.getElementById('violation-banner');
    if (b) b.style.display = 'none';
}

function updateWorkloadUI(status) {
    if (!status) return;
    TP3State.workload = {
        ...TP3State.workload,
        running: Boolean(status.running),
        completed: status.completed ?? TP3State.workload.completed,
        total: status.total ?? TP3State.workload.total,
        unknown: status.unknown ?? 0,
        fencing_blocked: status.fencing_blocked ?? 0,
        message: status.message || (status.running ? 'Executando' : 'Pronto')
    };
}

// ============================================================================
// AÇÕES DE CONTROLE DO USUÁRIO
// ============================================================================
async function toggleWorkload() {
    if (isReplayMode) return;
    if (!TP3State.workload.running) {
        if (selectedScenario !== 'disabled') dismissViolationBanner();
        const resp = await fetch('/api/workload/start', {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify({ scenario: selectedScenario, scale: 5, num_requests: selectedNumReqs })
        });
        const d = await resp.json().catch(() => ({}));
        if (resp.ok) {
            updateWorkloadUI({ running: true, completed: 0, total: d.total || 0, message: 'Iniciando carga...' });
            patchAll();
        } else {
            showToast(d.error || 'Erro ao iniciar carga.');
        }
    } else {
        if (workloadStopInFlight) return;
        workloadStopInFlight = true;
        try {
            await fetch('/api/workload/stop', { method: 'POST' });
            updateWorkloadUI({ running: false, message: 'Teste abortado pelo usuário.' });
            patchAll();
        } finally {
            workloadStopInFlight = false;
        }
    }
}

async function runSyncOffQuick() {
    selectedScenario = 'disabled';
    selectedNumReqs = 3;
    const resp = await fetch('/api/workload/start', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ scenario: 'disabled', scale: 5, num_requests: 3 })
    });
    const d = await resp.json().catch(() => ({}));
    if (resp.ok) {
        updateWorkloadUI({ running: true, completed: 0, total: d.total || 15, message: 'Sync OFF ativo...' });
        setTp3Feedback('⚠️ Sync desabilitado temporariamente — observe o alerta de violação de mutex!', true);
        patchAll();
    } else {
        showToast(d.error || 'Erro ao disparar Sync OFF.');
    }
}

async function triggerSingleWrite(targetNodeId = null) {
    if (TP3State.workload.running || singleWriteInFlight || isReplayMode) return false;
    const explicitNode = (typeof targetNodeId === 'string' && /^node\d+$/.test(targetNodeId)) ? targetNodeId : null;
    const nodeId = explicitNode || `node${(singleWriteCursor % 5) + 1}`;
    if (!explicitNode) singleWriteCursor += 1;

    singleWriteInFlight = true;
    singleWriteTargetNode = nodeId;
    patchAll();

    try {
        const resp = await fetch('/api/workload/start', {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify({ scenario: 'step', scale: 5, node_id: nodeId })
        });
        const d = await resp.json().catch(() => ({}));
        if (!resp.ok) {
            setTp3Feedback(d.error || 'Erro ao disparar escrita.', true);
            return false;
        }
        const meta = getStoreMetaSummary();
        if (!meta.hasQuorum) {
            setTp3Feedback(`✍️ Escrita enviada via ${nodeId} — Store sem quórum (${meta.aliveCount}/${meta.totalCount}), aguardando resposta CP (UNKNOWN)...`, false, true);
        } else {
            setTp3Feedback(`✍️ Escrita disparada via ${nodeId} → Líder ${TP3State.store.leader_id || 'Raft'}.`);
        }
        return true;
    } catch (e) {
        setTp3Feedback(`Erro de rede ao disparar escrita: ${e.message || e}`, true);
        return false;
    } finally {
        singleWriteInFlight = false;
        singleWriteTargetNode = null;
        patchAll();
    }
}

async function crashLeader() {
    if (crashLeaderInFlight || recoverAllInFlight || isReplayMode) return;
    const prevLeader = TP3State.store.leader_id;
    crashLeaderInFlight = true;
    if (prevLeader) storeActionInFlight.add(prevLeader);
    patchAll();
    setTp3Feedback(`⏳ Derrubando líder ${prevLeader || 'atual'}...`);
    try {
        const resp = await fetch('/api/store/crash-leader', { method: 'POST' });
        const data = await resp.json();
        if (!resp.ok) {
            setTp3Feedback(data.error || 'Erro ao derrubar líder.', true);
            return;
        }
        if (data.store) TP3State.store = data.store;
        TP3State.awaitingElectionFromLeader = data.store_id || prevLeader;
        setTp3Feedback(`⏳ Líder derrubado (${data.store_id || 'store'}). Eleição Raft em curso...`);
        patchAll();
    } catch (e) {
        setTp3Feedback(`Erro ao derrubar líder: ${e.message || e}`, true);
    } finally {
        setTimeout(() => {
            crashLeaderInFlight = false;
            if (prevLeader) {
                storeActionInFlight.delete(prevLeader);
                setStoreCooldown(prevLeader, 300);
            }
            patchAll();
        }, 1500);
    }
}

async function forceQuorumLoss() {
    if (forceQuorumLossInFlight || recoverAllInFlight || isReplayMode) return;
    const meta = getStoreMetaSummary();
    if (!meta.hasQuorum || meta.crashesToLoseQuorum <= 0) {
        showToast(`O cluster já está sem quórum (${meta.aliveCount}/${meta.totalCount}).`);
        return;
    }
    const candidates = [...meta.aliveFollowerIds];
    if (meta.st.leader_id && meta.aliveIds.includes(meta.st.leader_id) && !candidates.includes(meta.st.leader_id)) {
        candidates.push(meta.st.leader_id);
    }
    const targets = candidates.slice(0, meta.crashesToLoseQuorum);
    if (targets.length === 0) {
        showToast(`Nenhuma réplica elegível para forçar perda de quórum (${meta.quorumLossTarget}/${meta.totalCount}).`);
        return;
    }
    forceQuorumLossInFlight = true;
    patchAll();
    try {
        for (const sid of targets) {
            const cur = getStoreMetaSummary();
            if (!cur.hasQuorum) break;
            if (!cur.replicas[sid]?.alive) continue;
            await toggleStoreCrashRecover(sid);
        }
    } finally {
        forceQuorumLossInFlight = false;
        patchAll();
    }
}

async function recoverAllStores() {
    if (recoverAllInFlight || isReplayMode) return;
    recoverAllInFlight = true;
    patchAll();
    setTp3Feedback('🔄 Restaurando réplicas caídas e aguardando catch-up do WAL...');
    try {
        const resp = await fetch('/api/store/recover-all', { method: 'POST' });
        const data = await resp.json();
        if (!resp.ok) {
            setTp3Feedback(data.error || 'Erro ao restaurar réplicas.', true);
            return;
        }
        if (data.store) TP3State.store = data.store;
        const rec = data.recovered || [];
        rec.forEach((sid) => setStoreCooldown(sid, 1550));
        setTp3Feedback(rec.length > 0 ? `✅ Restauradas e sincronizadas: ${rec.join(', ')}` : 'Todas as réplicas já estavam ativas.');
        patchAll();
        fetchFullWal(true);
    } catch (e) {
        setTp3Feedback(`Erro ao restaurar réplicas: ${e.message || e}`, true);
    } finally {
        recoverAllInFlight = false;
        patchAll();
    }
}

async function toggleStoreCrashRecover(storeId) {
    if (isStoreActionBlocked(storeId) || isReplayMode) return;
    storeActionInFlight.add(storeId);
    patchAll();
    const rep = (TP3State.store.replicas || {})[storeId];
    const isAlive = rep ? rep.alive : true;
    const endpoint = isAlive ? `/api/store/crash/${storeId}` : `/api/store/recover/${storeId}`;
    setTp3Feedback(`${isAlive ? '💀 Derrubando' : '🔄 Reintegrando'} ${storeId}...`);
    try {
        const resp = await fetch(endpoint, { method: 'POST' });
        const data = await resp.json();
        if (!resp.ok) {
            setTp3Feedback(data.error || `Erro em ${storeId}`, true);
            return;
        }
        if (data.store) TP3State.store = data.store;
        const meta = getStoreMetaSummary();
        if (isAlive && !meta.hasQuorum) {
            setTp3Feedback(`🔒 ${storeId} derrubado — Quórum perdido (${meta.aliveCount}/${meta.totalCount})! Muro CP ativo.`, false, true);
        } else {
            setTp3Feedback(`${storeId}: ${isAlive ? 'derrubado com sucesso.' : 'reintegrado ao cluster Raft.'}`);
            if (!isAlive) fetchFullWal(true);
        }
    } catch (e) {
        setTp3Feedback(`Erro em ${storeId}: ${e.message || e}`, true);
    } finally {
        storeActionInFlight.delete(storeId);
        setStoreCooldown(storeId, 1550);
        patchAll();
    }
}

function buildHookBody(preset) {
    if (preset === 'm2a_crash') return { hook: 'after_receive_before_append', mode: 'crash', trigger_after: 1 };
    if (preset === 'm3a_conflict') return { hook: 'during_replication', mode: 'crash', replicate_to_n: 0, trigger_after: 1 };
    if (preset === 'm3b_partial') return { hook: 'during_replication', mode: 'crash', replicate_to_n: 1, trigger_after: 1 };
    if (preset === 'm2b_pause') return { hook: 'after_commit_before_reply', mode: 'pause', pause_ms: 5000, trigger_after: 1 };
    return { hook: 'after_commit_before_reply', mode: 'crash', replicate_to_n: 0, trigger_after: 1 };
}

async function armSelectedHook() {
    const body = buildHookBody(TP3State.hookPreset);
    const resp = await fetch('/api/store/hook', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(body)
    });
    const data = await resp.json();
    if (!resp.ok) {
        setTp3Feedback(data.error || 'Erro ao armar hook.', true);
        return false;
    }
    if (data.store) TP3State.store = data.store;
    setTp3Feedback(`🪝 Hook armado em ${data.target}: ${body.hook}. Dispare +1 escrita para acionar.`);
    patchAll();
    return true;
}

async function armAndTriggerHook() {
    if (TP3State.workload.running || isReplayMode) return;
    const ok = await armSelectedHook();
    if (ok) await triggerSingleWrite();
}

async function triggerHookPresetQuick(preset) {
    TP3State.hookPreset = preset;
    const sel = document.getElementById('dock-hook-select');
    if (sel) sel.value = preset;
    await armAndTriggerHook();
}

async function clearAllHooks() {
    const resp = await fetch('/api/store/clear-hooks', { method: 'POST' });
    const data = await resp.json();
    if (data.store) TP3State.store = data.store;
    const total = getStoreMetaSummary().totalCount;
    setTp3Feedback(`Hooks limpos nas ${total} réplicas.`);
    patchAll();
}

async function testFencingF1() {
    setTp3Feedback('🛡️ Executando escrita atrasada com fencing antigo (F1)...');
    const resp = await fetch('/api/store/test-fencing', { method: 'POST' });
    const data = await resp.json();
    if (data.store) TP3State.store = data.store;
    const r = data.response || {};
    setTp3Feedback(`🛡️ Fencing F1: token ${data.stale_token} (< max ${data.max_fence}) → ${r.status || 'erro'}`);
    patchAll();
}

async function runVerifierNow() {
    setTp3Feedback('🔍 Executando auditoria oficial das 4 classes...');
    const resp = await fetch('/api/verifier');
    const rep = await resp.json();
    TP3State.store.last_verifier = rep;
    TP3State.lastVerifierRCounter = Number(TP3State.store.r_counter || 0);
    const c = rep.classification_counts || {};
    setTp3Feedback(`✅ Auditoria: ${c.applied_once ?? 0} aplicadas 1x · ${c.applied_multiple ?? 0} dup · ${rep.lost_confirmed_count ?? 0} perdas`, !rep.passed);
    patchAll();
}

async function resetAllMetrics() {
    const total = getStoreMetaSummary().totalCount;
    const ok = await openCustomDialog({
        title: '🧹 Resetar Cluster e Métricas',
        message: `Restaurar as ${total} réplicas Raft (se alguma estiver caída) e zerar R, histórico, métricas e logs?`,
        confirmLabel: 'Resetar agora'
    });
    if (!ok) return;
    setTp3Feedback('🧹 Resetando nós Sync, Observer e réplicas Raft...');
    const r = await fetch('/api/reset', { method: 'POST' });
    const d = await r.json();
    if (d && d.state) handleIncomingEvent({ type: 'RESET', state: d.state });
    showToast('Cluster restaurado e zerado com sucesso.');
}

// ============================================================================
// GRAVAÇÃO, MODAL E PLAYER DE REPLAY
// ============================================================================
async function toggleRecording() {
    const btn = document.getElementById('record-btn');
    if (!isRecording) {
        const name = await openCustomDialog({
            title: '⏺️ Iniciar Gravação de Sessão',
            message: 'Informe um nome descritivo para esta demonstração (opcional):',
            showInput: true,
            defaultValue: `Demonstração ${formatTime24h(new Date())}`,
            confirmLabel: 'Gravar'
        });
        if (name === null) return;
        await fetch('/replay/start-recording', {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify({ name: name || undefined })
        });
        isRecording = true;
        btn.innerText = '⏹️ Parar Gravação';
        btn.style.background = '#e74c3c';
        pushLogItem('[REPLAY] Gravação de sessão iniciada.', new Date(), null, ['system'], 'sistema');
    } else {
        const r = await fetch('/replay/stop-recording', { method: 'POST' });
        const d = await r.json();
        isRecording = false;
        btn.innerText = '⏺️ Gravar Sessão';
        btn.style.background = '';
        pushLogItem(`[REPLAY] ${d.status} (${d.events} eventos registrados).`, new Date(), null, ['system'], 'sistema');
        showToast(`Sessão salva (${d.events} eventos).`);
    }
}

async function openSessionsModal() {
    document.getElementById('sessions-modal').style.display = 'flex';
    await refreshSessionsList();
}

function closeSessionsModal() {
    document.getElementById('sessions-modal').style.display = 'none';
}

async function refreshSessionsList() {
    const container = document.getElementById('sessions-list-container');
    try {
        const resp = await fetch('/replay/sessions');
        const data = await resp.json();
        if (!data.sessions || data.sessions.length === 0) {
            container.innerHTML = '<p style="color:#94a3b8;">Nenhuma gravação salva ainda.</p>';
            return;
        }
        const rows = data.sessions.map((s) => `
            <tr>
                <td><b>${escapeHtml(s.name)}</b><br><span style="font-size:0.75em; color:#64748b;">${escapeHtml(s.id)}${s.date ? ` • ${formatTime24h(s.date)}` : ''}</span></td>
                <td>${s.events_count} ev</td>
                <td>
                    <button class="btn-primary" style="padding:4px 8px; font-size:0.75em;" onclick="loadSessionToPlayer('${escapeHtml(s.id)}')">▶️ Player</button>
                    <button class="btn-secondary" style="padding:4px 8px; font-size:0.75em;" onclick="downloadSessionFile('${escapeHtml(s.id)}')">💾 JSON</button>
                    <button class="btn-danger" style="padding:4px 8px; font-size:0.75em;" onclick="deleteSessionFile('${escapeHtml(s.id)}')">🗑️</button>
                </td>
            </tr>
        `).join('');
        container.innerHTML = `<table class="sessions-table"><thead><tr><th>Nome</th><th>Eventos</th><th>Ações</th></tr></thead><tbody>${rows}</tbody></table>`;
    } catch (err) {
        container.innerHTML = `<p style="color:#ef4444;">Erro ao carregar sessões: ${escapeHtml(err)}</p>`;
    }
}

async function downloadSessionFile(sessionId) {
    const resp = await fetch(`/replay/sessions/${sessionId}`);
    const data = await resp.json();
    const blob = new Blob([JSON.stringify(data, null, 2)], { type: 'application/json' });
    const url = URL.createObjectURL(blob);
    const a = document.createElement('a');
    a.href = url;
    a.download = `clustersync_${sessionId}.json`;
    document.body.appendChild(a);
    a.click();
    document.body.removeChild(a);
    URL.revokeObjectURL(url);
}

async function deleteSessionFile(sessionId) {
    const ok = await openCustomDialog({
        title: '🗑️ Excluir Gravação',
        message: `Deseja realmente excluir a sessão ${sessionId}?`,
        confirmLabel: 'Excluir'
    });
    if (ok) {
        await fetch(`/replay/sessions/${sessionId}`, { method: 'DELETE' });
        await refreshSessionsList();
    }
}

function handleImportFile(input) {
    const file = input.files[0];
    if (!file) return;
    const reader = new FileReader();
    reader.onload = async (e) => {
        try {
            const json = JSON.parse(e.target.result);
            await fetch('/replay/upload', {
                method: 'POST',
                headers: { 'Content-Type': 'application/json' },
                body: JSON.stringify(json)
            });
            await refreshSessionsList();
            showToast('Gravação importada com sucesso!');
        } catch (err) {
            showToast('Arquivo JSON inválido: ' + err);
        }
    };
    reader.readAsText(file);
}

function prepareReplayTrafficData(events, startedAt, stoppedAt) {
    replayTrafficBuckets = {};
    replayEventSeconds = [];
    let minSec = startedAt ? Math.floor(parseRecordedDate(startedAt).getTime() / 1000) : Infinity;
    let maxSec = stoppedAt ? Math.floor(parseRecordedDate(stoppedAt).getTime() / 1000) : -Infinity;
    events.forEach((ev, idx) => {
        const sec = Math.floor(parseRecordedDate(ev._ts || ev.ts).getTime() / 1000) || Math.floor(Date.now() / 1000);
        replayEventSeconds[idx] = sec;
        replayTrafficBuckets[sec] = (replayTrafficBuckets[sec] || 0) + 1;
        if (sec < minSec) minSec = sec;
        if (sec > maxSec) maxSec = sec;
    });
    if (minSec === Infinity) minSec = Math.floor(Date.now() / 1000);
    if (maxSec < minSec) maxSec = minSec;
    replaySessionStartSec = minSec;
    replaySessionEndSec = maxSec;
}

function processEventState(ev) {
    TP3State.totalMessages += 1;
    const sender = ev.node_id || ev.node || 'sistema';
    if (sender.startsWith('node')) TP3State.knownNodes.add(sender);
    if (isSyncMessageClientCheck(ev.type, sender, ev.message)) TP3State.syncMessages += 1;

    if (ev.type === 'TOPOLOGY') {
        if (ev.edges) {
            ev.edges.forEach((e) => {
                if (e.to === null || e.to === '') delete TP3State.fathers[e.from];
                else TP3State.fathers[e.from] = e.to;
            });
        }
        if (ev.token_holder) TP3State.tokenHolder = ev.token_holder;
        if (ev.in_cs !== undefined) applyNodesInCs(ev.in_cs);
    }
    if (ev.type === 'QUEUE') {
        const node = ev.node || ev.node_id;
        const q = ev.next_queue || [];
        if (node) {
            if (q.length > 0) TP3State.nextQueues[node] = q;
            else delete TP3State.nextQueues[node];
        }
    }
    if (ev.type === 'LOG' || ev.message) {
        const msg = ev.message || '';
        if (msg.includes('ENTER')) TP3State.nodesInCS.add(sender);
        else if (msg.includes('EXIT') || msg.includes('RELEASE')) TP3State.nodesInCS.delete(sender);
        else if (msg.includes('COMMITTED')) TP3State.csEntries += 1;
        if (msg) pushLogItem(msg, ev._ts || ev.ts, null, null, sender);
    }
    if (ev.type === 'OBSERVER') {
        if (ev.active_nodes) TP3State.nodesInCS = new Set(ev.active_nodes);
        else if (ev.event === 'BEGIN') TP3State.nodesInCS.add(ev.node_id);
        else if (ev.event === 'END') TP3State.nodesInCS.delete(ev.node_id);
        if (ev.overlap) TP3State.overlapCount += 1;
    }
    if (ev.type === 'WAIT_TIME' && ev.wait_ms !== undefined) {
        if (!TP3State.nodeWaitTimes[sender]) TP3State.nodeWaitTimes[sender] = [];
        TP3State.nodeWaitTimes[sender].push(ev.wait_ms);
    }
    if (ev.type === 'STORE_SNAPSHOT' && ev.store) TP3State.store = ev.store;
    if (ev.type === 'VERIFIER_REPORT' && ev.report) {
        TP3State.store.last_verifier = ev.report;
        TP3State.lastVerifierRCounter = Number(TP3State.store.r_counter || 0);
    }
    if (ev.type === 'WRITE_OUTCOME') {
        TP3State.bridge.lastOutcome = {
            nodeId: ev.node_id || 'node1',
            requestId: ev.request_id,
            outcome: ev.outcome,
            fencingToken: ev.fencing_token,
            maxFence: ev.max_fencing_token,
            rValue: ev.r_value,
            deduplicated: Boolean(ev.deduplicated)
        };
        TP3State.bridge.pulseUntilMs = Date.now() + 4500;
        if (ev.outcome === 'COMMITTED') {
            const leaderSid = ev.store_leader || TP3State.store.leader_id || 'store';
            pushLogItem(`[${leaderSid}] ✅ COMMIT R=${ev.r_value} (T${ev.term}/idx ${ev.log_index} · ${ev.node_id || 'node1'} · f=${ev.fencing_token})`, ev._ts || ev.ts, null, ['raft'], leaderSid);
        } else if (ev.outcome === 'UNKNOWN') {
            const reasonStr = ev.reason || 'NO_QUORUM';
            const isCp = ev.cp_blocked === true
                || (ev.cp_blocked === undefined && (!getStoreMetaSummary().hasQuorum || String(reasonStr).toUpperCase().includes('NO_QUORUM')));
            if (isCp) {
                TP3State.bridge.cpBlockedCount += 1;
                pushLogItem(`[${ev.node_id || 'node1'}] 🔒 Muro CP → UNKNOWN (${ev.request_id || ''})`, ev._ts || ev.ts, null, ['fault'], ev.node_id || 'node1');
            } else {
                pushLogItem(`[${ev.node_id || 'node1'}] ⚠️ UNKNOWN (${ev.request_id || ''} · ${reasonStr})`, ev._ts || ev.ts, null, ['fault'], ev.node_id || 'node1');
            }
        } else if (ev.outcome === 'STALE_FENCING_TOKEN') {
            TP3State.bridge.fencingBlockedCount += 1;
        }
    }
}

function updateReplayChart(targetIndex) {
    if (!trafficChart || replayEvents.length === 0) return;
    const currentSec = replayEventSeconds[targetIndex] || replaySessionStartSec;
    const startSec = Math.max(replaySessionStartSec, currentSec - 24);
    const labels = [];
    const data = [];
    for (let s = startSec; s <= currentSec; s++) {
        labels.push(formatTime24h(new Date(s * 1000)));
        data.push(replayTrafficBuckets[s] || 0);
    }
    trafficChart.data.labels = labels;
    trafficChart.data.datasets[0].data = data;
    trafficChart.update('none');
}

async function loadSessionToPlayer(sessionId) {
    closeSessionsModal();
    try {
        const resp = await fetch(`/replay/sessions/${sessionId}`);
        const data = await resp.json();
        replayEvents = Array.isArray(data) ? data : (data.events || []);
        replayInitialState = data.initial_state || null;
        if (replayEvents.length === 0) {
            showToast('Esta sessão não contém eventos registrados.');
            return;
        }
        isReplayMode = true;
        currentReplayIndex = 0;
        prepareReplayTrafficData(replayEvents, data.started_at, data.stopped_at);
        document.getElementById('player-session-name').textContent = data.name || sessionId;
        document.getElementById('player-bar').style.display = 'flex';
        const slider = document.getElementById('replay-slider');
        slider.max = replayEvents.length - 1;
        slider.value = 0;
        seekReplay(0, true);
    } catch (e) {
        showToast('Erro ao carregar sessão: ' + e);
    }
}

function rebuildReplayTo(targetIndex) {
    const s = replayInitialState || {};
    TP3State.fathers = { ...(s.topology?.edges || { node2: 'node1', node3: 'node1', node4: 'node1', node5: 'node1' }) };
    TP3State.tokenHolder = s.topology?.token_holder || 'node1';
    applyNodesInCs(s.topology?.in_cs);
    TP3State.nextQueues = { ...(s.topology?.next_queues || {}) };
    TP3State.knownNodes = new Set(s.topology?.known_nodes || ['node1', 'node2', 'node3', 'node4', 'node5']);
    TP3State.totalMessages = s.metrics?.total_messages || 0;
    TP3State.syncMessages = s.metrics?.sync_messages || 0;
    TP3State.csEntries = s.metrics?.cs_entries || 0;
    TP3State.overlapCount = s.metrics?.overlap_count || 0;
    TP3State.nodeWaitTimes = s.metrics?.node_wait_times ? JSON.parse(JSON.stringify(s.metrics.node_wait_times)) : {};
    TP3State.store = s.store ? JSON.parse(JSON.stringify(s.store)) : { replicas: {}, recent_history: [] };
    TP3State.fullWalByStore = {};
    TP3State.lastWalFingerprint = '';
    TP3State.fullHistory = [];
    TP3State.fullHistoryTotal = 0;
    TP3State.lastHistoryFingerprint = '';
    TP3State.logItems = [];
    TP3State.bridge = { lastOutcome: null, cpBlockedCount: 0, fencingBlockedCount: 0, pulseUntilMs: 0 };

    for (let i = 0; i <= targetIndex; i++) processEventState(replayEvents[i]);
    updateReplayChart(targetIndex);
    patchAll();
    document.getElementById('replay-slider').value = targetIndex;
    document.getElementById('replay-counter').textContent = `${targetIndex + 1} / ${replayEvents.length}`;
}

function seekReplay(targetIndex, forceRebuild = false) {
    if (replayEvents.length === 0) return;
    targetIndex = Math.max(0, Math.min(targetIndex, replayEvents.length - 1));
    if (!forceRebuild && targetIndex === currentReplayIndex) return;
    if (!forceRebuild && targetIndex === currentReplayIndex + 1) {
        currentReplayIndex = targetIndex;
        processEventState(replayEvents[targetIndex]);
        updateReplayChart(targetIndex);
        patchAll();
        document.getElementById('replay-slider').value = targetIndex;
        document.getElementById('replay-counter').textContent = `${targetIndex + 1} / ${replayEvents.length}`;
    } else {
        currentReplayIndex = targetIndex;
        rebuildReplayTo(targetIndex);
    }
}

function stepForward() { pauseReplay(); if (currentReplayIndex < replayEvents.length - 1) seekReplay(currentReplayIndex + 1); }
function stepBackward() { pauseReplay(); if (currentReplayIndex > 0) seekReplay(currentReplayIndex - 1); }
function onSliderChange(val) { pauseReplay(); seekReplay(parseInt(val, 10)); }
function onSpeedChange(val) { replaySpeed = parseInt(val, 10); if (replayIntervalTimer) { pauseReplay(); playReplay(); } }
function togglePlayPause() { if (replayIntervalTimer) pauseReplay(); else playReplay(); }

function playReplay() {
    document.getElementById('play-pause-btn').textContent = '⏸️';
    replayIntervalTimer = setInterval(() => {
        if (currentReplayIndex < replayEvents.length - 1) seekReplay(currentReplayIndex + 1);
        else pauseReplay();
    }, replaySpeed);
}

function pauseReplay() {
    const btn = document.getElementById('play-pause-btn');
    if (btn) btn.textContent = '▶️';
    if (replayIntervalTimer) { clearInterval(replayIntervalTimer); replayIntervalTimer = null; }
}

function exitReplay() {
    pauseReplay();
    isReplayMode = false;
    replayEvents = [];
    TP3State.fullWalByStore = {};
    TP3State.lastWalFingerprint = '';
    document.getElementById('player-bar').style.display = 'none';
    if (ws && ws.readyState === WebSocket.OPEN) ws.send('GET_STATE');
    else patchAll();
}

// ============================================================================
// INICIALIZAÇÃO E ATALHOS DE TECLADO (REPLAY)
// ============================================================================
window.addEventListener('DOMContentLoaded', () => {
    mountDashboard();
    patchAll();
    connectWS();
});

window.addEventListener('resize', () => {
    if (trafficChart && TP3State.inspectorTab === 'tp2') trafficChart.resize();
    updateWalFadeStates();
});

window.addEventListener('keydown', (e) => {
    if (!isReplayMode) return;
    const active = document.activeElement;
    const tag = active ? active.tagName.toUpperCase() : '';
    if (tag === 'INPUT' || tag === 'TEXTAREA' || tag === 'SELECT' || (active && active.isContentEditable)) return;

    if (e.code === 'Space' || e.key === ' ') { e.preventDefault(); togglePlayPause(); }
    else if (e.code === 'ArrowLeft' || e.key === 'ArrowLeft') { e.preventDefault(); stepBackward(); }
    else if (e.code === 'ArrowRight' || e.key === 'ArrowRight') { e.preventDefault(); stepForward(); }
});
