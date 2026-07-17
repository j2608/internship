import React, { useState, useEffect, useMemo, useCallback } from "react";

/* ============================================================
   TOKENS & API CONFIG
   ============================================================ */
const API_BASE = "http://localhost:5000";

const NAV = [
  { id: "dashboard", label: "Dashboard", icon: "⌂" },
  { id: "health", label: "Health Monitor", icon: "♥" },
  { id: "folder", label: "Folder Monitor", icon: "▤" },
  { id: "queue", label: "Queue Monitor", icon: "☰" },
  { id: "worker", label: "Worker Monitor", icon: "⚙" },
  { id: "workflow", label: "Workflow Monitor", icon: "↻" },
  { id: "retry", label: "Retry Queue", icon: "↺" },
  { id: "dlq", label: "Dead Letter Queue", icon: "☠" },
  { id: "audit", label: "Audit Logs", icon: "▦" },
  { id: "reports", label: "Reports", icon: "▲" },
  { id: "reconciliation", label: "Reconciliation", icon: "⇄" },
  { id: "admin", label: "Administration", icon: "⚿" },
  { id: "about", label: "About", icon: "ⓘ" },
];

export default function PNBDashboard() {
  const [active, setActive] = useState("dashboard");
  const [now, setNow] = useState(new Date());
  const [collapsed, setCollapsed] = useState(false);
  const [engineStatus, setEngineStatus] = useState("UNKNOWN");

  // Global KPI State
  const [kpi, setKpi] = useState({
    processedTotal: 0,
    queueDepth: 0,
    dlqCount: 0,
    apiHealthy: false
  });

  // Global Clock & Polling
  useEffect(() => {
    const clockTimer = setInterval(() => setNow(new Date()), 1000);
    
    const fetchGlobalStats = async () => {
      try {
        const [statsRes, engineRes] = await Promise.all([
          fetch(`${API_BASE}/stats`),
          fetch(`${API_BASE}/engine/status`)
        ]);
        
        if (statsRes.ok && engineRes.ok) {
          const stats = await statsRes.json();
          const engine = await engineRes.json();
          
          setKpi({
            processedTotal: stats.processed || 0,
            queueDepth: stats.queue || 0,
            dlqCount: stats.dlq || 0,
            apiHealthy: true
          });
          setEngineStatus(engine.status);
        }
      } catch (err) {
        setKpi(prev => ({ ...prev, apiHealthy: false }));
        setEngineStatus("OFFLINE");
      }
    };

    fetchGlobalStats();
    const statsTimer = setInterval(fetchGlobalStats, 3000);

    return () => {
      clearInterval(clockTimer);
      clearInterval(statsTimer);
    };
  }, []);

  return (
    <div style={s.app}>
      <style>{`
        @import url('https://fonts.googleapis.com/css2?family=Playfair+Display:wght@600;700;800&family=Inter:wght@400;500;600;700&display=swap');
        * { box-sizing: border-box; }
        ::-webkit-scrollbar { width: 8px; height: 8px; }
        ::-webkit-scrollbar-thumb { background: #D8B23A; border-radius: 4px; }
        ::-webkit-scrollbar-track { background: #FBF3E2; }
        button:focus-visible, a:focus-visible { outline: 2px solid #A61C1C; outline-offset: 2px; }
      `}</style>

      {/* ===== TOP RIBBON ===== */}
      <header style={s.topbar}>
        <div style={s.topbarLeft}>
          <button onClick={() => setCollapsed((c) => !c)} style={s.collapseBtn} aria-label="Toggle sidebar">☰</button>
          
          {/* Base64 User Logo */}
          <img 
            src="https://static.vecteezy.com/system/resources/previews/020/336/282/original/punjab-national-bank-pnb-bank-logo-free-free-vector.jpg"
            style={{ width: 36, height: 36, borderRadius: '50%', objectFit: 'cover' }} 
          />
          
          <div style={{ marginLeft: 12 }}>
            <div style={s.bankName}>पंजाब नैशनल बैंक</div>
            <div style={s.bankNameEn}>Indigenous Middleware Platform</div>
          </div>
        </div>
        <div style={s.topbarRight}>
          <StatusPill label="API" value={kpi.apiHealthy ? "Connected" : "Offline"} tone={kpi.apiHealthy ? "good" : "bad"} />
          <StatusPill label="Engine" value={engineStatus} tone={engineStatus === "RUNNING" ? "good" : engineStatus === "PAUSED" ? "warn" : "bad"} />
          <div style={s.clock}>{now.toLocaleTimeString("en-IN")}</div>
        </div>
      </header>
      <div style={s.goldRule} />

      <div style={s.body}>
        {/* ===== SIDEBAR ===== */}
        <nav style={{ ...s.sidebar, width: collapsed ? 68 : 240 }}>
          {NAV.map((item) => (
            <button
              key={item.id}
              onClick={() => setActive(item.id)}
              style={{
                ...s.navItem,
                background: active === item.id ? "linear-gradient(90deg,#F2B705,#D89A00)" : "transparent",
                color: active === item.id ? "#4A1000" : "#F5E2C8",
                fontWeight: active === item.id ? 700 : 500,
              }}
              title={item.label}
            >
              <span style={s.navIcon}>{item.icon}</span>
              {!collapsed && <span>{item.label}</span>}
            </button>
          ))}
          <div style={s.sidebarFooter}>
            {!collapsed && <span>© PNB Digital Ops</span>}
          </div>
        </nav>

        {/* ===== MAIN CONTENT ===== */}
        <main style={s.main}>
          {active === "dashboard" && <DashboardView kpi={kpi} />}
          {active === "health" && <HealthView apiHealthy={kpi.apiHealthy} engineStatus={engineStatus} />}
          {active === "queue" && <QueueView kpi={kpi} />}
          {active === "workflow" && <WorkflowView />}
          {active === "retry" && <RetryView />}
          {active === "dlq" && <DlqView />}
          {active === "audit" && <AuditView />}
          {active === "admin" && <AdminView engineStatus={engineStatus} />}
          {/* Note: Views requiring data not yet exposed by backend display placeholders */}
          {active === "folder" && <ViewHeader title="Folder Monitor" subtitle="Awaiting local file system metrics API" />}
          {active === "worker" && <ViewHeader title="Worker Monitor" subtitle="Awaiting worker thread OS metrics API" />}
          {active === "reports" && <ViewHeader title="Reports" subtitle="Awaiting analytical aggregation API" />}
          {active === "reconciliation" && <ViewHeader title="Reconciliation" subtitle="Awaiting reconciliation detailed API" />}
          {active === "about" && <AboutView />}
        </main>
      </div>
    </div>
  );
}

/* ============================================================
   VIEWS (FUELED BY REAL DATA)
   ============================================================ */
function DashboardView({ kpi }) {
  return (
    <>
      <ViewHeader title="Dashboard" subtitle="Real-time overview of the middleware estate" />
      <div style={s.kpiGrid}>
        <Kpi label="Messages Processed" value={kpi.processedTotal.toLocaleString("en-IN")} />
        <Kpi label="Queue Depth" value={kpi.queueDepth} tone={kpi.queueDepth > 50 ? "#B8860B" : "#1E7A34"} />
        <Kpi label="DLQ Count" value={kpi.dlqCount} tone={kpi.dlqCount > 0 ? "#A61C1C" : "#1E7A34"} />
      </div>
    </>
  );
}

function HealthView({ apiHealthy, engineStatus }) {
  const services = [
    ["Middleware API", apiHealthy ? "good" : "bad", apiHealthy ? "Reachable" : "Offline"],
    ["Orchestration Engine", engineStatus === "RUNNING" ? "good" : "warn", engineStatus],
  ];
  return (
    <>
      <ViewHeader title="Health Monitor" subtitle="Component-level status across the platform" />
      <div style={s.kpiGrid}>
        {services.map(([name, tone, status]) => (
          <div key={name} style={s.healthCard}>
            <span>{name}</span>
            <Badge text={status} tone={tone} />
          </div>
        ))}
      </div>
    </>
  );
}

function QueueView({ kpi }) {
  return (
    <>
      <ViewHeader title="Queue Monitor" subtitle="Live message-queue depths" />
      <div style={s.kpiGrid}>
        <Kpi label="Pending / Retrying" value={kpi.queueDepth} />
        <Kpi label="Successfully Processed" value={kpi.processedTotal} tone="#1E7A34" />
        <Kpi label="Dead Lettered" value={kpi.dlqCount} tone="#A61C1C" />
      </div>
    </>
  );
}

function WorkflowView() {
  const [messages, setMessages] = useState([]);
  
  const fetchWorkflows = useCallback(async () => {
    try {
      const res = await fetch(`${API_BASE}/workflow`);
      const data = await res.json();
      setMessages(data.messages || []);
    } catch (e) { console.error("Failed to fetch workflows"); }
  }, []);

  useEffect(() => {
    fetchWorkflows();
    const t = setInterval(fetchWorkflows, 3000);
    return () => clearInterval(t);
  }, [fetchWorkflows]);

  const rows = messages.map(m => (
    <tr key={m.request_id} style={s.tr}>
      <td style={s.td}><code>{m.request_id}</code></td>
      <td style={s.td}>{m.target_system}</td>
      <td style={s.td}>{m.workflow_stage || "N/A"}</td>
      <td style={s.td}>{m.locked_by || "Unassigned"}</td>
      <td style={s.td}>
        <Badge text={m.status} tone={m.status === "PROCESSING" ? "good" : m.status === "RETRYING" ? "warn" : "neutral"} />
      </td>
    </tr>
  ));

  return (
    <>
      <ViewHeader title="Workflow Monitor" subtitle="In-flight orchestration steps (Messages Queue)" />
      <Panel title="Active Workflows">
        <Table columns={["Request ID", "Target System", "Current Stage", "Locked By", "Status"]} rows={rows} />
      </Panel>
    </>
  );
}

function RetryView() {
  const [retries, setRetries] = useState([]);
  
  useEffect(() => {
    const fetchRetries = async () => {
      try {
        const res = await fetch(`${API_BASE}/workflow`);
        const data = await res.json();
        setRetries((data.messages || []).filter(m => m.status === 'RETRYING'));
      } catch (e) { console.error("Failed to fetch retries"); }
    };
    fetchRetries();
    const t = setInterval(fetchRetries, 3000);
    return () => clearInterval(t);
  }, []);

  const rows = retries.map(m => (
    <tr key={m.request_id} style={s.tr}>
      <td style={s.td}><code>{m.request_id}</code></td>
      <td style={s.td}>{m.target_system}</td>
      <td style={s.td}>{m.retry_count} / 3</td>
      <td style={s.td}>{new Date(m.updated_at).toLocaleTimeString()}</td>
    </tr>
  ));

  return (
    <>
      <ViewHeader title="Retry Queue" subtitle="Messages awaiting a scheduled retry" />
      <Panel title="Pending Retries">
        <Table columns={["Request ID", "Target System", "Current Attempt", "Last Updated"]} rows={rows} />
      </Panel>
    </>
  );
}

function DlqView() {
  const [dlq, setDlq] = useState([]);
  const [reviewingMsg, setReviewingMsg] = useState(null);
  const [editPayload, setEditPayload] = useState("");

  const fetchDlq = useCallback(async () => {
    try {
      const res = await fetch(`${API_BASE}/dlq`);
      const data = await res.json();
      setDlq(Array.isArray(data) ? data : []);
    } catch (e) { console.error("Failed to fetch DLQ"); }
  }, []);

  useEffect(() => {
    fetchDlq();
    const t = setInterval(fetchDlq, 5000);
    return () => clearInterval(t);
  }, [fetchDlq]);

  // Fast-track without editing
  const handleQuickRequeue = async (id) => {
    try {
      await fetch(`${API_BASE}/dlq/${id}/retry`, { method: "PUT" });
      fetchDlq(); 
    } catch (e) { console.error(e); }
  };

  const handleOpenReview = (msg) => {
    setReviewingMsg(msg);
    // Format JSON so it's readable in the textarea
    try {
      setEditPayload(JSON.stringify(JSON.parse(msg.payload), null, 2));
    } catch(e) {
      setEditPayload(msg.payload);
    }
  };

  const handleSaveAndRequeue = async () => {
    try {
      // 1. Verify JSON is valid before hitting backend
      const parsed = JSON.parse(editPayload);
      
      // 2. Submit to the retry endpoint with updated payload
      const response = await fetch(`${API_BASE}/dlq/${reviewingMsg.id}/retry`, {
        method: "PUT",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ payload: parsed })
      });

      if (!response.ok) {
        throw new Error("Failed to requeue message");
      }

      setReviewingMsg(null);
      fetchDlq();
    } catch (err) {
      alert("Invalid JSON payload or network error. Please ensure format is correct.");
    }
  };

  const rows = dlq.map(m => (
    <tr key={m.id} style={s.tr}>
      <td style={s.td}><code>{m.request_id}</code></td>
      <td style={s.td}>{m.target_system}</td>
      <td style={{ ...s.td, color: "#A61C1C", maxWidth: 300, overflow: 'hidden', textOverflow: 'ellipsis', whiteSpace: 'nowrap' }} title={m.error_message}>
        {m.error_message}
      </td>
      <td style={s.td}>
        <div style={{ display: "flex", gap: "8px" }}>
          <button style={s.retryBtn} onClick={() => handleQuickRequeue(m.id)}>Quick Requeue</button>
          <button style={s.reviewBtn} onClick={() => handleOpenReview(m)}>Review</button>
        </div>
      </td>
    </tr>
  ));

  return (
    <>
      <ViewHeader title="Dead Letter Queue" subtitle="Messages that exhausted all retries or hit business errors" />
      <Panel title="Dead-Lettered Messages">
        <Table columns={["Request ID", "System", "Failure Reason", "Actions"]} rows={rows} />
      </Panel>

      {/* DLQ Payload Review Modal */}
      {reviewingMsg && (
        <div style={s.modalOverlay}>
          <div style={s.modalContent}>
            <h3 style={{ marginTop: 0, color: "#4A1000", fontFamily: "'Playfair Display', serif" }}>Review & Edit Payload</h3>
            <p style={{ fontSize: 13, color: "#7A6A5F", marginBottom: 12 }}>
              <strong>Request ID:</strong> {reviewingMsg.request_id} <br/>
              <strong>Error:</strong> {reviewingMsg.error_message}
            </p>
            
            <textarea 
              style={s.textarea} 
              value={editPayload} 
              onChange={(e) => setEditPayload(e.target.value)} 
            />
            
            <div style={s.modalActions}>
              <button style={s.cancelBtn} onClick={() => setReviewingMsg(null)}>Cancel</button>
              <button style={s.saveBtn} onClick={handleSaveAndRequeue}>Save & Requeue</button>
            </div>
          </div>
        </div>
      )}
    </>
  );
}

function AuditView() {
  const [audit, setAudit] = useState([]);
  
  useEffect(() => {
    const fetchAudit = async () => {
      try {
        const res = await fetch(`${API_BASE}/workflow-execution`);
        const data = await res.json();
        setAudit(Array.isArray(data) ? data.slice(0, 100) : []); 
      } catch (e) { console.error("Failed to fetch audit log"); }
    };
    fetchAudit();
    const t = setInterval(fetchAudit, 5000);
    return () => clearInterval(t);
  }, []);

  return (
    <>
      <ViewHeader title="Audit Logs" subtitle="Chronological ledger of workflow executions" />
      <Panel title="Recent Workflow Transitions (Last 100)">
        <div style={s.consoleBox}>
          {audit.length === 0 ? <div style={s.consoleLine}>Waiting for execution data...</div> : null}
          {audit.map((row, i) => (
            <div key={i} style={s.consoleLine}>
              <span style={{ color: "#B8860B" }}>[{new Date(row.started_at).toLocaleTimeString()}]</span> 
              {" "}ID: {row.request_id} {"->"} Stage: <strong>{row.current_stage}</strong> [Status: {row.status}]
            </div>
          ))}
        </div>
      </Panel>
    </>
  );
}

function AdminView({ engineStatus }) {
  const handleEngineControl = async (action) => {
    try {
      await fetch(`${API_BASE}/engine/${action}`, { method: "POST" });
    } catch (e) { console.error(`Failed to ${action} engine`); }
  };

  return (
    <>
      <ViewHeader title="Administration" subtitle="Operational controls for the platform" />
      <Panel title="Engine Controls">
        <div style={s.adminGrid}>
          {engineStatus === "RUNNING" ? (
             <button style={s.adminBtn} onClick={() => handleEngineControl("pause")}>Pause Orchestrator</button>
          ) : (
             <button style={{...s.adminBtn, background: "#1E7A34", borderColor: "#145924"}} onClick={() => handleEngineControl("resume")}>Resume Orchestrator</button>
          )}
        </div>
      </Panel>
    </>
  );
}

function AboutView() {
  return (
    <>
      <ViewHeader title="About" subtitle="Platform information" />
      <Panel title="Indigenous Middleware Platform">
        <ul style={s.plainList}>
          <li><strong>Architecture:</strong> Node.js Backend + React Frontend</li>
          <li><strong>Database:</strong> SQL Server Ledger</li>
          <li><strong>Resilience:</strong> Circuit Breakers, Checkpoint State, Retry Queues</li>
        </ul>
      </Panel>
    </>
  );
}

/* ============================================================
   SHARED COMPONENTS & STYLES 
   ============================================================ */
function ViewHeader({ title, subtitle }) {
  return (
    <div style={s.viewHeader}>
      <h2 style={s.viewTitle}>{title}</h2>
      <p style={s.viewSubtitle}>{subtitle}</p>
      <div style={s.headerRule} />
    </div>
  );
}

function StatusPill({ label, value, tone }) {
  const toneColor = tone === "good" ? "#1E7A34" : tone === "warn" ? "#B8860B" : "#5B4636";
  return (
    <div style={s.pill}>
      <span style={{ color: "#C9A227", fontSize: 11, textTransform: "uppercase", letterSpacing: 0.5 }}>{label}</span>
      <span style={{ color: toneColor === "#5B4636" ? "#FFF9EF" : "#FFF9EF", fontWeight: 700, fontSize: 13 }}>
        <Dot tone={tone} /> {value}
      </span>
    </div>
  );
}

function Dot({ tone }) {
  const color = tone === "good" ? "#3ECF6E" : tone === "warn" ? "#F2B705" : "#E0C89A";
  return <span style={{ display: "inline-block", width: 7, height: 7, borderRadius: "50%", background: color, marginRight: 5 }} />;
}

function Panel({ title, children, accent = "#A61C1C", right }) {
  return (
    <section style={s.panel}>
      <div style={s.panelHeader}>
        <h3 style={{ ...s.panelTitle, borderLeft: `4px solid ${accent}` }}>{title}</h3>
        {right}
      </div>
      {children}
    </section>
  );
}

function Kpi({ label, value, tone = "#A61C1C", suffix = "" }) {
  return (
    <div style={s.kpiCard}>
      <div style={s.kpiLabel}>{label}</div>
      <div style={{ ...s.kpiVal, color: tone }}>
        {value}
        <span style={{ fontSize: 14, marginLeft: 3, color: "#B79A73" }}>{suffix}</span>
      </div>
    </div>
  );
}

function Badge({ text, tone = "neutral" }) {
  const map = {
    good: { bg: "#E7F5EA", fg: "#1E7A34", bd: "#BFE3C8" },
    warn: { bg: "#FFF4D6", fg: "#8A6300", bd: "#F2D98A" },
    bad: { bg: "#FCE8E8", fg: "#A61C1C", bd: "#F3B9B9" },
    neutral: { bg: "#F1E9DB", fg: "#5B4636", bd: "#E0CFA9" },
  };
  const c = map[tone] || map.neutral;
  return (
    <span style={{ background: c.bg, color: c.fg, border: `1px solid ${c.bd}`, borderRadius: 12, padding: "3px 10px", fontSize: 12, fontWeight: 700 }}>
      {text}
    </span>
  );
}

function Table({ columns, rows, empty }) {
  return (
    <div style={s.tableWrap}>
      <table style={s.table}>
        <thead>
          <tr>
            {columns.map((c) => (
              <th key={c} style={s.th}>{c}</th>
            ))}
          </tr>
        </thead>
        <tbody>
          {rows.length === 0 ? (
            <tr><td colSpan={columns.length} style={s.emptyCell}>{empty || "No records."}</td></tr>
          ) : rows}
        </tbody>
      </table>
    </div>
  );
}

const s = {
  app: { fontFamily: "'Inter', -apple-system, sans-serif", background: "#FFF9EF", color: "#2B1810", minHeight: "100vh" },
  topbar: { display: "flex", justifyContent: "space-between", alignItems: "center", background: "linear-gradient(90deg,#7A1414,#A61C1C 55%,#8C1616)", padding: "10px 20px", color: "#FFF9EF" },
  topbarLeft: { display: "flex", alignItems: "center" },
  collapseBtn: { background: "rgba(255,255,255,0.12)", border: "1px solid rgba(255,255,255,0.25)", color: "#FFF9EF", borderRadius: 6, width: 32, height: 32, cursor: "pointer", marginRight: 12, fontSize: 14 },
  bankName: { fontFamily: "'Playfair Display', serif", fontWeight: 700, fontSize: 17, lineHeight: 1.1 },
  bankNameEn: { fontSize: 11.5, color: "#F0D9A8", letterSpacing: 0.3, marginTop: 2 },
  topbarRight: { display: "flex", alignItems: "center", gap: 18 },
  pill: { display: "flex", flexDirection: "column", alignItems: "flex-start", lineHeight: 1.3 },
  clock: { fontFamily: "Consolas, monospace", fontSize: 14, fontWeight: 700, color: "#F2B705", marginLeft: 4 },
  goldRule: { height: 4, background: "linear-gradient(90deg,#D89A00,#F2E29A,#D89A00)" },
  body: { display: "flex" },
  sidebar: { background: "linear-gradient(180deg,#6E1010,#4A0A0A)", minHeight: "calc(100vh - 54px)", display: "flex", flexDirection: "column", padding: "14px 8px", gap: 3, transition: "width 0.2s ease", flexShrink: 0 },
  navItem: { display: "flex", alignItems: "center", gap: 10, padding: "10px 12px", border: "none", borderRadius: 6, cursor: "pointer", fontSize: 13.5, textAlign: "left", width: "100%" },
  navIcon: { fontSize: 16, width: 18, textAlign: "center" },
  sidebarFooter: { marginTop: "auto", padding: "12px", fontSize: 11, color: "#C9A6A6" },
  main: { flex: 1, padding: "24px 28px", minWidth: 0 },
  viewHeader: { marginBottom: 22 },
  viewTitle: { fontFamily: "'Playfair Display', serif", fontSize: 26, margin: 0, color: "#6E1010" },
  viewSubtitle: { color: "#7A6A5F", fontSize: 13.5, margin: "4px 0 0 0" },
  headerRule: { height: 2, background: "linear-gradient(90deg,#F2B705,transparent)", marginTop: 12, width: 160 },
  kpiGrid: { display: "grid", gridTemplateColumns: "repeat(auto-fit, minmax(190px, 1fr))", gap: 14, marginBottom: 22 },
  kpiCard: { background: "#FFFFFF", border: "1px solid #EFDFC0", borderLeft: "4px solid #F2B705", borderRadius: 8, padding: "16px 18px", boxShadow: "0 1px 3px rgba(107,20,20,0.06)" },
  kpiLabel: { fontSize: 11.5, textTransform: "uppercase", letterSpacing: 0.4, color: "#8A7B6C", fontWeight: 600 },
  kpiVal: { fontSize: 26, fontWeight: 800, marginTop: 6, fontFamily: "'Playfair Display', serif" },
  panel: { background: "#FFFFFF", border: "1px solid #EFDFC0", borderRadius: 10, padding: 18, boxShadow: "0 1px 3px rgba(107,20,20,0.06)", marginBottom: 22 },
  panelHeader: { display: "flex", justifyContent: "space-between", alignItems: "center", marginBottom: 14 },
  panelTitle: { fontSize: 14.5, margin: 0, paddingLeft: 10, color: "#4A1000", fontWeight: 700 },
  healthCard: { background: "#FFFFFF", border: "1px solid #EFDFC0", borderRadius: 8, padding: "14px 16px", display: "flex", justifyContent: "space-between", alignItems: "center", fontSize: 13.5, fontWeight: 600 },
  tableWrap: { overflowX: "auto" },
  table: { width: "100%", borderCollapse: "collapse", fontSize: 13.5 },
  th: { textAlign: "left", padding: "8px 10px", color: "#8A7B6C", fontSize: 11.5, textTransform: "uppercase", borderBottom: "2px solid #F1E4C4" },
  tr: { borderBottom: "1px solid #F1E9DB" },
  td: { padding: "10px 10px", color: "#3A2C22" },
  emptyCell: { padding: "20px 0", textAlign: "center", color: "#B0A08C", fontStyle: "italic" },
  consoleBox: { background: "#FFFCF4", border: "1px solid #F1E4C4", borderRadius: 6, padding: 14, fontFamily: "Consolas, monospace", fontSize: 12.5, maxHeight: 400, overflowY: "auto" },
  consoleLine: { padding: "3px 0", borderBottom: "1px dashed #F1E4C4" },
  retryBtn: { background: "#A61C1C", color: "#fff", border: "none", borderRadius: 5, padding: "6px 12px", fontSize: 12, fontWeight: 700, cursor: "pointer" },
  reviewBtn: { background: "#F1E9DB", color: "#5B4636", border: "1px solid #E0CFA9", borderRadius: 5, padding: "6px 12px", fontSize: 12, fontWeight: 700, cursor: "pointer" },
  adminGrid: { display: "grid", gridTemplateColumns: "repeat(auto-fit, minmax(180px, 1fr))", gap: 10 },
  adminBtn: { background: "linear-gradient(180deg,#A61C1C,#7A1414)", color: "#FFF9EF", border: "1px solid #6E1010", borderRadius: 7, padding: "12px 14px", fontSize: 13, fontWeight: 700, cursor: "pointer" },
  plainList: { listStyle: "none", padding: 0, margin: 0, display: "flex", flexDirection: "column", gap: 8, fontSize: 13.5, color: "#4A3A2E" },
  
  // Modal Styles
  modalOverlay: { position: "fixed", top: 0, left: 0, right: 0, bottom: 0, background: "rgba(0,0,0,0.6)", display: "flex", alignItems: "center", justifyContent: "center", zIndex: 1000 },
  modalContent: { background: "#FFF9EF", padding: 24, borderRadius: 8, width: 600, maxWidth: "90%", boxShadow: "0 4px 12px rgba(0,0,0,0.2)", border: "1px solid #EFDFC0" },
  textarea: { width: "100%", height: 250, fontFamily: "Consolas, monospace", fontSize: 13, padding: 12, border: "1px solid #E0CFA9", borderRadius: 4, background: "#FFFCF4", marginTop: 12, marginBottom: 16, resize: "vertical" },
  modalActions: { display: "flex", justifyContent: "flex-end", gap: 12 },
  cancelBtn: { padding: "8px 16px", background: "#F1E9DB", border: "1px solid #E0CFA9", borderRadius: 4, cursor: "pointer", fontWeight: 600, color: "#5B4636" },
  saveBtn: { padding: "8px 16px", background: "#1E7A34", border: "none", borderRadius: 4, cursor: "pointer", fontWeight: 700, color: "#FFF" },
};