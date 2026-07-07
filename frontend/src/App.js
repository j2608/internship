import React, { useState, useEffect, useRef, useCallback } from "react";

const API_BASE_URL = "http://localhost:5000";

// ==========================================
// 🎨 ENGINE HELPER: VISUAL BADGE MAPPING
// ==========================================
function getPriorityConfig(priority, routingKey) {
  let score = priority;
  if (score === undefined && routingKey) {
    const key = routingKey.toLowerCase().trim();
    if (["fraud", "otp", "card.block"].includes(key)) score = 10;
    else if (["payment.cbs", "upi", "imps", "pfms.xml.inbound"].includes(key)) score = 9;
    else if (key === "neft") score = 8;
    else if (key === "balance") score = 5;
    else if (key === "statement") score = 4;
    else if (["email", "notification"].includes(key)) score = 2;
    else score = 1;
  }

  if (score >= 9) return { label: `CRITICAL (${score})`, bg: "#dc2626", text: "#fef2f2" };
  if (score >= 7) return { label: `HIGH (${score})`, bg: "#ea580c", text: "#fff7ed" };
  if (score >= 4) return { label: `NORMAL (${score})`, bg: "#2563eb", text: "#eff6ff" };
  return { label: `LOW (${score})`, bg: "#4b5563", text: "#f9fafb" };
}

// ==========================================
// 🧪 RAW / ANY-FORMAT MESSAGE SENDER PRESETS
// Static — lives outside the component so it's a stable reference and never
// needs to appear in a useCallback/useEffect dependency array.
// ==========================================
const RAW_FORMAT_PRESETS = {
  json: {
    label: "JSON",
    contentType: "application/json",
    template: () => JSON.stringify({
      request_id: "REQ_" + Math.random().toString(36).substring(2, 10).toUpperCase(),
      routing_key: "payment.cbs",
      payload: { from: "ACC123", to: "ACC789", amount: 500 }
    }, null, 2)
  },
  xml: {
    label: "XML",
    contentType: "application/xml",
    template: () => `<?xml version="1.0" encoding="UTF-8"?>
<EsbTransactionPacket>
  <Header>
    <RequestId>REQ_${Math.random().toString(36).substring(2, 10).toUpperCase()}</RequestId>
    <RoutingKey>neft</RoutingKey>
  </Header>
  <Payload>
    <FromAccount>ACC123</FromAccount>
    <ToAccount>ACC789</ToAccount>
    <Amount>500</Amount>
  </Payload>
</EsbTransactionPacket>`
  },
  form: {
    label: "Form URL-Encoded",
    contentType: "application/x-www-form-urlencoded",
    template: () => `request_id=REQ_${Math.random().toString(36).substring(2, 10).toUpperCase()}&routing_key=balance&from=ACC123&to=ACC789&amount=500`
  },
  text: {
    label: "Plain Text",
    contentType: "text/plain",
    template: () => "FROM:ACC123|TO:ACC789|AMOUNT:500|ROUTING:notification"
  }
};

export default function Dashboard() {
  const [isMounted, setIsMounted] = useState(false);
  const [running, setRunning] = useState(true);
  const [speed, setSpeed] = useState(3000); 
  const [scenario, setScenario] = useState("mixed");

  // 🕹️ Backend pipeline orchestration state (Start/Stop the actual ESB engine —
  // distinct from "running" above, which only controls this dashboard's own polling)
  const [engineStatus, setEngineStatus] = useState("RUNNING");
  const [engineToggleBusy, setEngineToggleBusy] = useState(false);

  const [stats, setStats] = useState({
    queue: 0,
    processed: 0,
    dlq: 0,
    responses: 0
  });

  const [queues, setQueues] = useState([]);
  const [processedMessages, setProcessedMessages] = useState([]);
  const [dlqMessages, setDlqMessages] = useState([]);
  const [logs, setLogs] = useState([]);
  const [throughput, setThroughput] = useState([]);

  const [formRoutingKey, setFormRoutingKey] = useState("payment.cbs");
  const [formFrom, setFormFrom] = useState("ACC123");
  const [formTo, setFormTo] = useState("ACC789");
  const [formAmount, setFormAmount] = useState("500");

  const [activeModalItem, setActiveModalItem] = useState(null);
  const [editablePayload, setEditablePayload] = useState("");
  const [reviewNotes, setReviewNotes] = useState("");

  // 🧪 RAW / ANY-FORMAT MESSAGE SENDER
  // Lets you fire a message in whatever wire format the target channel expects
  // (JSON, XML, form-urlencoded, plain text, custom...) WITHOUT touching
  // submitPayloadToPipeline or adding another `if (routingKey === ...)` branch.
  // You control the exact Content-Type, extra headers, and raw body yourself.
  // (RAW_FORMAT_PRESETS itself lives at module scope above the component.)
  const [rawFormat, setRawFormat] = useState("json");
  const [rawContentType, setRawContentType] = useState(RAW_FORMAT_PRESETS.json.contentType);
  const [rawExtraHeaders, setRawExtraHeaders] = useState("");
  const [rawBody, setRawBody] = useState(RAW_FORMAT_PRESETS.json.template());
  const [rawSending, setRawSending] = useState(false);

  const lastProcessedCount = useRef(0);

  const addLog = useCallback((text, type = "info") => {
    const newLog = {
      id: crypto.randomUUID ? crypto.randomUUID() : Math.random().toString(36).slice(2, 11),
      time: new Date().toLocaleTimeString(),
      text,
      type
    };
    setLogs((prev) => [newLog, ...prev.slice(0, 49)]);
  }, []);

  const loadStats = useCallback(async () => {
    if (!running) return;

    try {
      const [resStats, resMessages, resProcessed, resDlq, resEngine] = await Promise.all([
        fetch(`${API_BASE_URL}/stats`).then(r => r.json()),
        fetch(`${API_BASE_URL}/messages`).then(r => r.json()),
        fetch(`${API_BASE_URL}/processed`).then(r => r.json()),
        fetch(`${API_BASE_URL}/dlq`).then(r => r.json()),
        fetch(`${API_BASE_URL}/engine/status`).then(r => r.json()).catch(() => null)
      ]);

      setStats({
        queue: resStats.queue || 0,
        processed: resStats.processed || 0,
        dlq: resStats.dlq || 0,
        responses: resStats.responses || 0
      });

      setQueues(resMessages || []);
      setProcessedMessages(resProcessed || []);
      setDlqMessages(resDlq || []);

      if (resEngine && resEngine.status) {
        setEngineStatus(resEngine.status);
      }

      const diff = (resStats.processed || 0) - lastProcessedCount.current;
      lastProcessedCount.current = resStats.processed || 0;

      setThroughput((prev) => {
        const updated = [...prev, diff >= 0 ? diff : 0];
        return updated.slice(-20);
      });

    } catch (err) {
      addLog(`Network telemetry lookup failure: ${err.message}`, "error");
    }
  }, [running, addLog]);

  // 🕹️ Toggle the backend pipeline itself (Circuit Breaker / ISO / CBS leg).
  // Pausing does NOT stop this dashboard's polling — you'll still see live
  // queue counts — it only stops workers from claiming new messages and
  // checkpoints anything about to hit the Circuit Breaker so it resumes
  // from that exact point instead of restarting.
  const toggleEngine = useCallback(async () => {
    setEngineToggleBusy(true);
    try {
      const endpoint = engineStatus === "PAUSED" ? "resume" : "pause";
      const res = await fetch(`${API_BASE_URL}/engine/${endpoint}`, { method: "POST" }).then(r => r.json());
      setEngineStatus(res.status || (endpoint === "pause" ? "PAUSED" : "RUNNING"));
      addLog(
        res.status === "PAUSED"
          ? "⏸️ Pipeline orchestration PAUSED — workers holding before Circuit Breaker/CBS leg."
          : "▶️ Pipeline orchestration RESUMED — workers claiming from last checkpoint.",
        res.status === "PAUSED" ? "error" : "success"
      );
      loadStats();
    } catch (err) {
      addLog(`Engine control call failed: ${err.message}`, "error");
    } finally {
      setEngineToggleBusy(false);
    }
  }, [engineStatus, addLog, loadStats]);

  // Unified pipeline feeder optimized for concurrent scheduling instances
  const submitPayloadToPipeline = useCallback(async (routingKey, from, to, amount) => {
    try {
      const generatedRequestId = "REQ_" + Math.random().toString(36).substring(2, 10).toUpperCase();
      
      let bodyData;
      let contentType = "application/json";
      let requestHeaders = { "Content-Type": contentType };

      // 🛠️ ESB NEFT XML TRANSFORMATION BLOCK
      if (routingKey === "neft") {
        contentType = "application/xml";
        requestHeaders["Content-Type"] = contentType;
        bodyData = `<?xml version="1.0" encoding="UTF-8"?>
<EsbTransactionPacket>
  <Header>
    <RequestId>${generatedRequestId}</RequestId>
    <RoutingKey>${routingKey}</RoutingKey>
  </Header>
  <Payload>
    <FromAccount>${from}</FromAccount>
    <ToAccount>${to}</ToAccount>
    <Amount>${parseFloat(amount) || 0}</Amount>
  </Payload>
</EsbTransactionPacket>`;
      } 
      // 🏛️ ADDED: PFMS PAO XML Integration Flow
      else if (routingKey === "pfms.xml.inbound") {
        contentType = "application/xml";
        requestHeaders = {
            "Content-Type": contentType,
            "X-Target-System": "pfms-pao",
            "X-Request-ID": generatedRequestId,
            "X-Routing-Key": routingKey
        };
        bodyData = `<?xml version="1.0" encoding="UTF-8"?>
<PFMSPaymentRequest>
  <RequestId>${generatedRequestId}</RequestId>
  <Beneficiary>
    <AccountNumber>${to}</AccountNumber>
  </Beneficiary>
  <Payment>
    <Amount>${parseFloat(amount) || 0}</Amount>
    <TransactionType>INTERBANK</TransactionType>
  </Payment>
</PFMSPaymentRequest>`;
      } 
      else {
        // Standard JSON payload structure for all other channels
        bodyData = JSON.stringify({
          request_id: generatedRequestId,
          routing_key: routingKey,
          payload: {
            from: from,
            to: to,
            amount: parseFloat(amount) || 0
          }
        });
      }

      const res = await fetch(`${API_BASE_URL}/send`, {
        method: "POST",
        headers: requestHeaders,
        body: bodyData
      }).then(r => r.json());

      addLog(`Dispatched message package: ${res.message || "Queued"} | ID: ${generatedRequestId}`, "success");
      loadStats();
    } catch (err) {
      addLog(`Manual pipeline feed failure: ${err.message}`, "error");
    }
  }, [addLog, loadStats]);

  const handleSendMessage = (e) => {
    if (e) e.preventDefault();
    submitPayloadToPipeline(formRoutingKey, formFrom, formTo, formAmount);
  };

  // Switch the raw-sender's active format, refilling with that format's template
  // (only if the box still holds a previous template — we never clobber real edits)
  const handleRawFormatChange = (newFormat) => {
    const preset = RAW_FORMAT_PRESETS[newFormat];
    const wasUntouched = Object.values(RAW_FORMAT_PRESETS).some(p => p.template() === rawBody) || rawBody.trim() === "";
    setRawFormat(newFormat);
    setRawContentType(preset.contentType);
    if (wasUntouched) setRawBody(preset.template());
  };

  const handleLoadRawTemplate = () => {
    setRawBody(RAW_FORMAT_PRESETS[rawFormat].template());
  };

  // 🌐 GENERIC ANY-FORMAT SENDER
  // Posts EXACTLY the bytes you typed, with EXACTLY the Content-Type (and any
  // extra headers) you specify. No routing-key branching, no JSON/XML
  // transformation — this is the escape hatch for one-off / new formats
  // without editing submitPayloadToPipeline.
  const sendRawPayload = useCallback(async (e) => {
    if (e) e.preventDefault();
    setRawSending(true);
    try {
      let extraHeaders = {};
      if (rawExtraHeaders.trim()) {
        try {
          extraHeaders = JSON.parse(rawExtraHeaders);
        } catch (parseErr) {
          alert("Extra Headers must be valid JSON, e.g. {\"X-Custom\": \"value\"}");
          setRawSending(false);
          return;
        }
      }

      const headers = { "Content-Type": rawContentType || "text/plain", ...extraHeaders };

      const res = await fetch(`${API_BASE_URL}/send`, {
        method: "POST",
        headers,
        body: rawBody
      });

      const rawText = await res.text();
      let parsedResult = rawText;
      try { parsedResult = JSON.parse(rawText); } catch (_) { /* not JSON, that's fine */ }

      if (res.ok) {
        addLog(`📡 Raw ${RAW_FORMAT_PRESETS[rawFormat]?.label || rawContentType} message sent | Status ${res.status}`, "success");
      } else {
        addLog(`❌ Raw send rejected by server (HTTP ${res.status}): ${typeof parsedResult === "string" ? parsedResult.substring(0, 200) : JSON.stringify(parsedResult)}`, "error");
      }
      loadStats();
    } catch (err) {
      addLog(`Raw payload dispatch failed: ${err.message}`, "error");
    } finally {
      setRawSending(false);
    }
  }, [rawContentType, rawExtraHeaders, rawBody, rawFormat, addLog, loadStats]);

  const openInspectionModal = async (id) => {
    try {
      const itemDetails = await fetch(`${API_BASE_URL}/dlq/${id}`).then(r => r.json());
      setActiveModalItem(itemDetails);
      setReviewNotes(itemDetails.review_notes || "");
      
      try {
        const parsed = typeof itemDetails.payload === "string" ? JSON.parse(itemDetails.payload) : itemDetails.payload;
        setEditablePayload(JSON.stringify(parsed, null, 2));
      } catch (e) {
        setEditablePayload(itemDetails.payload);
      }
    } catch (err) {
      addLog(`Could not fetch details for item #${id}: ${err.message}`, "error");
    }
  };

  const handleReprocessDlq = async (id) => {
    try {
      let verifiedPayload;
      try {
        verifiedPayload = JSON.parse(editablePayload);
        
        // Strict evaluation to prevent casting literal strings like "ACC123" into NaN
        if (verifiedPayload.from && !isNaN(verifiedPayload.from) && String(verifiedPayload.from).trim() !== "") verifiedPayload.from = Number(verifiedPayload.from);
        if (verifiedPayload.to && !isNaN(verifiedPayload.to) && String(verifiedPayload.to).trim() !== "") verifiedPayload.to = Number(verifiedPayload.to);
        if (verifiedPayload.amount && !isNaN(verifiedPayload.amount) && String(verifiedPayload.amount).trim() !== "") verifiedPayload.amount = Number(verifiedPayload.amount);
      } catch (e) {
        alert("Syntax Error: Ensure your edited payload fields are fully compliant standard JSON structures!");
        return;
      }

      addLog(`Saving layout modifications and triggering reprocessing pipeline execution for row #${id}...`, "info");
      
      const saveRes = await fetch(`${API_BASE_URL}/dlq/${id}`, {
        method: "PUT",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ payload: verifiedPayload })
      });

      if (!saveRes.ok) {
        const saveData = await saveRes.json();
        throw new Error(`Changes persistence rejected: ${saveData.error || "Schema Exception"}`);
      }

      const res = await fetch(`${API_BASE_URL}/reprocess/${id}`, { method: "POST" });
      const data = await res.json();

      if (res.ok) {
        addLog(`✅ Reprocessing complete! Cleared out of DLQ and saved to destination tables.`, "success");
        setActiveModalItem(null); 
      } else {
        addLog(`❌ Reprocessing execution failure: ${data.error}`, "error");
        setActiveModalItem(prev => ({ ...prev, error_message: data.details || data.error }));
        alert(`Reprocess Failed:\n${data.error}\n\nTrace Details: ${data.details || ""}`);
      }
      loadStats();
    } catch (err) {
      addLog(`DLQ manual redirection failed: ${err.message}`, "error");
      alert(`Execution Error: ${err.message}`);
    }
  };

  const handleSavePayloadAndAudit = async () => {
    try {
      let verifiedPayload;
      try {
        verifiedPayload = JSON.parse(editablePayload);
      } catch (e) {
        alert("Syntax Error: The payload data field must represent a structurally valid JSON layout object!");
        return;
      }

      const res = await fetch(`${API_BASE_URL}/dlq/${activeModalItem.id}`, {
        method: "PUT",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ payload: verifiedPayload })
      });

      const data = await res.json();
      if (!res.ok) throw new Error(data.error || "Failed to update database.");

      addLog(`Saved payload corrections to database for DLQ row reference #${activeModalItem.id}`, "success");
      setActiveModalItem(prev => ({ ...prev, payload: JSON.stringify(verifiedPayload) }));
      loadStats();
      alert("Changes committed safely to database!");
    } catch (err) {
      addLog(`Database update call crashed: ${err.message}`, "error");
      alert(`Failed to save adjustments: ${err.message}`);
    }
  };

  const handleDeleteDlq = async (id) => {
    if (!window.confirm("Are you sure you want to completely expunge this message packet out of the system?")) return;
    try {
      const res = await fetch(`${API_BASE_URL}/dlq/${id}`, { method: "DELETE" }).then(r => r.json());
      addLog(`Message entry #${id} completely expunged: ${res.message}`, "info");
      setActiveModalItem(null);
      loadStats();
    } catch (err) {
      addLog(`Purging context tracking fault: ${err.message}`, "error");
    }
  };

  const triggerBurst = () => {
    let cycles = scenario === "heavy" ? 10 : 3;
    addLog(`Initiating load spike burst parameters: emitting ${cycles} payloads under variant [${scenario}]`, "info");
    for (let i = 0; i < cycles; i++) {
      setTimeout(() => { 
        submitPayloadToPipeline(formRoutingKey, formFrom, formTo, formAmount); 
      }, i * 150);
    }
  };

  useEffect(() => {
    setIsMounted(true);
  }, []);

  useEffect(() => {
    if (!isMounted) return;
    loadStats();
    const intervalTimer = setInterval(loadStats, speed);
    return () => clearInterval(intervalTimer);
  }, [isMounted, loadStats, speed]);

  if (!isMounted) return null;

  return (
    <div style={styles.appContainer}>
      <header style={styles.header}>
        <div>
          <h1 style={styles.title}>Enterprise Broker Middleware Dashboard</h1>
          <p style={styles.subtitle}>SQL Server Transactional Queuing Router Ledger Control Plane</p>
        </div>
        
        <div style={styles.controlBox}>
          <span style={{...styles.statusBadge, backgroundColor: engineStatus === "PAUSED" ? "#7c2d12" : "#065f46"}}>
            Engine: {engineStatus}
          </span>
          <button
            onClick={toggleEngine}
            disabled={engineToggleBusy}
            style={{...styles.btn, backgroundColor: engineStatus === "PAUSED" ? "#16a34a" : "#b91c1c", opacity: engineToggleBusy ? 0.6 : 1}}
            title="Starts/Stops the actual backend pipeline (Circuit Breaker / ISO / CBS leg). Checkpointed messages resume from where they stopped."
          >
            {engineStatus === "PAUSED" ? "▶ Start Engine" : "⏸ Stop Engine"}
          </button>
          <button onClick={() => setRunning(!running)} style={{...styles.btn, backgroundColor: running ? "#d97706" : "#2563eb"}}>
            {running ? "⏸ Pause Polling" : "▶ Resume Polling"}
          </button>
          <select value={speed} onChange={(e) => setSpeed(Number(e.target.value))} style={styles.dropdown}>
            <option value={1000}>Speed: 1s Ticks</option>
            <option value={3000}>Speed: 3s Ticks</option>
            <option value={5000}>Speed: 5s Ticks</option>
          </select>
          <select value={scenario} onChange={(e) => setScenario(e.target.value)} style={styles.dropdown}>
            <option value="mixed">Scenario: Mixed Load</option>
            <option value="heavy">Scenario: Heavy Traffic Burst</option>
            <option value="faulty">Scenario: Failures Mock</option>
          </select>
          <button onClick={triggerBurst} style={{...styles.btn, backgroundColor: "#dc2626"}}>⚡ Fire Simulated Burst</button>
        </div>
      </header>

      <section style={styles.kpiGrid}>
        <div style={styles.kpiCard}><div style={styles.kpiLabel}>Active Message Queue</div><div style={{...styles.kpiVal, color: "#f59e0b"}}>{stats.queue}</div></div>
        <div style={styles.kpiCard}><div style={styles.kpiLabel}>CBS Complete Transactions</div><div style={{...styles.kpiVal, color: "#10b981"}}>{stats.processed}</div></div>
        <div style={styles.kpiCard}><div style={styles.kpiLabel}>Dead Letter Deadlock (DLQ)</div><div style={{...styles.kpiVal, color: "#ef4444"}}>{stats.dlq}</div></div>
        <div style={styles.kpiCard}><div style={styles.kpiLabel}>Response Handshakes Tracked</div><div style={{...styles.kpiVal, color: "#3b82f6"}}>{stats.responses}</div></div>
      </section>

      <div style={styles.twoColumnGrid}>
        <div style={styles.panel}>
          <h3 style={styles.panelTitle}>Manual Transaction Queue Payload Injector</h3>
          <form onSubmit={handleSendMessage} style={styles.formLayout}>
            <label style={styles.labelField}>
              Routing Key Channel Priority:
              <select value={formRoutingKey} onChange={(e) => setFormRoutingKey(e.target.value)} style={styles.inputControl}>
                <option value="otp">OTP (Priority 10 - Critical)</option>
                <option value="card.block">Card Block Request (Priority 10 - Critical)</option>
                <option value="payment.cbs">CBS Core Payment (Priority 9 - Urgent)</option>
                <option value="pfms.xml.inbound">PFMS PAO (XML Integration Flow) (Priority 9 - Urgent)</option>
                <option value="upi">UPI Immediate Engine (Priority 9 - Urgent)</option>
                <option value="neft">NEFT Batch Account (Priority 8 - High)</option>
                <option value="balance"> Balance Inquiry Check (Priority 5 - Medium)</option>
                <option value="statement">PDF Statement Generation (Priority 4 - Normal)</option>
                <option value="email">Outbound Email Dispatch (Priority 2 - Low)</option>
                <option value="notification">Micro Push Notification (Priority 2 - Low)</option>
              </select>
            </label>
            <label style={styles.labelField}>Debtor Account (From): <input type="text" value={formFrom} onChange={(e) => setFormFrom(e.target.value)} style={styles.inputControl} /></label>
            <label style={styles.labelField}>Beneficiary Ledger (To): <input type="text" value={formTo} onChange={(e) => setFormTo(e.target.value)} style={styles.inputControl} /></label>
            <label style={styles.labelField}>Value Amount: <input type="number" value={formAmount} onChange={(e) => setFormAmount(e.target.value)} style={styles.inputControl} /></label>
            <button type="submit" style={{...styles.btn, backgroundColor: "#10b981", marginTop: "8px"}}>📥 Commit Transaction Packet to DB</button>
          </form>
        </div>

        <div style={styles.panel}>
          <h3 style={styles.panelTitle}>Rolling Throughput (Processed Per Refresh Cycle)</h3>
          <div style={styles.chartWrapper}>
            {throughput.length === 0 ? (
              <div style={styles.emptyTableText}>Awaiting pipeline telemetry monitoring ticks...</div>
            ) : (
              <div style={styles.barGraphLayout}>
                {throughput.map((val, idx) => (
                  <div key={idx} style={styles.graphColumnContainer}>
                    <div style={{...styles.graphBarSegment, height: `${Math.min(val * 15 + 4, 130)}px`, backgroundColor: val > 0 ? "#10b981" : "#4b5563"}} title={`Tick Delta: ${val}`} />
                    <span style={styles.barIndexSubtext}>{idx}</span>
                  </div>
                ))}
              </div>
            )}
          </div>
        </div>
      </div>

      <div style={{...styles.panel, marginBottom: "24px"}}>
        <h3 style={styles.panelTitle}>🌐 Any-Format Raw Message Sender</h3>
        <p style={{fontSize: "12px", color: "#94a3b8", margin: "-8px 0 16px 0"}}>
          Sends exactly the bytes below with the Content-Type you pick — JSON, XML, form-encoded, plain text,
          or anything else the receiving channel expects. Bypasses the routing-key format logic entirely, so
          new formats never require touching <code>submitPayloadToPipeline</code>.
        </p>
        <form onSubmit={sendRawPayload} style={styles.formLayout}>
          <div style={{display: "flex", gap: "12px", flexWrap: "wrap"}}>
            <label style={{...styles.labelField, flex: "1 1 160px"}}>
              Format Preset:
              <select value={rawFormat} onChange={(e) => handleRawFormatChange(e.target.value)} style={styles.inputControl}>
                {Object.entries(RAW_FORMAT_PRESETS).map(([key, cfg]) => (
                  <option key={key} value={key}>{cfg.label}</option>
                ))}
                <option value="custom">Custom / Other</option>
              </select>
            </label>
            <label style={{...styles.labelField, flex: "1 1 220px"}}>
              Content-Type Header:
              <input type="text" value={rawContentType} onChange={(e) => setRawContentType(e.target.value)} style={styles.inputControl} placeholder="e.g. application/soap+xml" />
            </label>
            <div style={{display: "flex", alignItems: "flex-end"}}>
              <button type="button" onClick={handleLoadRawTemplate} style={{...styles.btn, backgroundColor: "#475569"}}>↺ Load Template</button>
            </div>
          </div>

          <label style={styles.labelField}>
            Extra Headers (optional JSON object):
            <input
              type="text"
              value={rawExtraHeaders}
              onChange={(e) => setRawExtraHeaders(e.target.value)}
              style={styles.inputControl}
              placeholder='{"X-Target-System": "pfms-pao", "X-Request-ID": "REQ_123"}'
            />
          </label>

          <label style={styles.labelField}>
            Raw Message Body:
            <textarea rows="8" style={styles.modalTextarea} value={rawBody} onChange={(e) => setRawBody(e.target.value)} spellCheck={false} />
          </label>

          <button type="submit" disabled={rawSending} style={{...styles.btn, backgroundColor: "#06b6d4", marginTop: "4px", opacity: rawSending ? 0.6 : 1}}>
            {rawSending ? "Sending..." : "🚀 Send Raw Payload As-Is"}
          </button>
        </form>
      </div>

      <div style={styles.twoColumnGrid}>
        <div style={styles.panel}>
          <h3 style={styles.panelTitle}>Live Pending Message Buffer Influx ({queues.length})</h3>
          <div style={styles.tableOverflowBox}>
            <table style={styles.tableElement}>
              <thead>
                <tr style={styles.tableHeaderRow}>
                  <th style={styles.th}>ID</th>
                  <th style={styles.th}>Request ID</th>
                  <th style={styles.th}>Routing Stream</th>
                  <th style={styles.th}>Engine Rank Index</th>
                  <th style={styles.th}>Status</th>
                  <th style={styles.th}>Retry Tally</th>
                </tr>
              </thead>
              <tbody>
                {queues.length === 0 ? (
                  <tr><td colSpan={6} style={styles.emptyTableText}>No message objects pending inside transient buffer.</td></tr>
                ) : (
                  queues.map((item) => <QueueRow key={item.id} queue={item} />)
                )}
              </tbody>
            </table>
          </div>
        </div>

        <div style={styles.panel}>
          <h3 style={{...styles.panelTitle, color: "#f87171"}}>Dead Letter Queue Extraction Plane ({dlqMessages.length})</h3>
          <div style={styles.tableOverflowBox}>
            <table style={styles.tableElement}>
              <thead>
                <tr style={styles.tableHeaderRow}>
                  <th style={styles.th}>ID</th>
                  <th style={styles.th}>Rank</th>
                  <th style={styles.th}>Request Reference</th>
                  <th style={styles.th}>Failure Details Triggered</th>
                  <th style={styles.th}>Actions Control</th>
                </tr>
              </thead>
              <tbody>
                {dlqMessages.length === 0 ? (
                  <tr><td colSpan={5} style={styles.emptyTableText}>System status completely healthy. No records trapped inside DLQ logs.</td></tr>
                ) : (
                  dlqMessages.map((item) => {
                    const conf = getPriorityConfig(item.priority, item.routing_key);
                    return (
                      <tr key={item.id} style={styles.tableBodyRow}>
                        <td style={styles.td}>{item.id}</td>
                        <td style={styles.td}>
                          <span style={{...styles.statusBadge, backgroundColor: conf.bg, color: conf.text}}>{conf.label}</span>
                        </td>
                        <td style={styles.td}><code>{(item.request_id || "").substring(0, 10)}...</code></td>
                        <td style={{...styles.td, color: "#fc8181", fontSize: "12px"} } title={item.error_message}>{(item.error_message || "").substring(0, 24)}...</td>
                        <td style={{...styles.td, display: "flex", gap: "6px"}}>
                          <button onClick={() => openInspectionModal(item.id)} style={{...styles.reprocessBtn, backgroundColor: "#06b6d4"}}>👀 Inspect</button>
                          <button onClick={() => handleReprocessDlq(item.id)} style={styles.reprocessBtn}>🔄 Reprocess</button>
                          <button onClick={() => handleDeleteDlq(item.id)} style={{...styles.reprocessBtn, backgroundColor: "#ef4444"}}>🗑 Delete</button>
                        </td>
                      </tr>
                    );
                  })
                )}
              </tbody>
            </table>
          </div>
        </div>
      </div>

      <div style={{...styles.panel, marginTop: "24px"}}>
        <h3 style={styles.panelTitle}>Archive: Processed Transactions Historical Stream ({processedMessages.length})</h3>
        <div style={styles.tableOverflowBox}>
          <table style={styles.tableElement}>
            <thead>
              <tr style={styles.tableHeaderRow}>
                <th style={styles.th}>Archived ID</th>
                <th style={styles.th}>Priority Rank</th>
                <th style={styles.th}>Request ID</th>
                <th style={styles.th}>Routing Key</th>
                <th style={styles.th}>Core Banking System (CBS) Response</th>
              </tr>
            </thead>
            <tbody>
              {processedMessages.length === 0 ? (
                <tr><td colSpan={5} style={styles.emptyTableText}>No tracking history recorded inside destination tables yet.</td></tr>
              ) : (
                processedMessages.map((item) => {
                  const conf = getPriorityConfig(item.priority, item.routing_key);
                  return (
                    <tr key={item.id} style={styles.tableBodyRow}>
                      <td style={styles.td}>{item.id}</td>
                      <td style={styles.td}>
                        <span style={{...styles.statusBadge, backgroundColor: conf.bg, color: conf.text}}>{conf.label}</span>
                      </td>
                      <td style={styles.td}><code>{item.request_id}</code></td>
                      <td style={styles.td}><code>{item.routing_key}</code></td>
                      <td style={{...styles.td, color: "#a7f3d0", fontSize: "12px"}}><code>{item.cbs_response || "{}"}</code></td>
                    </tr>
                  );
                })
              )}
            </tbody>
          </table>
        </div>
      </div>

      <div style={{...styles.panel, marginTop: "24px"}}>
        <h3 style={styles.panelTitle}>Engine Event Stream Diagnostics Console Terminal</h3>
        <div style={styles.consoleLogWrapper}>
          {logs.length === 0 ? <div style={{color: "#6b7280", fontStyle: "italic"}}>Booting logs console stream...</div> : logs.map((item) => <div key={item.id} style={{...styles.logEntry, color: item.type === "error" ? "#ef4444" : item.type === "success" ? "#10b981" : "#3b82f6"}}>[{item.time}] <strong>{item.type.toUpperCase()}:</strong> {item.text}</div>)}
        </div>
      </div>

      {activeModalItem && (
        <div style={styles.modalOverlay}>
          <div style={styles.modalContent}>
            <h3 style={{color: "#f87171", margin: "0 0 16px 0"}}>👀 Manually Inspect & Correct DLQ Record</h3>
            <hr style={{borderColor: "#334155", marginBottom: "16px"}} />
            
            <div style={styles.modalDetailsGrid}>
              <div><strong>Record Row:</strong> #{activeModalItem.id}</div>
              <div><strong>Routing Link:</strong> <code>{activeModalItem.routing_key}</code></div>
              <div><strong>Core Request ID:</strong> <code>{activeModalItem.request_id}</code></div>
              <div><strong>Retries:</strong> {activeModalItem.retry_count} / 3</div>
              <div style={{gridColumn: "span 2", color: "#f87171"}}><strong>Failure Context Trace:</strong> <code>{activeModalItem.error_message}</code></div>
            </div>

            <h4 style={{margin: "20px 0 6px 0", fontSize: "14px", color: "#cbd5e1"}}>✏ Modify Account Parameters Object (Correct here):</h4>
            <textarea rows="6" style={styles.modalTextarea} value={editablePayload} onChange={e => setEditablePayload(e.target.value)} />

            <h4 style={{margin: "14px 0 6px 0", fontSize: "14px", color: "#cbd5e1"}}>📋 Operator Action Review Notes:</h4>
            <input type="text" placeholder="Add custom ledger notes regarding adjustment context..." style={styles.inputControl} value={reviewNotes} onChange={e => setReviewNotes(e.target.value)} />

            <div style={styles.modalActionBar}>
              <div style={{display: "flex", gap: "8px"}}>
                <button onClick={handleSavePayloadAndAudit} style={{...styles.btn, backgroundColor: "#2563eb"}}>💾 Save Adjustments</button>
                <button onClick={() => handleReprocessDlq(activeModalItem.id)} style={{...styles.btn, backgroundColor: "#10b981"}}>🔄 Reprocess Now</button>
              </div>
              <button onClick={() => setActiveModalItem(null)} style={{...styles.btn, backgroundColor: "#475569"}}>❌ Close</button>
            </div>
          </div>
        </div>
      )}
    </div>
  );
}

// ==========================================
// 🚀 CHILD RENDER COMPONENT: QUEUE ROW
// ==========================================
function QueueRow({ queue }) {
  const badgeColor = queue.status === "RETRYING" ? "#d97706" : queue.status === "PROCESSING" ? "#10b981" : "#2563eb";
  const priorityConfig = getPriorityConfig(queue.priority, queue.routing_key);

  return (
    <tr style={styles.tableBodyRow}>
      <td style={styles.td}>{queue.id}</td>
      <td style={styles.td}><code>{(queue.request_id || "").substring(0, 12)}...</code></td>
      <td style={styles.td}><code>{queue.routing_key}</code></td>
      <td style={styles.td}>
        <span style={{...styles.statusBadge, backgroundColor: priorityConfig.bg, color: priorityConfig.text}}>
          {priorityConfig.label}
        </span>
      </td>
      <td style={styles.td}><span style={{...styles.statusBadge, backgroundColor: badgeColor}}>{queue.status}</span></td>
      <td style={styles.td}>{queue.retry_count} / 3</td>
    </tr>
  );
}

// DESIGN STYLESHEET PROFILE
const styles = {
  appContainer: {
    backgroundColor: "#0f172a",
    color: "#f8fafc",
    minHeight: "100vh",
    padding: "24px",
    fontFamily: "-apple-system, BlinkMacSystemFont, 'Segoe UI', Roboto, sans-serif"
  },
  header: {
    display: "flex",
    justifyContent: "space-between",
    alignItems: "center",
    flexWrap: "wrap",
    gap: "16px",
    borderBottom: "1px solid #334155",
    paddingBottom: "20px",
    marginBottom: "24px"
  },
  title: { fontSize: "24px", fontWeight: "bold", margin: 0, color: "#f1f5f9" },
  subtitle: { fontSize: "14px", color: "#94a3b8", margin: "4px 0 0 0" },
  controlBox: { display: "flex", gap: "10px", alignItems: "center", flexWrap: "wrap" },
  dropdown: {
    backgroundColor: "#1e293b",
    color: "#f8fafc",
    border: "1px solid #475569",
    borderRadius: "6px",
    padding: "8px 12px",
    cursor: "pointer",
    fontSize: "14px"
  },
  btn: {
    color: "#ffffff",
    border: "none",
    borderRadius: "6px",
    padding: "8px 16px",
    fontWeight: "600",
    cursor: "pointer",
    fontSize: "14px",
    transition: "all 0.2s"
  },
  kpiGrid: {
    display: "grid",
    gridTemplateColumns: "repeat(auto-fit, minmax(220px, 1fr))",
    gap: "16px",
    marginBottom: "24px"
  },
  kpiCard: {
    backgroundColor: "#1e293b",
    borderRadius: "8px",
    padding: "20px",
    border: "1px solid #334155"
  },
  kpiLabel: { fontSize: "13px", textTransform: "uppercase", color: "#94a3b8", fontWeight: "600" },
  kpiVal: { fontSize: "32px", fontWeight: "bold", marginTop: "8px" },
  twoColumnGrid: {
    display: "grid",
    gridTemplateColumns: "repeat(auto-fit, minmax(450px, 1fr))",
    gap: "24px",
    marginBottom: "24px"
  },
  panel: {
    backgroundColor: "#1e293b",
    border: "1px solid #334155",
    borderRadius: "8px",
    padding: "20px"
  },
  panelTitle: { fontSize: "16px", fontWeight: "600", margin: "0 0 16px 0", color: "#cbd5e1" },
  formLayout: { display: "flex", flexDirection: "column", gap: "12px" },
  labelField: { display: "flex", flexDirection: "column", fontSize: "13px", color: "#94a3b8", gap: "6px" },
  inputControl: {
    backgroundColor: "#0f172a",
    border: "1px solid #475569",
    borderRadius: "6px",
    padding: "10px",
    color: "#f8fafc",
    fontSize: "14px",
    width: "100%",
    boxSizing: "border-box"
  },
  chartWrapper: {
    height: "170px",
    backgroundColor: "#0f172a",
    borderRadius: "6px",
    border: "1px solid #334155",
    display: "flex",
    alignItems: "center",
    justifyContent: "center",
    padding: "16px"
  },
  barGraphLayout: { display: "flex", width: "100%", height: "100%", alignItems: "end", gap: "6px" },
  graphColumnContainer: { flex: 1, display: "flex", flexDirection: "column", alignItems: "center", height: "100%", justifyContent: "end" },
  graphBarSegment: { width: "100%", borderRadius: "3px 3px 0 0", transition: "height 0.3s ease" },
  barIndexSubtext: { fontSize: "9px", color: "#6b7280", marginTop: "4px" },
  tableOverflowBox: { overflowX: "auto", maxHeight: "250px" },
  tableElement: { width: "100%", borderCollapse: "collapse", fontSize: "14px", textAlign: "left" },
  tableHeaderRow: { borderBottom: "2px solid #334155", color: "#94a3b8" },
  th: { padding: "10px", fontWeight: "500", fontSize: "13px" },
  tableBodyRow: { borderBottom: "1px solid #334155", transition: "all 0.15s ease" },
  td: { padding: "12px 10px", verticalAlign: "middle" },
  emptyTableText: { padding: "24px 0", textAlign: "center", color: "#6b7280", fontStyle: "italic" },
  statusBadge: { padding: "2px 8px", borderRadius: "12px", fontSize: "11px", fontWeight: "bold", color: "#fff" },
  reprocessBtn: {
    backgroundColor: "#2563eb",
    border: "none",
    color: "#fff",
    padding: "6px 10px",
    borderRadius: "4px",
    fontSize: "12px",
    cursor: "pointer",
    fontWeight: "bold"
  },
  consoleLogWrapper: {
    backgroundColor: "#0f172a",
    fontFamily: "Courier, monospace",
    fontSize: "13px",
    padding: "14px",
    borderRadius: "6px",
    height: "150px",
    overflowY: "auto",
    border: "1px solid #334155",
    lineHeight: "1.5"
  },
  logEntry: { marginBottom: "4px", borderBottom: "1px dashed #1e293b", paddingBottom: "2px" },
  modalOverlay: {
    position: "fixed",
    top: 0,
    left: 0,
    width: "100vw",
    height: "100vh",
    backgroundColor: "rgba(15, 23, 42, 0.85)",
    display: "flex",
    justifyContent: "center",
    alignItems: "center",
    zIndex: 9999,
    padding: "20px",
    boxSizing: "border-box"
  },
  modalContent: {
    backgroundColor: "#1e293b",
    border: "1px solid #475569",
    borderRadius: "8px",
    padding: "24px",
    width: "100%",
    maxWidth: "650px",
    maxHeight: "90vh",
    overflowY: "auto",
    boxShadow: "0 20px 25px -5px rgba(0, 0, 0, 0.5)"
  },
  modalDetailsGrid: {
    display: "grid",
    gridTemplateColumns: "1fr 1fr",
    gap: "12px",
    fontSize: "13px",
    backgroundColor: "#0f172a",
    padding: "14px",
    borderRadius: "6px",
    border: "1px solid #334155"
  },
  modalTextarea: {
    width: "100%",
    backgroundColor: "#0f172a",
    color: "#38bdf8",
    fontFamily: "Courier, monospace",
    border: "1px solid #475569",
    borderRadius: "6px",
    padding: "12px",
    boxSizing: "border-box",
    fontSize: "13px",
    resize: "vertical"
  },
  modalActionBar: {
    display: "flex",
    justifyContent: "space-between",
    alignItems: "center",
    marginTop: "24px"
  }
};