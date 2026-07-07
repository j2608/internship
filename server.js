const express = require("express");
const sql = require("mssql");
const axios = require("axios");
const CircuitBreaker = require("opossum");
const Bottleneck = require("bottleneck");
const crypto = require("crypto");
const { XMLParser } = require("fast-xml-parser");
const { create } = require("xmlbuilder2");
const app = express();

// ==========================================
// 🛠️ CORS & PARSER CONFIGURATION MATRIX
// ==========================================
app.use((req, res, next) => {
    res.setHeader("Access-Control-Allow-Origin", "http://localhost:3000");
    res.setHeader("Access-Control-Allow-Methods", "GET, POST, PUT, DELETE, OPTIONS");
    res.setHeader("Access-Control-Allow-Headers", "Content-Type, Authorization, X-Request-ID, X-Target-System, X-Routing-Key");
    if (req.method === "OPTIONS") return res.sendStatus(200);
    next();
});

app.use(express.json());

// 🌐 Universal Parser: Accept multiple non-JSON formats as raw text
// NOTE: this list previously omitted "text/plain" and
// "application/x-www-form-urlencoded" — exactly the two Content-Types the
// dashboard's "Plain Text" and "Form URL-Encoded" raw-sender presets emit.
// Without a matching parser, req.body was left completely undefined for
// those two formats, and reading req.body.request_id below crashed the
// process. Both are now included explicitly.
app.use(express.text({
    type: [
        "application/xml",
        "text/xml",
        "text/csv",
        "application/iso8583",
        "text/plain",
        "application/x-www-form-urlencoded"
    ]
}));

// 🛟 SAFETY NET: the "Any-Format Raw Message Sender" panel lets a user type
// literally any Content-Type header. No fixed list above can anticipate
// every one of them. This catch-all runs last and only fires if nothing
// else has already consumed the body (body-parser internally skips parsers
// once req._body has been set), guaranteeing req.body is never undefined —
// worst case it's an empty string / raw text — no matter what Content-Type
// arrives.
app.use(express.text({ type: () => true }));

const xmlParser = new XMLParser({
    ignoreAttributes: false
});

// ==========================================
// 🗄️ DATABASE CONNECTION POOL
// ==========================================
const config = {
    user: "sa",
    password: "Ananya123",
    server: "localhost",
    database: "MiddlewareDB",
    options: { encrypt: false, trustServerCertificate: true }
};

let pool;
let isManualProcessing = false;

// ==========================================
// 🕹️ WORKFLOW ORCHESTRATION ENGINE STATE
// ==========================================
// Global pipeline control (Start/Stop). When PAUSED, workers stop claiming new
// messages and any message that is about to enter the Circuit Breaker / ISO /
// CBS leg of the pipeline is checkpointed and handed back to the queue instead
// of being executed. On RESUME, processing continues from the checkpointed
// workflow_stage rather than restarting the transaction from scratch.
let engineState = "RUNNING"; // RUNNING | PAUSED

async function loadEngineState() {
    try {
        const result = await pool.request().query(`SELECT status FROM engine_control WHERE id = 1`);
        if (result.recordset[0] && result.recordset[0].status) {
            engineState = result.recordset[0].status;
            console.log(`🕹️ [Engine] Restored orchestration state: ${engineState}`);
        }
    } catch (e) { /* table may not exist yet on first boot; default stays RUNNING */ }
}

async function setEngineState(newState) {
    engineState = newState;
    try {
        await pool.request().input("status", sql.VarChar, newState).query(`
            IF EXISTS (SELECT 1 FROM engine_control WHERE id = 1)
                UPDATE engine_control SET status = @status, updated_at = GETDATE() WHERE id = 1;
            ELSE
                INSERT INTO engine_control (id, status, updated_at) VALUES (1, @status, GETDATE());
        `);
    } catch (e) { console.error("❌ [Engine] Failed to persist engine state:", e.message); }
}

async function connectDB() {
    try {
        pool = await sql.connect(config);
        console.log("✅ Connected to SQL Server Production Pool");
        await ensureSchemaLedger();
        await loadEngineState();
    } catch (err) {
        console.error("❌ Database Initialization Error:", err.message);
        process.exit(1);
    }
}

async function ensureSchemaLedger() {
    try {
        await pool.request().query(`
            IF NOT EXISTS (SELECT * FROM sys.columns WHERE object_id = OBJECT_ID('messages') AND name = 'account_number')
                ALTER TABLE messages ADD account_number VARCHAR(100) NULL;
            IF NOT EXISTS (SELECT * FROM sys.columns WHERE object_id = OBJECT_ID('messages') AND name = 'account_sequence_id')
                ALTER TABLE messages ADD account_sequence_id INT NULL;
            IF NOT EXISTS (SELECT * FROM sys.columns WHERE object_id = OBJECT_ID('messages') AND name = 'locked_by')
                ALTER TABLE messages ADD locked_by VARCHAR(100) NULL;
            IF NOT EXISTS (SELECT * FROM sys.columns WHERE object_id = OBJECT_ID('messages') AND name = 'updated_at')
                ALTER TABLE messages ADD updated_at DATETIME NULL;
            IF NOT EXISTS (SELECT * FROM sys.columns WHERE object_id = OBJECT_ID('messages') AND name = 'expires_at')
                ALTER TABLE messages ADD expires_at DATETIME NULL;
            IF NOT EXISTS (SELECT * FROM sys.columns WHERE object_id = OBJECT_ID('messages') AND name = 'target_system')
                ALTER TABLE messages ADD target_system VARCHAR(50) NOT NULL CONSTRAINT DF_messages_target_system DEFAULT 'cbs';
            IF NOT EXISTS (SELECT * FROM sys.columns WHERE object_id = OBJECT_ID('messages') AND name = 'workflow_stage')
                ALTER TABLE messages ADD workflow_stage VARCHAR(50) NULL;

            IF NOT EXISTS (SELECT * FROM sys.objects WHERE object_id = OBJECT_ID('dead_letter_messages') AND type = 'U')
            BEGIN
                CREATE TABLE dead_letter_messages (
                    id INT IDENTITY(1,1) PRIMARY KEY,
                    original_message_id INT NULL,
                    request_id VARCHAR(255) NOT NULL,
                    routing_key VARCHAR(100) NULL,
                    payload NVARCHAR(MAX) NULL,
                    correlation_id VARCHAR(100) NULL,
                    error_message NVARCHAR(MAX) NULL,
                    retry_count INT DEFAULT 0,
                    failed_at DATETIME DEFAULT GETDATE()
                );
            END
            IF NOT EXISTS (SELECT * FROM sys.columns WHERE object_id = OBJECT_ID('dead_letter_messages') AND name = 'target_system')
                ALTER TABLE dead_letter_messages ADD target_system VARCHAR(50) NULL;

            IF NOT EXISTS (SELECT * FROM sys.objects WHERE object_id = OBJECT_ID('processed_messages') AND type = 'U')
            BEGIN
                CREATE TABLE processed_messages (
                    id INT IDENTITY(1,1) PRIMARY KEY,
                    original_message_id INT NULL,
                    request_id VARCHAR(255) NOT NULL,
                    routing_key VARCHAR(100) NULL,
                    payload NVARCHAR(MAX) NULL,
                    correlation_id VARCHAR(100) NULL,
                    cbs_response NVARCHAR(MAX) NULL,
                    processed_at DATETIME DEFAULT GETDATE()
                );
            END
            IF NOT EXISTS (SELECT * FROM sys.columns WHERE object_id = OBJECT_ID('processed_messages') AND name = 'reconciled_at')
                ALTER TABLE processed_messages ADD reconciled_at DATETIME NULL;
            IF NOT EXISTS (SELECT * FROM sys.columns WHERE object_id = OBJECT_ID('processed_messages') AND name = 'target_system')
                ALTER TABLE processed_messages ADD target_system VARCHAR(50) NULL;

            IF NOT EXISTS (SELECT * FROM sys.objects WHERE object_id = OBJECT_ID('reconciliation_mismatches') AND type = 'U')
            BEGIN
                CREATE TABLE reconciliation_mismatches (
                    id INT IDENTITY(1,1) PRIMARY KEY,
                    request_id VARCHAR(255) NULL,
                    mismatch_type VARCHAR(50) NULL,
                    middleware_amount DECIMAL(18,2) NULL,
                    cbs_amount DECIMAL(18,2) NULL,
                    details NVARCHAR(MAX) NULL,
                    detected_at DATETIME DEFAULT GETDATE(),
                    resolved BIT DEFAULT 0
                );
            END
            IF NOT EXISTS (SELECT * FROM sys.indexes WHERE name = 'UQ_messages_request_id' AND object_id = OBJECT_ID('messages'))
                CREATE UNIQUE INDEX UQ_messages_request_id ON messages(request_id);

            IF NOT EXISTS (SELECT * FROM sys.objects WHERE object_id = OBJECT_ID('engine_control') AND type = 'U')
            BEGIN
                CREATE TABLE engine_control (
                    id INT PRIMARY KEY,
                    status VARCHAR(20) NOT NULL DEFAULT 'RUNNING',
                    updated_at DATETIME DEFAULT GETDATE()
                );
                INSERT INTO engine_control (id, status, updated_at) VALUES (1, 'RUNNING', GETDATE());
            END

            IF NOT EXISTS (SELECT * FROM sys.objects WHERE object_id = OBJECT_ID('workflow_execution') AND type = 'U')
            BEGIN
                CREATE TABLE workflow_execution (
                    id INT IDENTITY(1,1) PRIMARY KEY,
                    request_id VARCHAR(255) NOT NULL,
                    current_stage VARCHAR(50) NULL,
                    status VARCHAR(20) NOT NULL DEFAULT 'RUNNING',
                    started_at DATETIME DEFAULT GETDATE(),
                    paused_at DATETIME NULL,
                    resumed_at DATETIME NULL,
                    completed_at DATETIME NULL
                );
                CREATE INDEX IX_workflow_execution_request_id ON workflow_execution(request_id);
            END
        `);
    } catch (err) { console.error("❌ Schema Compilation Exception:", err.message); }
}

function safeParse(data) {
    try { return typeof data === "string" ? JSON.parse(data) : data; } catch { return null; }
}

// ==========================================
// 🧾 WORKFLOW EXECUTION LEDGER (workflow_execution table)
// ==========================================
// Purely additive tracking layer — records the lifecycle of every request_id
// (started / stage changes / paused / resumed / completed / failed) into the
// workflow_execution table. Never throws into the caller; logs and swallows.

async function startWorkflowExecution(requestId, stage) {
    if (!pool) return;
    try {
        await pool.request()
            .input("request_id", sql.VarChar, requestId)
            .input("stage", sql.VarChar, stage || "RECEIVED")
            .query(`INSERT INTO workflow_execution (request_id, current_stage, status, started_at) VALUES (@request_id, @stage, 'RUNNING', GETDATE());`);
    } catch (e) { console.error("❌ [WorkflowExecution] start failed:", e.message); }
}

async function updateWorkflowStage(requestId, stage) {
    if (!pool) return;
    try {
        await pool.request()
            .input("request_id", sql.VarChar, requestId)
            .input("stage", sql.VarChar, stage)
            .query(`
                UPDATE workflow_execution SET current_stage = @stage
                WHERE id = (SELECT TOP (1) id FROM workflow_execution WHERE request_id = @request_id AND status IN ('RUNNING','PAUSED') ORDER BY id DESC);
            `);
    } catch (e) { console.error("❌ [WorkflowExecution] stage update failed:", e.message); }
}

async function pauseWorkflowExecution(requestId) {
    if (!pool) return;
    try {
        await pool.request()
            .input("request_id", sql.VarChar, requestId)
            .query(`
                UPDATE workflow_execution SET status = 'PAUSED', paused_at = GETDATE()
                WHERE id = (SELECT TOP (1) id FROM workflow_execution WHERE request_id = @request_id AND status = 'RUNNING' ORDER BY id DESC);
            `);
    } catch (e) { console.error("❌ [WorkflowExecution] pause (single) failed:", e.message); }
}

async function pauseAllRunningWorkflowExecutions() {
    if (!pool) return;
    try {
        await pool.request().query(`UPDATE workflow_execution SET status = 'PAUSED', paused_at = GETDATE() WHERE status = 'RUNNING';`);
    } catch (e) { console.error("❌ [WorkflowExecution] bulk pause failed:", e.message); }
}

async function resumeAllPausedWorkflowExecutions() {
    if (!pool) return;
    try {
        await pool.request().query(`UPDATE workflow_execution SET status = 'RUNNING', resumed_at = GETDATE() WHERE status = 'PAUSED';`);
    } catch (e) { console.error("❌ [WorkflowExecution] bulk resume failed:", e.message); }
}

async function completeWorkflowExecution(requestId) {
    if (!pool) return;
    try {
        await pool.request()
            .input("request_id", sql.VarChar, requestId)
            .query(`
                UPDATE workflow_execution SET status = 'COMPLETED', current_stage = 'COMPLETED', completed_at = GETDATE()
                WHERE id = (SELECT TOP (1) id FROM workflow_execution WHERE request_id = @request_id AND status IN ('RUNNING','PAUSED') ORDER BY id DESC);
            `);
    } catch (e) { console.error("❌ [WorkflowExecution] complete failed:", e.message); }
}

async function failWorkflowExecution(requestId, stage) {
    if (!pool) return;
    try {
        await pool.request()
            .input("request_id", sql.VarChar, requestId)
            .input("stage", sql.VarChar, stage || "FAILED")
            .query(`
                UPDATE workflow_execution SET status = 'FAILED', current_stage = @stage, completed_at = GETDATE()
                WHERE id = (SELECT TOP (1) id FROM workflow_execution WHERE request_id = @request_id AND status IN ('RUNNING','PAUSED') ORDER BY id DESC);
            `);
    } catch (e) { console.error("❌ [WorkflowExecution] fail failed:", e.message); }
}

// ==========================================
// 🏛️ ESB DOWNSTREAM SYSTEM CATALOG
// ==========================================
const GOV_SYSTEMS_BASE_URL = "http://localhost:4100";
const GOV_SYSTEMS = {
    "pfms-pao": { name: "PFMS PAO", supportsInterbank: true, supportsNeft: true },
    "nefms-pmkisan": { name: "NeFMS & PM Kisan", supportsInterbank: true, supportsNeft: false },
    "pfms-2": { name: "PFMS 2.0", supportsInterbank: true, supportsNeft: false },
    "cgps": { name: "CGPS", supportsInterbank: true, supportsNeft: true },
    "sbm": { name: "SBM", supportsInterbank: true, supportsNeft: false },
    "pics": { name: "PICS", supportsInterbank: true, supportsNeft: false },
    "sbms": { name: "SBMS", supportsInterbank: true, supportsNeft: true }
};
const VALID_TARGET_SYSTEMS = new Set(["cbs", ...Object.keys(GOV_SYSTEMS)]);
function isGovTarget(targetSystem) {
    return !!targetSystem && targetSystem !== "cbs" && Object.prototype.hasOwnProperty.call(GOV_SYSTEMS, targetSystem);
}

// ==========================================
// 🌐 UNIVERSAL TRANSLATION ENGINE (INBOUND & OUTBOUND)
// ==========================================
function transformIncoming(sourceSystem, rawPayload, contentType = "application/json") {
    const ct = contentType.toLowerCase();

    // 1. XML Integration
    if (ct.includes("xml")) {
        const xml = xmlParser.parse(rawPayload);
        const req = xml.PFMSPaymentRequest || xml.Request || xml;
        return {
            request_id: req.RequestId || crypto.randomUUID(),
            from: "PFMS_GOV_ACCOUNT",
            to: req.Beneficiary?.AccountNumber || req.ToAccount || "UNKNOWN",
            amount: Number(req.Payment?.Amount || req.Amount || 0),
            transaction_type: req.Payment?.TransactionType || req.TransactionType || "INTERBANK",
            source_system: sourceSystem || "xml-system"
        };
    }

    // 2. CSV Integration (Format: RequestId,From,To,Amount)
    if (ct.includes("csv")) {
        const rows = rawPayload.trim().split('\n');
        const data = rows[0].split(',');
        return {
            request_id: data[0] || crypto.randomUUID(),
            from: data[1] || "UNKNOWN",
            to: data[2] || "UNKNOWN",
            amount: Number(data[3] || 0),
            transaction_type: "BATCH",
            source_system: sourceSystem || "csv-system"
        };
    }

    // 3. ISO-8583 (Mock Format parsing for cards)
    if (ct.includes("iso8583")) {
        return {
            request_id: "ISO-" + crypto.randomUUID().substring(0,6),
            from: "ISO_CARD_ACC",
            to: "MERCHANT_ACC",
            amount: 100.00,
            transaction_type: "POS",
            source_system: sourceSystem || "iso-network"
        };
    }

    // 4. Form URL-Encoded (Format: request_id=...&routing_key=...&from=...&to=...&amount=...)
    // Matches the dashboard's "Form URL-Encoded" raw-sender preset.
    if (ct.includes("x-www-form-urlencoded")) {
        const params = new URLSearchParams(typeof rawPayload === "string" ? rawPayload : "");
        return {
            request_id: params.get("request_id") || crypto.randomUUID(),
            from: params.get("from") || "UNKNOWN",
            to: params.get("to") || "UNKNOWN",
            amount: Number(params.get("amount") || 0),
            transaction_type: "FORM",
            source_system: sourceSystem || "form-system"
        };
    }

    // 5. Plain Text pipe-delimited (Format: FROM:x|TO:y|AMOUNT:z|ROUTING:key)
    // Matches the dashboard's "Plain Text" raw-sender preset.
    if (ct.includes("text/plain")) {
        const fields = {};
        String(rawPayload || "").split("|").forEach((part) => {
            const [key, ...rest] = part.split(":");
            if (key) fields[key.trim().toUpperCase()] = rest.join(":").trim();
        });
        return {
            request_id: fields.REQUEST_ID || crypto.randomUUID(),
            from: fields.FROM || "UNKNOWN",
            to: fields.TO || "UNKNOWN",
            amount: Number(fields.AMOUNT || 0),
            transaction_type: "PLAINTEXT",
            source_system: sourceSystem || "text-system"
        };
    }

    // 6. JSON / Default Mapping
    const parsed = typeof rawPayload === "string" ? JSON.parse(rawPayload) : rawPayload;
    if (sourceSystem === "nefms-pmkisan") {
        return { request_id: parsed.request_id, from: "NEFMS", to: parsed.workerAccount, amount: parsed.amountToCredit, transaction_type: "INTERBANK", source_system: sourceSystem };
    }
    return parsed;
}

function transformOutgoing(system, cbsResponse, contentType = "application/json") {
    const ct = contentType.toLowerCase();

    // 1. XML Response Build
    if (ct.includes("xml")) {
        return create({version:"1.0"})
            .ele("Response")
            .ele("TransactionId").txt(cbsResponse.txn_id || "TXN_UNKNOWN").up()
            .ele("Status").txt(cbsResponse.status || "COMPLETED").up()
            .end({prettyPrint:true});
    }

    // 2. CSV Response Build
    if (ct.includes("csv")) {
        return `txn_id,status\n${cbsResponse.txn_id || "TXN_UNKNOWN"},${cbsResponse.status || "COMPLETED"}`;
    }

    // 3. ISO-8583 Response Build
    if (ct.includes("iso8583")) {
        return `[ISO-8583-RESPONSE: ID=${cbsResponse.txn_id} | STATUS=${cbsResponse.status}]`;
    }

    // 4. JSON / Default
    return cbsResponse;
}

// ==========================================
// 🏦 ISO 20022 ADAPTER (SIMULATION LOGGING)
// ==========================================
function formatToISO20022(payload, requestId) {
    const amount = Number(payload.amount || 0).toFixed(2);
    const timestamp = new Date().toISOString();
    return `<?xml version="1.0" encoding="UTF-8"?>
<Document xmlns="urn:iso:std:iso:20022:tech:xsd:pain.001.001.09">
  <CstmrCdtTrfInitn>
    <GrpHdr><MsgId>${requestId}</MsgId><CreDtTm>${timestamp}</CreDtTm><NbOfTxs>1</NbOfTxs></GrpHdr>
    <PmtInf><PmtInfId>${requestId}</PmtInfId><PmtMtd>TRF</PmtMtd><Dbtr><Id>${payload.from}</Id></Dbtr>
      <CdtTrfTxInf><Amt><InstdAmt Ccy="INR">${amount}</InstdAmt></Amt><Cdtr><Id>${payload.to}</Id></Cdtr></CdtTrfTxInf>
    </PmtInf>
  </CstmrCdtTrfInitn>
</Document>`;
}

// ==========================================
// 🔌 CIRCUIT BREAKERS & PROBERS (CBS + GOV)
// ==========================================
async function callCoreBankingSystemTransferApi(params) {
    const { payload, requestId } = params;
    console.log(`🏦 [ISO Adapter] JSON → ISO Formatter → CBS | Request ID: ${requestId}\n${formatToISO20022(payload, requestId)}`);
    return await axios.post("http://localhost:4000/transfer", payload, { timeout: 4000, headers: { "X-Request-ID": requestId } });
}

const cbsCircuitBreaker = new CircuitBreaker(callCoreBankingSystemTransferApi, {
    timeout: 5000, errorThresholdPercentage: 50, resetTimeout: 99999999, volumeThreshold: 2,
    rollingCountTimeout: 30000, rollingCountBuckets: 10,
    errorFilter: (err) => err.response && err.response.status === 422
});

let currentBreakerState = "CLOSED";
let halfOpenProbeInFlight = false;

cbsCircuitBreaker.on("open", () => { currentBreakerState = "OPEN"; console.log("🚨 [CBS BREAKER] >>> OPEN <<<"); });
cbsCircuitBreaker.on("close", () => { currentBreakerState = "CLOSED"; console.log("🟢 [CBS BREAKER] >>> CLOSED <<<"); });
cbsCircuitBreaker.on("halfOpen", () => { currentBreakerState = "HALF-OPEN"; console.log("⚠️ [CBS BREAKER] >>> HALF-OPEN <<<"); });

async function callGovSystemTransferApi(params) {
    const { targetSystem, payload, requestId, transactionType } = params;
    console.log(`🏛️ [ISO Adapter] JSON → ISO Formatter → ${targetSystem} | Request ID: ${requestId}\n${formatToISO20022(payload, requestId)}`);
    return await axios.post(`${GOV_SYSTEMS_BASE_URL}/${targetSystem}/transfer`, payload, {
        timeout: 4000, headers: { "X-Request-ID": requestId, "X-Transaction-Type": (transactionType || "INTERBANK").toString().toUpperCase() }
    });
}

const govCircuitBreaker = new CircuitBreaker(callGovSystemTransferApi, {
    timeout: 5000, errorThresholdPercentage: 50, resetTimeout: 99999999, volumeThreshold: 2,
    rollingCountTimeout: 30000, rollingCountBuckets: 10,
    errorFilter: (err) => err.response && err.response.status === 422
});

let govBreakerState = "CLOSED";
let govHalfOpenProbeInFlight = false;

govCircuitBreaker.on("open", () => { govBreakerState = "OPEN"; console.log("🚨 [GOV BREAKER] >>> OPEN <<<"); });
govCircuitBreaker.on("close", () => { govBreakerState = "CLOSED"; console.log("🟢 [GOV BREAKER] >>> CLOSED <<<"); });
govCircuitBreaker.on("halfOpen", () => { govBreakerState = "HALF-OPEN"; console.log("⚠️ [GOV BREAKER] >>> HALF-OPEN <<<"); });

async function fireTargetSystem(targetSystem, params) {
    if (targetSystem === "cbs" || !targetSystem) return cbsCircuitBreaker.fire(params);
    if (!isGovTarget(targetSystem)) throw new Error(`Unroutable target_system: ${targetSystem}`);
    return govCircuitBreaker.fire({ ...params, targetSystem });
}

// --- Probers ---
setInterval(async () => {
    try {
        await axios.get("http://localhost:4000/accounts", { timeout: 1000 });
        if (currentBreakerState === "OPEN") {
            console.log("🏥 [Prober 1.5s] CBS reachable again — moving to HALF-OPEN.");
            currentBreakerState = "HALF-OPEN";
        }
    } catch (e) {
        if (currentBreakerState !== "OPEN") {
            console.log("🚨 [Prober 1.5s] CBS Server verified OFFLINE. Forcing circuit breaker OPEN.");
            cbsCircuitBreaker.open();
            currentBreakerState = "OPEN";
            halfOpenProbeInFlight = false;
        }
    }
}, 1500);

function armGovHealthProber() {
    setInterval(async () => {
        try {
            await axios.get(`${GOV_SYSTEMS_BASE_URL}/systems`, { timeout: 1000 });
            if (govBreakerState === "OPEN") {
                console.log("🏥 [Gov Prober 1.5s] Gov-systems service reachable again — moving to HALF-OPEN.");
                govBreakerState = "HALF-OPEN";
            }
        } catch (e) {
            if (govBreakerState !== "OPEN") {
                console.log("🚨 [Gov Prober 1.5s] Gov-systems verified OFFLINE. Forcing gov circuit breaker OPEN.");
                govCircuitBreaker.open();
                govBreakerState = "OPEN";
                govHalfOpenProbeInFlight = false;
            }
        }
    }, 1500);
}

// --- Half Open Probes (With Poison Pill Protection) ---
async function runHalfOpenProbe() {
    if (!pool || currentBreakerState !== "HALF-OPEN" || halfOpenProbeInFlight) return;
    if (engineState === "PAUSED") return; // 🕹️ orchestration gate
    halfOpenProbeInFlight = true;
    let claimed;

    try {
        const claimResult = await pool.request().query(`
            WITH ProbeCandidate AS (SELECT TOP (1) id FROM messages WITH (UPDLOCK, ROWLOCK, READPAST) WHERE status IN ('PENDING', 'RETRYING') AND target_system = 'cbs' ORDER BY priority DESC, created_at ASC)
            UPDATE messages SET status = 'PROCESSING', updated_at = GETDATE(), locked_by = 'HALF-OPEN-PROBE' OUTPUT inserted.* WHERE id IN (SELECT id FROM ProbeCandidate);
        `);
        claimed = claimResult.recordset[0];
    } catch (claimErr) { halfOpenProbeInFlight = false; return; }

    if (!claimed) { halfOpenProbeInFlight = false; return; }

    const data = safeParse(claimed.payload);

    // 🚀 POISON PILL CATCHER
    // FIX: this block previously referenced undefined variables `workerName`,
    // `msg`, and `targetSystem`, and checked `data.fromAccount`/`data.toAccount`
    // instead of `data.from`/`data.to` (mismatched with the rest of the
    // codebase's canonical payload shape). That caused a ReferenceError the
    // moment a malformed payload hit this half-open CBS probe path, which
    // silently crashed the probe (caught by the outer try/catch further down
    // only if it happened to be inside one — here it wasn't, so it would
    // throw uncaught inside the async interval callback). It also never
    // reset `halfOpenProbeInFlight` back to false on this path, permanently
    // wedging the probe after the first poison pill. Fixed below to use the
    // in-scope `claimed`/`data` variables, the correct field names, and to
    // properly reset the in-flight flag before returning.
    if (!data || !data.from || !data.to || !data.amount) {
        console.log(`☠️ [Half-Open Probe] POISON PILL DETECTED: Invalid payload for Request ID ${claimed.request_id}. Routing to DLQ.`);
        try {
            await pool.request()
                .input("original_id", sql.Int, claimed.id)
                .input("request_id", sql.VarChar, claimed.request_id)
                .input("payload", sql.NVarChar, claimed.payload || "{}")
                .input("error", sql.NVarChar, "Structural Error: Missing 'from', 'to', or 'amount'.")
                .input("target_system", sql.VarChar, "cbs")
                .query(`SET XACT_ABORT ON; BEGIN TRANSACTION; INSERT INTO dead_letter_messages (original_message_id, request_id, payload, error_message, target_system) VALUES (@original_id, @request_id, @payload, @error, @target_system); DELETE FROM messages WHERE id=@original_id; COMMIT TRANSACTION;`);
        } catch (dlqErr) {}
        await failWorkflowExecution(claimed.request_id, "POISON_PILL_DLQ");
        halfOpenProbeInFlight = false;
        return;
    }

    try {
        const response = await callCoreBankingSystemTransferApi({ payload: { from: String(data.from), to: String(data.to), amount: Number(data.amount) }, requestId: claimed.request_id });
        await pool.request()
            .input("original_id", claimed.id).input("request_id", claimed.request_id).input("payload", JSON.stringify(data)).input("cbs_response", JSON.stringify(response.data)).input("target_system", "cbs")
            .query(`BEGIN TRANSACTION; INSERT INTO processed_messages (original_message_id, request_id, payload, cbs_response, target_system) VALUES (@original_id, @request_id, @payload, @cbs_response, @target_system); DELETE FROM messages WHERE id=@original_id; COMMIT TRANSACTION;`);
        console.log(`✅ [Half-Open Probe] CBS confirmed healthy. Closing circuit breaker.`);
        await completeWorkflowExecution(claimed.request_id);
        cbsCircuitBreaker.close();
        currentBreakerState = "CLOSED";
        halfOpenProbeInFlight = false;
    } catch (probeErr) {
        await pool.request().input("id", sql.Int, claimed.id).query(`UPDATE messages SET status='PENDING', updated_at=GETDATE(), locked_by=NULL WHERE id=@id`);
        cbsCircuitBreaker.open();
        currentBreakerState = "OPEN";
        halfOpenProbeInFlight = false;
    }
}

async function runGovHalfOpenProbe() {
    if (!pool || govBreakerState !== "HALF-OPEN" || govHalfOpenProbeInFlight) return;
    if (engineState === "PAUSED") return; // 🕹️ orchestration gate
    govHalfOpenProbeInFlight = true;
    let claimed;

    try {
        const claimResult = await pool.request().query(`
            WITH ProbeCandidate AS (SELECT TOP (1) id FROM messages WITH (UPDLOCK, ROWLOCK, READPAST) WHERE status IN ('PENDING', 'RETRYING') AND target_system <> 'cbs' ORDER BY priority DESC, created_at ASC)
            UPDATE messages SET status = 'PROCESSING', updated_at = GETDATE(), locked_by = 'GOV-HALF-OPEN-PROBE' OUTPUT inserted.* WHERE id IN (SELECT id FROM ProbeCandidate);
        `);
        claimed = claimResult.recordset[0];
    } catch (claimErr) { govHalfOpenProbeInFlight = false; return; }

    if (!claimed) { govHalfOpenProbeInFlight = false; return; }

    const data = safeParse(claimed.payload);

    // ☠️ POISON PILL CATCHER
    if (!data || !data.from || !data.to || !data.amount) {
        console.log(`☠️ [Gov Half-Open Probe] POISON PILL DETECTED: Request ID ${claimed.request_id}. Routing to DLQ.`);
        await pool.request()
            .input("original_id", sql.Int, claimed.id).input("request_id", sql.VarChar, claimed.request_id).input("payload", sql.NVarChar, claimed.payload || "{}")
            .input("error", sql.NVarChar, "Structural Error: Missing 'from', 'to', or 'amount'.").input("target_system", sql.VarChar, claimed.target_system)
            .query(`BEGIN TRANSACTION; INSERT INTO dead_letter_messages (original_message_id, request_id, payload, error_message, target_system) VALUES (@original_id, @request_id, @payload, @error, @target_system); DELETE FROM messages WHERE id=@original_id; COMMIT TRANSACTION;`);
        await failWorkflowExecution(claimed.request_id, "POISON_PILL_DLQ");
        govHalfOpenProbeInFlight = false;
        return;
    }

    try {
        const response = await callGovSystemTransferApi({ targetSystem: claimed.target_system, payload: { from: String(data.from), to: String(data.to), amount: Number(data.amount) }, requestId: claimed.request_id });
        await pool.request()
            .input("original_id", claimed.id).input("request_id", claimed.request_id).input("payload", JSON.stringify(data)).input("cbs_response", JSON.stringify(response.data)).input("target_system", claimed.target_system)
            .query(`BEGIN TRANSACTION; INSERT INTO processed_messages (original_message_id, request_id, payload, cbs_response, target_system) VALUES (@original_id, @request_id, @payload, @cbs_response, @target_system); DELETE FROM messages WHERE id=@original_id; COMMIT TRANSACTION;`);
        console.log(`✅ [Gov Half-Open Probe] ${claimed.target_system} confirmed healthy. Closing gov circuit breaker.`);
        await completeWorkflowExecution(claimed.request_id);
        govCircuitBreaker.close();
        govBreakerState = "CLOSED";
        govHalfOpenProbeInFlight = false;
    } catch (probeErr) {
        await pool.request().input("id", sql.Int, claimed.id).query(`UPDATE messages SET status='PENDING', updated_at=GETDATE(), locked_by=NULL WHERE id=@id`);
        govCircuitBreaker.open();
        govBreakerState = "OPEN";
        govHalfOpenProbeInFlight = false;
    }
}

const limiter = new Bottleneck({ maxConcurrent: 5, minTime: 50 });

// ==========================================
// 💓 WATCHDOGS (HEARTBEAT & TTL)
// ==========================================
const HEARTBEAT_INTERVAL_MS = 2000;
const HEARTBEAT_STALE_SECONDS = 10;
const EXPIRY_WATCHDOG_INTERVAL_MS = 5000;

async function reapStaleWorkerMessages() {
    if (!pool) return;
    try {
        const result = await pool.request().input("stale", sql.Int, HEARTBEAT_STALE_SECONDS).query(`
            UPDATE messages SET status = 'RETRYING', locked_by = NULL, updated_at = GETDATE()
            OUTPUT inserted.id, inserted.request_id, deleted.locked_by AS previous_worker
            WHERE status = 'PROCESSING' AND updated_at < DATEADD(SECOND, -@stale, GETDATE());
        `);
        result.recordset.forEach(row => console.log(`💔 [Watchdog] "${row.previous_worker}" died. Reassigning msg ${row.request_id}`));
    } catch (e) { }
}

async function reapExpiredMessages() {
    if (!pool) return;
    try {
        const expired = await pool.request().query(`SELECT id, request_id, payload, target_system FROM messages WHERE status IN ('PENDING', 'RETRYING') AND expires_at < GETDATE()`);
        for (const msg of expired.recordset) {
            await pool.request()
                .input("original_id", sql.Int, msg.id).input("request_id", sql.VarChar, msg.request_id).input("payload", sql.NVarChar, msg.payload)
                .input("error", sql.NVarChar, `TTL Expired`).input("target_system", sql.VarChar, msg.target_system || "cbs")
                .query(`BEGIN TRANSACTION; INSERT INTO dead_letter_messages (original_message_id, request_id, payload, error_message, target_system) VALUES (@original_id, @request_id, @payload, @error, @target_system); DELETE FROM messages WHERE id = @original_id; COMMIT TRANSACTION;`);
            await failWorkflowExecution(msg.request_id, "TTL_EXPIRED");
        }
    } catch (e) { }
}

function resolveTtlFromRoutingKey(routingKey) { return 3600; } // Default 1 hr

// ==========================================
// ⚙️ ASYNCHRONOUS WORKER THREAD ENGINE
// ==========================================
async function processMessage(msg, workerName) {
    const targetSystem = msg.target_system || "cbs";
    const breakerState = targetSystem === "cbs" ? currentBreakerState : govBreakerState;

    if (breakerState === "OPEN") {
        await pool.request().input("id", sql.Int, msg.id).query(`UPDATE messages SET status='PENDING', updated_at=GETDATE() WHERE id=@id`);
        return;
    }

    // 🕹️ Stage checkpoint: CLAIMED
    try {
        await pool.request().input("id", sql.Int, msg.id).input("stage", sql.VarChar, "CLAIMED")
            .query(`UPDATE messages SET workflow_stage=@stage WHERE id=@id`);
    } catch (e) { }
    await updateWorkflowStage(msg.request_id, "CLAIMED");

    const data = safeParse(msg.payload);

    // 🚀 POISON PILL CATCHER
    if (!data || !data.from || !data.to || !data.amount) {
        console.log(`☠️ [${workerName}] POISON PILL DETECTED: Invalid payload for Request ID ${msg.request_id}. Routing to DLQ.`);
        try {
            await pool.request()
                .input("original_id", sql.Int, msg.id).input("request_id", sql.VarChar, msg.request_id).input("payload", sql.NVarChar, msg.payload || "{}")
                .input("error", sql.NVarChar, "Structural Error: Missing 'from', 'to', or 'amount'.").input("target_system", sql.VarChar, targetSystem)
                .query(`BEGIN TRANSACTION; INSERT INTO dead_letter_messages (original_message_id, request_id, payload, error_message, target_system) VALUES (@original_id, @request_id, @payload, @error, @target_system); DELETE FROM messages WHERE id=@original_id; COMMIT TRANSACTION;`);
        } catch (dlqErr) {}
        await failWorkflowExecution(msg.request_id, "POISON_PILL_DLQ");
        return;
    }

    // 🕹️ Stage checkpoint: VALIDATED
    try {
        await pool.request().input("id", sql.Int, msg.id).input("stage", sql.VarChar, "VALIDATED")
            .query(`UPDATE messages SET workflow_stage=@stage WHERE id=@id`);
    } catch (e) { }
    await updateWorkflowStage(msg.request_id, "VALIDATED");

    const retry = (msg.retry_count || 0) + 1;
    const heartbeatTimer = setInterval(async () => {
        try { await pool.request().input("id", sql.Int, msg.id).input("worker", sql.VarChar, workerName).query(`UPDATE messages SET updated_at=GETDATE(), locked_by=@worker WHERE id=@id AND status='PROCESSING'`); } catch (hbErr) { }
    }, HEARTBEAT_INTERVAL_MS);

    // 🕹️ ORCHESTRATION CHECKPOINT — this is the exact point the documented
    // pipeline diagram calls out: Rate Limiter -> Circuit Breaker -> ISO -> CBS.
    // If the engine has been paused, we stop RIGHT HERE, hand the message
    // back to the queue with its stage preserved, and never call the breaker
    // or CBS/Gov systems. On resume, the worker loop reclaims it and re-enters
    // processMessage, which will pick straight back up from this same gate.
    if (engineState === "PAUSED") {
        clearInterval(heartbeatTimer);
        try {
            await pool.request().input("id", sql.Int, msg.id).input("stage", sql.VarChar, "RATE_LIMITED_PAUSED")
                .query(`UPDATE messages SET status='PENDING', updated_at=GETDATE(), locked_by=NULL, workflow_stage=@stage WHERE id=@id`);
            console.log(`⏸️ [${workerName}] Engine PAUSED — checkpointed Request ID ${msg.request_id} before Circuit Breaker/CBS leg.`);
        } catch (e) { }
        await pauseWorkflowExecution(msg.request_id);
        return;
    }

    // 🕹️ Stage checkpoint: entering Circuit Breaker / ISO / CBS leg
    try {
        await pool.request().input("id", sql.Int, msg.id).input("stage", sql.VarChar, "CIRCUIT_CHECK")
            .query(`UPDATE messages SET workflow_stage=@stage WHERE id=@id`);
    } catch (e) { }
    await updateWorkflowStage(msg.request_id, "CIRCUIT_CHECK");

    try {
        const response = await fireTargetSystem(targetSystem, {
            payload: { from: String(data.from), to: String(data.to), amount: Number(data.amount) },
            requestId: msg.request_id,
            transactionType: data.transaction_type
        });

        // 🕹️ Stage checkpoint: CBS_CALLED / RESPONSE_RECEIVED
        try {
            await pool.request().input("id", sql.Int, msg.id).input("stage", sql.VarChar, "RESPONSE_RECEIVED")
                .query(`UPDATE messages SET workflow_stage=@stage WHERE id=@id`);
        } catch (e) { }
        await updateWorkflowStage(msg.request_id, "RESPONSE_RECEIVED");

        const cbsResponseString = JSON.stringify(response.data);
        const outgoingResponse = transformOutgoing(data.source_system, response.data, "application/xml");

        if (data.source_system === "pfms-pao" || targetSystem === "pfms-pao") {
            try {
                await axios.post(`${GOV_SYSTEMS_BASE_URL}/pfms-pao/callback`, outgoingResponse, { headers: { "Content-Type": "application/xml", "X-Request-ID": msg.request_id } });
                console.log(`🚀 [${workerName}] Delivered Response back to PFMS successfully.`);
            } catch (deliverErr) { console.error(`⚠️ [${workerName}] Webhook unreachable.`); }
        }

        await pool.request()
            .input("original_id", msg.id).input("request_id", msg.request_id).input("payload", JSON.stringify(data)).input("cbs_response", cbsResponseString).input("target_system", targetSystem)
            .query(`BEGIN TRANSACTION; INSERT INTO processed_messages (original_message_id, request_id, payload, cbs_response, target_system, processed_at) VALUES (@original_id, @request_id, @payload, @cbs_response, @target_system, GETDATE()); DELETE FROM messages WHERE id=@original_id; COMMIT TRANSACTION;`);

        console.log(`✨ [${workerName}] Finalized Transaction (${targetSystem}): ${msg.request_id}`);
        await completeWorkflowExecution(msg.request_id);
    } catch (err) {
        const isBusinessError = err.response && err.response.status === 422;
        const errorReason = err.response?.data?.message || err.message;
        const liveBreakerState = targetSystem === "cbs" ? currentBreakerState : govBreakerState;

        console.log(`❌ [${workerName}] Error handling Request ID ${msg.request_id} (${targetSystem}): ${errorReason}`);

        if (isBusinessError || (retry >= 3 && liveBreakerState !== "OPEN")) {
            await pool.request()
                .input("original_id", sql.Int, msg.id).input("request_id", msg.request_id).input("payload", JSON.stringify(data)).input("error", sql.NVarChar, errorReason).input("target_system", targetSystem)
                .query(`BEGIN TRANSACTION; INSERT INTO dead_letter_messages (original_message_id, request_id, payload, error_message, target_system) VALUES (@original_id, @request_id, @payload, @error, @target_system); DELETE FROM messages WHERE id=@original_id; COMMIT TRANSACTION;`);
            await failWorkflowExecution(msg.request_id, "DLQ_" + (isBusinessError ? "BUSINESS_ERROR" : "MAX_RETRIES"));
        } else {
            const newStatus = (liveBreakerState === "OPEN") ? "PENDING" : "RETRYING";
            await pool.request().input("id", sql.Int, msg.id).input("retry", sql.Int, retry).input("status", sql.VarChar, newStatus).query(`UPDATE messages SET retry_count=@retry, status=@status, updated_at=GETDATE() WHERE id=@id`);
            await updateWorkflowStage(msg.request_id, newStatus === "PENDING" ? "PENDING_BREAKER_OPEN" : "RETRYING");
        }
    } finally {
        clearInterval(heartbeatTimer);
    }
}

// ==========================================
// 🔍 RECONCILIATION ENGINE
// ==========================================
async function runReconciliationEngine() {
    if (!pool) return;
    try {
        const middlewareRecords = (await pool.request().input("lookback", sql.Int, 24).query(`SELECT id, request_id, payload, target_system FROM processed_messages WHERE reconciled_at IS NULL AND processed_at >= DATEADD(HOUR, -@lookback, GETDATE())`)).recordset;
        if (middlewareRecords.length === 0) return;

        // Simplified sync for demo purposes
        for (const record of middlewareRecords) {
            await pool.request().input("id", sql.Int, record.id).query(`UPDATE processed_messages SET reconciled_at = GETDATE() WHERE id = @id`);
        }
    } catch (e) { }
}

// ==========================================
// 🛠️ REST API ENDPOINTS (ESB & DASHBOARD)
// ==========================================

// 📥 /send — ASYNC QUEUED INGESTION (Supports all Content Types)
app.post("/send", async (req, res) => {
    const contentType = req.headers["content-type"] || "application/json";
    // Defensive guard: even with the parser fix above, never trust req.body
    // to be defined — a body-less request or an unanticipated edge case
    // would otherwise crash the process here again.
    if (req.body === undefined || req.body === null) req.body = "";
    const rawRequestId = contentType.includes("xml") ? req.headers["x-request-id"] : ((req.body && req.body.request_id) || req.headers["x-request-id"]);
    const request_id = rawRequestId && String(rawRequestId).trim() ? String(rawRequestId).trim() : crypto.randomUUID();

    try {
        let sourceSystem = req.headers["x-target-system"] || req.body.target_system || "cbs";
        let routing_key = req.headers["x-routing-key"] || req.body.routing_key || "generic.inbound";

        // Route through universal translator
        let canonicalPayload = transformIncoming(sourceSystem, req.body, contentType);

        const target_system = VALID_TARGET_SYSTEMS.has(sourceSystem) ? sourceSystem : "cbs";
        const finalPayload = JSON.stringify(canonicalPayload);
        const targetAccount = canonicalPayload?.from ? String(canonicalPayload.from) : "GENERIC_ACC";

        await pool.request()
            .input("request_id", sql.VarChar, request_id).input("routing_key", sql.VarChar, routing_key).input("payload", sql.NVarChar, finalPayload)
            .input("account_number", sql.VarChar, targetAccount).input("target_system", sql.VarChar, target_system).input("ttlSeconds", sql.Int, 3600)
            .query(`
                BEGIN TRANSACTION;
                DECLARE @NextSeq INT;
                SELECT @NextSeq = ISNULL(MAX(account_sequence_id), 0) + 1 FROM messages WITH (UPDLOCK, HOLDLOCK) WHERE account_number = @account_number;
                INSERT INTO messages (request_id, routing_key, payload, status, retry_count, priority, account_number, account_sequence_id, target_system, workflow_stage, created_at, updated_at, expires_at)
                VALUES (@request_id, @routing_key, @payload, 'PENDING', 0, 5, @account_number, @NextSeq, @target_system, 'RECEIVED', GETDATE(), GETDATE(), DATEADD(SECOND, @ttlSeconds, GETDATE()));
                COMMIT TRANSACTION;
            `);
        await startWorkflowExecution(request_id, "RECEIVED");
        res.json({ message: "Queued", request_id, target_system });
    } catch (err) {
        if (err.number === 2601 || err.number === 2627) return res.status(409).json({ error: "Duplicate request_id" });
        res.status(500).json({ error: err.message });
    }
});

// 🚀 /sync-transfer — SYNCHRONOUS UNIVERSAL FORMAT GATEWAY
// Accepts XML, CSV, JSON -> JSON to CBS -> Translates CBS response back to requested format
app.post(["/pfms/sync-transfer", "/sync-transfer"], async (req, res) => {
    let reqIdForLedger = null;
    try {
        const contentType = req.headers["content-type"] || "application/json";
        const sourceSystem = req.headers["x-target-system"] || "cbs";
        if (req.body === undefined || req.body === null) req.body = "";

        // 1. Translate Any Format -> JSON
        const canonicalPayload = transformIncoming(sourceSystem, req.body, contentType);
        const reqId = canonicalPayload.request_id || crypto.randomUUID();
        reqIdForLedger = reqId;
        console.log(`[Sync Flow] Converted ${contentType} to JSON for Request ID: ${reqId}`);
        await startWorkflowExecution(reqId, "SYNC_RECEIVED");

        // 2. Transmit to CBS Core
        await updateWorkflowStage(reqId, "CIRCUIT_CHECK");
        const response = await callCoreBankingSystemTransferApi({
            payload: { from: String(canonicalPayload.from), to: String(canonicalPayload.to), amount: Number(canonicalPayload.amount) },
            requestId: reqId
        });
        await updateWorkflowStage(reqId, "RESPONSE_RECEIVED");

        // 3. Translate JSON -> Origin Format
        const cbsResponseString = JSON.stringify(response.data);
        const formattedResponse = transformOutgoing(sourceSystem, response.data, contentType);
        console.log(`[Sync Flow] Converted CBS JSON back to ${contentType} for Request ID: ${reqId}`);

        // 4. Ledger Audit (Appears on Dashboard)
        await pool.request()
            .input("request_id", sql.VarChar, reqId).input("routing_key", sql.VarChar, "sync.universal").input("payload", sql.NVarChar, JSON.stringify(canonicalPayload))
            .input("cbs_response", sql.NVarChar, cbsResponseString).input("target_system", sql.VarChar, sourceSystem)
            .query(`
                INSERT INTO processed_messages (request_id, routing_key, payload, cbs_response, target_system, processed_at)
                VALUES (@request_id, @routing_key, @payload, @cbs_response, @target_system, GETDATE());
            `);

        await completeWorkflowExecution(reqId);
        // 5. Respond
        res.type(contentType).send(formattedResponse);
    } catch (err) {
        console.error("[Sync Flow] Error:", err.message);
        if (reqIdForLedger) await failWorkflowExecution(reqIdForLedger, "SYNC_ERROR");
        const ct = (req.headers["content-type"] || "").toLowerCase();
        if (ct.includes("xml")) res.status(500).type("application/xml").send(`<Error><Message>${err.message}</Message></Error>`);
        else if (ct.includes("csv")) res.status(500).type("text/csv").send(`error\n${err.message}`);
        else res.status(500).json({ error: err.message });
    }
});

// Dashboard Monitoring APIs
app.get("/processed", async (req, res) => { res.json((await pool.query("SELECT * FROM processed_messages ORDER BY processed_at DESC")).recordset); });
app.get("/messages", async (req, res) => { res.json((await pool.query("SELECT * FROM messages")).recordset); });
app.get("/stats", async (req, res) => {
    try {
        const p = await pool.query("SELECT COUNT(*) c FROM messages WHERE status IN ('PENDING', 'RETRYING')");
        const pr = await pool.query("SELECT COUNT(*) c FROM processed_messages");
        const d = await pool.query("SELECT COUNT(*) c FROM dead_letter_messages");
        res.json({ queue: p.recordset[0].c, processed: pr.recordset[0].c, dlq: d.recordset[0].c });
    } catch (err) { res.status(500).json({ error: err.message }); }
});

// ==========================================
// ☠️ DLQ MANAGEMENT ENDPOINTS (GET / RETRY / DELETE)
// ==========================================

// GET all DLQ entries
app.get("/dlq", async (req, res) => {
    try {
        res.json((await pool.query("SELECT * FROM dead_letter_messages ORDER BY failed_at DESC")).recordset);
    } catch (err) { res.status(500).json({ error: err.message }); }
});

// GET one DLQ entry by id
app.get("/dlq/:id", async (req, res) => {
    try {
        const result = await pool.request().input("id", sql.Int, req.params.id)
            .query(`SELECT * FROM dead_letter_messages WHERE id = @id`);
        if (!result.recordset[0]) return res.status(404).json({ error: "DLQ message not found" });
        res.json(result.recordset[0]);
    } catch (err) { res.status(500).json({ error: err.message }); }
});

// PUT /dlq/:id — inline edit of a DLQ record's payload (used by the "Save
// Adjustments" button in the inspection modal, distinct from /dlq/:id/retry).
app.put("/dlq/:id", async (req, res) => {
    try {
        const dlqResult = await pool.request().input("id", sql.Int, req.params.id)
            .query(`SELECT * FROM dead_letter_messages WHERE id = @id`);
        if (!dlqResult.recordset[0]) return res.status(404).json({ error: "DLQ message not found" });

        const payload = req.body && req.body.payload !== undefined
            ? JSON.stringify(req.body.payload)
            : dlqResult.recordset[0].payload;

        await pool.request().input("id", sql.Int, req.params.id).input("payload", sql.NVarChar, payload)
            .query(`UPDATE dead_letter_messages SET payload = @payload WHERE id = @id`);

        res.json({ message: "DLQ payload updated", id: req.params.id });
    } catch (err) { res.status(500).json({ error: err.message }); }
});

// PUT /dlq/:id/retry — requeue a dead-lettered message back into the live pipeline.
// Optionally accepts { payload: {...} } in the body to fix the message before retrying.
app.put("/dlq/:id/retry", async (req, res) => {
    try {
        const dlqResult = await pool.request().input("id", sql.Int, req.params.id)
            .query(`SELECT * FROM dead_letter_messages WHERE id = @id`);
        const dlqMsg = dlqResult.recordset[0];
        if (!dlqMsg) return res.status(404).json({ error: "DLQ message not found" });

        let payload = dlqMsg.payload;
        if (req.body && req.body.payload) {
            payload = JSON.stringify(req.body.payload);
        }

        let targetAccount = "GENERIC_ACC";
        try { targetAccount = safeParse(payload)?.from ? String(safeParse(payload).from) : "GENERIC_ACC"; } catch (e) { }

        const target_system = dlqMsg.target_system || "cbs";

        await pool.request()
            .input("dlq_id", sql.Int, dlqMsg.id).input("request_id", sql.VarChar, dlqMsg.request_id).input("routing_key", sql.VarChar, dlqMsg.routing_key || "dlq.retry")
            .input("payload", sql.NVarChar, payload).input("account_number", sql.VarChar, targetAccount).input("target_system", sql.VarChar, target_system).input("ttlSeconds", sql.Int, 3600)
            .query(`
                BEGIN TRANSACTION;
                DECLARE @NextSeq INT;
                SELECT @NextSeq = ISNULL(MAX(account_sequence_id), 0) + 1 FROM messages WITH (UPDLOCK, HOLDLOCK) WHERE account_number = @account_number;
                INSERT INTO messages (request_id, routing_key, payload, status, retry_count, priority, account_number, account_sequence_id, target_system, workflow_stage, created_at, updated_at, expires_at)
                VALUES (@request_id, @routing_key, @payload, 'PENDING', 0, 5, @account_number, @NextSeq, @target_system, 'REQUEUED_FROM_DLQ', GETDATE(), GETDATE(), DATEADD(SECOND, @ttlSeconds, GETDATE()));
                DELETE FROM dead_letter_messages WHERE id = @dlq_id;
                COMMIT TRANSACTION;
            `);
        await startWorkflowExecution(dlqMsg.request_id, "REQUEUED_FROM_DLQ");
        res.json({ message: "Requeued from DLQ", request_id: dlqMsg.request_id });
    } catch (err) {
        if (err.number === 2601 || err.number === 2627) return res.status(409).json({ error: "A message with this request_id is already queued" });
        res.status(500).json({ error: err.message });
    }
});

// Front-end also calls POST /reprocess/:id (see app.js handleReprocessDlq) —
// alias it onto the same retry logic as PUT /dlq/:id/retry so both paths work.
app.post("/reprocess/:id", async (req, res) => {
    req.url = `/dlq/${req.params.id}/retry`;
    app._router.handle(req, res, () => res.status(404).json({ error: "Not found" }));
});

// DELETE /dlq/:id — permanently discard a dead-lettered message
app.delete("/dlq/:id", async (req, res) => {
    try {
        const result = await pool.request().input("id", sql.Int, req.params.id)
            .query(`DELETE FROM dead_letter_messages WHERE id = @id`);
        if (result.rowsAffected[0] === 0) return res.status(404).json({ error: "DLQ message not found" });
        res.json({ message: "Deleted from DLQ", id: req.params.id });
    } catch (err) { res.status(500).json({ error: err.message }); }
});

// ==========================================
// 🕹️ WORKFLOW ORCHESTRATION ENDPOINTS (START / STOP / RESUME)
// ==========================================

// Pause the whole pipeline. Workers stop claiming new messages, and any
// message that is in flight will be checkpointed just before the Circuit
// Breaker / ISO / CBS leg and handed back to the queue instead of executing.
app.post("/engine/pause", async (req, res) => {
    await setEngineState("PAUSED");
    await pauseAllRunningWorkflowExecutions();
    console.log("⏸️ [Engine] Orchestration PAUSED by user.");
    res.json({ status: engineState });
});

// Resume the pipeline. Workers begin claiming again; any message that was
// checkpointed resumes from its saved workflow_stage instead of restarting.
app.post("/engine/resume", async (req, res) => {
    await setEngineState("RUNNING");
    await resumeAllPausedWorkflowExecutions();
    console.log("▶️ [Engine] Orchestration RESUMED by user.");
    res.json({ status: engineState });
});

app.get("/engine/status", (req, res) => {
    res.json({ status: engineState });
});

// Snapshot of every in-flight message with its current stage — feeds the
// pipeline visual (Validation -> ESB -> Queue -> Worker -> Rate Limiter ->
// Circuit Breaker -> ISO -> CBS -> Response -> Reconciliation -> Completed).
app.get("/workflow", async (req, res) => {
    try {
        const result = await pool.query(`SELECT request_id, status, workflow_stage, target_system, retry_count, locked_by, updated_at FROM messages ORDER BY updated_at DESC`);
        res.json({ engine_status: engineState, messages: result.recordset });
    } catch (err) { res.status(500).json({ error: err.message }); }
});

app.get("/workflow/:requestId", async (req, res) => {
    try {
        const result = await pool.request().input("rid", sql.VarChar, req.params.requestId)
            .query(`SELECT * FROM messages WHERE request_id = @rid`);
        if (!result.recordset[0]) return res.status(404).json({ error: "Not found" });
        res.json({ engine_status: engineState, ...result.recordset[0] });
    } catch (err) { res.status(500).json({ error: err.message }); }
});

// 🧾 GET /workflow-execution — full lifecycle ledger from the workflow_execution
// table (started / paused / resumed / completed / failed per request_id).
app.get("/workflow-execution", async (req, res) => {
    try {
        const result = await pool.query(`SELECT * FROM workflow_execution ORDER BY id DESC`);
        res.json(result.recordset);
    } catch (err) { res.status(500).json({ error: err.message }); }
});

app.get("/workflow-execution/:requestId", async (req, res) => {
    try {
        const result = await pool.request().input("rid", sql.VarChar, req.params.requestId)
            .query(`SELECT * FROM workflow_execution WHERE request_id = @rid ORDER BY id DESC`);
        res.json(result.recordset);
    } catch (err) { res.status(500).json({ error: err.message }); }
});

// ==========================================
// ⏱️ PARALLELIZED WORKER LOOP ALLOCATORS
// ==========================================
const WORKER_POOL = ["Worker Thread Alpha", "Worker Thread Beta"];

async function runWorkerThreadInstance(workerName) {
    if (!pool || isManualProcessing) return;
    if (engineState === "PAUSED") return; // 🕹️ orchestration gate — no new claims while paused
    const allowCbs = currentBreakerState === "CLOSED";
    const allowGov = govBreakerState === "CLOSED";
    if (!allowCbs && !allowGov) return;

    const workerIndex = WORKER_POOL.indexOf(workerName);

    try {
        const request = pool.request()
            .input("workerName", sql.VarChar, workerName)
            .input("allowCbs", sql.Bit, allowCbs ? 1 : 0)
            .input("allowGov", sql.Bit, allowGov ? 1 : 0);

        let query = `
            WITH ClaimBatch AS (
                SELECT TOP (20) id FROM messages WITH (UPDLOCK, ROWLOCK, READPAST)
                WHERE status IN ('PENDING', 'RETRYING')
                AND ( (target_system = 'cbs' AND @allowCbs = 1) OR (target_system <> 'cbs' AND @allowGov = 1) )
                ORDER BY priority DESC, created_at ASC
            )
            UPDATE messages SET status = 'PROCESSING', updated_at = GETDATE(), locked_by = @workerName
            OUTPUT inserted.* WHERE id IN (SELECT id FROM ClaimBatch);
        `;

        if (workerIndex !== -1) {
            request.input("workerIndex", sql.Int, workerIndex).input("totalWorkers", sql.Int, WORKER_POOL.length);
            query = `
                WITH ClaimBatch AS (
                    SELECT TOP (20) id FROM messages WITH (UPDLOCK, ROWLOCK, READPAST)
                    WHERE status IN ('PENDING', 'RETRYING')
                    AND ABS(CHECKSUM(ISNULL(account_number, ''))) % @totalWorkers = @workerIndex
                    AND ( (target_system = 'cbs' AND @allowCbs = 1) OR (target_system <> 'cbs' AND @allowGov = 1) )
                    ORDER BY priority DESC, created_at ASC
                )
                UPDATE messages SET status = 'PROCESSING', updated_at = GETDATE(), locked_by = @workerName
                OUTPUT inserted.* WHERE id IN (SELECT id FROM ClaimBatch);
            `;
        }

        const result = await request.query(query);
        if (result.recordset.length === 0) return;

        const promises = result.recordset.map(msg => limiter.schedule(() => processMessage(msg, workerName)));
        await Promise.all(promises);
    } catch (e) {}
}

const PORT = 5000;
connectDB().then(() => {
    app.listen(PORT, () => {
        console.log(`🚀 High-Throughput Universal Middleware / ESB Engine running on port ${PORT}`);
        setInterval(() => runWorkerThreadInstance("Worker Thread Alpha"), 4000);
        setInterval(() => runWorkerThreadInstance("Worker Thread Beta"), 4500);
        setInterval(() => runHalfOpenProbe(), 2000);

        armGovHealthProber();
        setInterval(() => runGovHalfOpenProbe(), 2000);
        setInterval(() => reapStaleWorkerMessages(), 5000);
        setInterval(() => reapExpiredMessages(), 5000);
        setInterval(() => runReconciliationEngine(), 3600000);
    });
});