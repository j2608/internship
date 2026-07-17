const express = require("express");
const sql = require("mssql");
const axios = require("axios");
const CircuitBreaker = require("opossum");
const Bottleneck = require("bottleneck");
const crypto = require("crypto");
const fs = require("fs");
const path = require("path");
const app = express();
const startFolderWatcher = require("./watcher/folderWatcher");

// ==========================================================================
// 🏛️ EXTERNAL ESB INTEGRATION — SINGLE GATEWAY
// ==========================================================================
const ESB_BASE_URL = process.env.ESB_BASE_URL || "http://localhost:4200";

const ESB_CHANNELS = {
    json: `${ESB_BASE_URL}/channel/json`,
    xml: `${ESB_BASE_URL}/channel/xml`,
    csv: `${ESB_BASE_URL}/channel/csv`,
    api: `${ESB_BASE_URL}/channel/api`
};

function resolveEsbChannel(contentType) {
    const ct = (contentType || "").toLowerCase();
    if (ct.includes("api")) return "api";
    if (ct.includes("xml")) return "xml";
    if (ct.includes("csv")) return "csv";
    if (ct.includes("iso8583") || ct.includes("x-www-form-urlencoded") || ct.includes("text/plain")) return "api";
    return "json";
}

function extensionForContentType(contentType) {
    const ct = (contentType || "").toLowerCase();
    if (ct.includes("api")) return "api";
    if (ct.includes("xml")) return "xml";
    if (ct.includes("csv")) return "csv";
    if (ct.includes("iso8583")) return "iso";
    if (ct.includes("x-www-form-urlencoded")) return "txt";
    if (ct.includes("text/plain")) return "txt";
    return "json";
}

// ==========================================
// 🛠️ CORS & PARSER CONFIGURATION MATRIX
// ==========================================
app.use((req, res, next) => {
    res.setHeader("Access-Control-Allow-Origin", "http://localhost:3000");
    res.setHeader("Access-Control-Allow-Methods", "GET, POST, PUT, DELETE, OPTIONS");
    res.setHeader("Access-Control-Allow-Headers", "Content-Type, Authorization, X-Request-ID, X-Target-System, X-Routing-Key");
    res.setHeader("Access-Control-Expose-Headers", "X-Transaction-ID, X-Status, X-ACK-Timestamp, X-Processing-Complete");
    if (req.method === "OPTIONS") return res.sendStatus(200);
    next();
});

app.use(express.json());

app.use(express.text({
    type: [
        "application/xml",
        "text/xml",
        "text/csv",
        "application/iso8583",
        "text/plain",
        "application/x-www-form-urlencoded",
        "application/api"
    ]
}));

app.use(express.text({ type: () => true }));

// ==========================================
// 📤 RESPONSE-TO-FILE PERSISTENCE
// ==========================================
const RESPONSE_OUTPUT_DIR = path.join(__dirname, "watcher", "responses");
const RESPONSE_OUTPUT_SUCCESS_DIR = path.join(RESPONSE_OUTPUT_DIR, "processed");
const RESPONSE_OUTPUT_FAILED_DIR = path.join(RESPONSE_OUTPUT_DIR, "failed");
const MIDDLEWARE_API_RESPONSE_DIR = path.join(__dirname, "Middleware_Data", "Response");

try {
    fs.mkdirSync(RESPONSE_OUTPUT_SUCCESS_DIR, { recursive: true });
    fs.mkdirSync(RESPONSE_OUTPUT_FAILED_DIR, { recursive: true });
    fs.mkdirSync(MIDDLEWARE_API_RESPONSE_DIR, { recursive: true });
    console.log(`📤 [Response Writer] Output folders ready:\n    - ${RESPONSE_OUTPUT_SUCCESS_DIR}\n    - ${RESPONSE_OUTPUT_FAILED_DIR}\n    - ${MIDDLEWARE_API_RESPONSE_DIR}`);
} catch (e) {
    console.error("❌ [Response Writer] Could not create output folders:", e.message);
}

function writeResponseToOutputFolder(requestId, originalFileName, contentType, formattedBody, success) {
    try {
        const ct = (contentType || "").toLowerCase();
        const isApiFormat = ct.includes("api");
        const dir = isApiFormat
            ? MIDDLEWARE_API_RESPONSE_DIR
            : (success ? RESPONSE_OUTPUT_SUCCESS_DIR : RESPONSE_OUTPUT_FAILED_DIR);
        const ext = extensionForContentType(contentType);
        const baseName = originalFileName
            ? path.basename(originalFileName, path.extname(originalFileName))
            : requestId;
        const safeBaseName = String(baseName).replace(/[^a-zA-Z0-9_\-.]/g, "_");
        const outPath = path.join(dir, `${safeBaseName}__${requestId}.${ext}`);
        const body = typeof formattedBody === "string" ? formattedBody : JSON.stringify(formattedBody, null, 2);
        fs.writeFileSync(outPath, body, "utf8");
        console.log(`📤 [Response Writer] ${success ? "SUCCESS" : "FAILURE"} response for ${requestId} -> ${outPath}`);
    } catch (e) {
        console.error(`❌ [Response Writer] Failed to write response file for ${requestId}:`, e.message);
    }
}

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
        await recoverInFlightMessagesOnBoot();
    } catch (err) {
        console.error("❌ Database Initialization Error:", err.message);
        process.exit(1);
    }
}

// ==========================================
// 🩹 CRASH RECOVERY
// ==========================================
async function recoverInFlightMessagesOnBoot() {
    if (!pool) return;
    try {
        const result = await pool.request().query(`
            UPDATE messages SET status = 'RETRYING', locked_by = NULL, updated_at = GETDATE()
            OUTPUT inserted.id, inserted.request_id, deleted.workflow_stage AS previous_stage, deleted.locked_by AS previous_worker
            WHERE status = 'PROCESSING';
        `);

        if (result.recordset.length === 0) {
            console.log("🩹 [Boot Recovery] No orphaned in-flight messages found — clean start.");
        } else {
            console.log(`🩹 [Boot Recovery] Found ${result.recordset.length} message(s) still marked PROCESSING from before this restart.`);
        }

        for (const row of result.recordset) {
            const stoppedAt = row.previous_stage || "UNKNOWN";
            console.log(`🩹 [Boot Recovery] Request ${row.request_id} was stopped at stage '${stoppedAt}' (worker '${row.previous_worker}' never came back). Recording and requeuing as RETRYING.`);
            await recoverWorkflowExecution(row.request_id, stoppedAt);
        }

        const staleLedger = await pool.request().query(`
            SELECT request_id, current_stage, status FROM workflow_execution WHERE status IN ('RUNNING', 'PAUSED')
        `);
        if (staleLedger.recordset.length > 0) {
            console.log(`🩹 [Boot Recovery] ${staleLedger.recordset.length} workflow_execution row(s) were still RUNNING/PAUSED at last shutdown:`);
            staleLedger.recordset.forEach(r => console.log(`    - ${r.request_id}: stage='${r.current_stage}' status='${r.status}'`));
        }
    } catch (e) { console.error("❌ [Boot Recovery] failed:", e.message); }
}

// ==========================================
// 🧱 SCHEMA LEDGER
// ==========================================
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
            IF NOT EXISTS (SELECT * FROM sys.columns WHERE object_id = OBJECT_ID('messages') AND name = 'paused_at_stage')
                ALTER TABLE messages ADD paused_at_stage VARCHAR(50) NULL;
            IF NOT EXISTS (SELECT * FROM sys.columns WHERE object_id = OBJECT_ID('messages') AND name = 'raw_payload')
                ALTER TABLE messages ADD raw_payload NVARCHAR(MAX) NULL;
            IF NOT EXISTS (SELECT * FROM sys.columns WHERE object_id = OBJECT_ID('messages') AND name = 'content_type')
                ALTER TABLE messages ADD content_type VARCHAR(100) NULL;
            IF NOT EXISTS (SELECT * FROM sys.columns WHERE object_id = OBJECT_ID('messages') AND name = 'esb_channel')
                ALTER TABLE messages ADD esb_channel VARCHAR(20) NULL;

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
            IF NOT EXISTS (SELECT * FROM sys.columns WHERE object_id = OBJECT_ID('processed_messages') AND name = 'esb_channel')
                ALTER TABLE processed_messages ADD esb_channel VARCHAR(20) NULL;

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
            IF NOT EXISTS (SELECT * FROM sys.columns WHERE object_id = OBJECT_ID('workflow_execution') AND name = 'payload_data')
                ALTER TABLE workflow_execution ADD payload_data NVARCHAR(MAX) NULL;
            IF NOT EXISTS (SELECT * FROM sys.columns WHERE object_id = OBJECT_ID('workflow_execution') AND name = 'paused_at_stage')
                ALTER TABLE workflow_execution ADD paused_at_stage VARCHAR(50) NULL;
        `);
    } catch (err) { console.error("❌ Schema Compilation Exception:", err.message); }
}

function safeParse(data) {
    try { return typeof data === "string" ? JSON.parse(data) : data; } catch { return null; }
}

// ==========================================
// 🧾 WORKFLOW EXECUTION LEDGER
// ==========================================
async function startWorkflowExecution(requestId, stage, payload) {
    if (!pool) return;
    try {
        await pool.request()
            .input("request_id", sql.VarChar, requestId)
            .input("stage", sql.VarChar, stage || "RECEIVED")
            .input("payload_data", sql.NVarChar, payload !== undefined ? JSON.stringify(payload) : null)
            .query(`INSERT INTO workflow_execution (request_id, current_stage, status, started_at, payload_data) VALUES (@request_id, @stage, 'RUNNING', GETDATE(), @payload_data);`);
    } catch (e) { console.error("❌ [WorkflowExecution] start failed:", e.message); }
}

async function updateWorkflowStage(requestId, stage, payload) {
    if (!pool) return;
    try {
        const request = pool.request()
            .input("request_id", sql.VarChar, requestId)
            .input("stage", sql.VarChar, stage);
        if (payload !== undefined) {
            request.input("payload_data", sql.NVarChar, JSON.stringify(payload));
            await request.query(`
                UPDATE workflow_execution SET current_stage = @stage, payload_data = @payload_data
                WHERE id = (SELECT TOP (1) id FROM workflow_execution WHERE request_id = @request_id AND status IN ('RUNNING','PAUSED') ORDER BY id DESC);
            `);
        } else {
            await request.query(`
                UPDATE workflow_execution SET current_stage = @stage
                WHERE id = (SELECT TOP (1) id FROM workflow_execution WHERE request_id = @request_id AND status IN ('RUNNING','PAUSED') ORDER BY id DESC);
            `);
        }
    } catch (e) { console.error("❌ [WorkflowExecution] stage update failed:", e.message); }
}

async function pauseWorkflowExecution(requestId) {
    if (!pool) return;
    try {
        const result = await pool.request()
            .input("request_id", sql.VarChar, requestId)
            .query(`
                UPDATE workflow_execution SET status = 'PAUSED', paused_at = GETDATE(), paused_at_stage = current_stage
                WHERE id = (SELECT TOP (1) id FROM workflow_execution WHERE request_id = @request_id AND status = 'RUNNING' ORDER BY id DESC);
            `);
        const affected = result.rowsAffected?.[0] ?? 0;
        if (affected === 0) {
            console.log(`⚠️ [WorkflowExecution] pause (single) matched 0 rows for request_id=${requestId}.`);
        } else {
            console.log(`⏸️ [WorkflowExecution] paused_at stamped for request_id=${requestId} (${affected} row).`);
        }
    } catch (e) { console.error("❌ [WorkflowExecution] pause (single) failed:", e.message); }
}

async function pauseAllRunningWorkflowExecutions() {
    if (!pool) return 0;
    try {
        const result = await pool.request().query(`
            UPDATE workflow_execution
            SET status = 'PAUSED', paused_at = GETDATE(), paused_at_stage = current_stage
            OUTPUT inserted.request_id, inserted.paused_at_stage
            WHERE status = 'RUNNING';
        `);
        const affected = result.recordset.length;
        if (affected > 0) {
            console.log(`⏸️ [WorkflowExecution] bulk pause matched ${affected} RUNNING row(s): ${result.recordset.map(r => `${r.request_id}@${r.paused_at_stage}`).join(", ")}`);
        } else {
            console.log("⏸️ [WorkflowExecution] bulk pause matched 0 rows.");
        }
        return affected;
    } catch (e) { console.error("❌ [WorkflowExecution] bulk pause failed:", e.message); return 0; }
}

async function resumeAllPausedWorkflowExecutions() {
    if (!pool) return 0;
    try {
        const result = await pool.request().query(`
            UPDATE we
            SET we.status = 'RUNNING', we.resumed_at = GETDATE()
            OUTPUT inserted.request_id
            FROM workflow_execution we
            WHERE we.status = 'PAUSED';
        `);
        const affected = result.recordset.length;
        if (affected > 0) {
            console.log(`▶️ [WorkflowExecution] bulk resume matched ${affected} PAUSED row(s): ${result.recordset.map(r => r.request_id).join(", ")}`);
        } else {
            console.log("▶️ [WorkflowExecution] bulk resume matched 0 rows.");
        }
        return affected;
    } catch (e) { console.error("❌ [WorkflowExecution] bulk resume failed:", e.message); return 0; }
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

async function recoverWorkflowExecution(requestId, stoppedAtStage) {
    if (!pool) return;
    try {
        const stage = `RECOVERED_FROM_${stoppedAtStage || "UNKNOWN"}`;
        await pool.request()
            .input("request_id", sql.VarChar, requestId)
            .input("stage", sql.VarChar, stage)
            .query(`
                UPDATE workflow_execution SET current_stage = @stage, status = 'RUNNING', resumed_at = GETDATE()
                WHERE id = (SELECT TOP (1) id FROM workflow_execution WHERE request_id = @request_id AND status IN ('RUNNING','PAUSED') ORDER BY id DESC);
            `);
    } catch (e) { console.error("❌ [WorkflowExecution] recovery stamp failed:", e.message); }
}

// ==========================================
// ⏳ SYNCHRONOUS OUTCOME WAITER
// ==========================================
async function waitForMessageOutcome(requestId, timeoutMs = 20000, pollIntervalMs = 300) {
    if (!pool) return { outcome: "TIMEOUT" };
    const start = Date.now();
    while (Date.now() - start < timeoutMs) {
        try {
            const processedResult = await pool.request().input("rid", sql.VarChar, requestId)
                .query(`SELECT TOP (1) * FROM processed_messages WHERE request_id = @rid ORDER BY id DESC`);
            if (processedResult.recordset[0]) {
                return { outcome: "PROCESSED", record: processedResult.recordset[0] };
            }

            const dlqResult = await pool.request().input("rid", sql.VarChar, requestId)
                .query(`SELECT TOP (1) * FROM dead_letter_messages WHERE request_id = @rid ORDER BY id DESC`);
            if (dlqResult.recordset[0]) {
                return { outcome: "DLQ", record: dlqResult.recordset[0] };
            }
        } catch (e) { /* transient poll error */ }
        await new Promise((r) => setTimeout(r, pollIntervalMs));
    }
    return { outcome: "TIMEOUT" };
}

// ==========================================
// 🌐 LOCAL PRE-QUEUE EXTRACTION
// ==========================================
function firstDefined(...candidates) {
    for (const c of candidates) {
        if (c !== undefined && c !== null && c !== "") return c;
    }
    return undefined;
}

function extractLocalFields(rawPayload, contentType) {
    const ct = (contentType || "").toLowerCase();
    try {
        if (ct.includes("api")) {
            const bodyMatch = String(rawPayload || "").split(/\r?\n/);
            const bodyIdx = bodyMatch.findIndex((l) => l.trim().toUpperCase() === "BODY");
            let bodyJson = {};
            if (bodyIdx !== -1) {
                try { bodyJson = JSON.parse(bodyMatch.slice(bodyIdx + 1).join("\n").trim() || "{}"); } catch (e) { bodyJson = {}; }
            } else {
                try { bodyJson = JSON.parse(rawPayload || "{}"); } catch (e) { bodyJson = {}; }
            }
            return {
                request_id: firstDefined(bodyJson.request_id, bodyJson.txnId, bodyJson.transactionId),
                from: firstDefined(bodyJson.from, bodyJson.debitAccount, bodyJson.sourceAccount),
                to: firstDefined(bodyJson.to, bodyJson.creditAccount, bodyJson.targetAccount),
                amount: firstDefined(bodyJson.amount, bodyJson.txnAmount)
            };
        }
        if (ct.includes("xml")) {
            const reqIdMatch = rawPayload.match(/<(?:RequestId|MsgId|TxnRef)>([^<]+)<\/(?:RequestId|MsgId|TxnRef)>/i);
            const fromMatch = rawPayload.match(/<(?:SourceAccount|DebitAcc)>([^<]+)<\/(?:SourceAccount|DebitAcc)>/i);
            const toMatch = rawPayload.match(/<(?:TargetAccount|CreditAcc|BeneficiaryAcc)>([^<]+)<\/(?:TargetAccount|CreditAcc|BeneficiaryAcc)>/i);
            const amtMatch = rawPayload.match(/<(?:TotalAmount|Amount|Value)>([^<]+)<\/(?:TotalAmount|Amount|Value)>/i);
            return { request_id: reqIdMatch?.[1], from: fromMatch?.[1], to: toMatch?.[1], amount: amtMatch?.[1] };
        }
        if (ct.includes("csv")) {
            const firstRow = String(rawPayload || "").trim().split("\n")[0] || "";
            const delimiter = firstRow.includes("|") ? "|" : firstRow.includes(";") ? ";" : ",";
            const data = firstRow.split(delimiter);
            return { request_id: data[0], from: data[1], to: data[2], amount: data[3] };
        }
        if (ct.includes("x-www-form-urlencoded")) {
            const params = new URLSearchParams(typeof rawPayload === "string" ? rawPayload : "");
            return { request_id: params.get("request_id"), from: params.get("from"), to: params.get("to"), amount: params.get("amount") };
        }
        if (ct.includes("text/plain")) {
            const fields = {};
            String(rawPayload || "").split("|").forEach((part) => {
                const [key, ...rest] = part.split(":");
                if (key) fields[key.trim().toUpperCase()] = rest.join(":").trim();
            });
            return { request_id: fields.REQUEST_ID, from: fields.FROM, to: fields.TO, amount: fields.AMOUNT };
        }
        const parsed = typeof rawPayload === "string" ? JSON.parse(rawPayload) : rawPayload;
        const nested = parsed.payload || {};
        return {
            request_id: firstDefined(parsed.request_id, parsed.txnId, parsed.transactionId),
            from: firstDefined(parsed.from, parsed.debitAccount, parsed.sourceAccount, nested.from),
            to: firstDefined(parsed.to, parsed.creditAccount, parsed.targetAccount, nested.to),
            amount: firstDefined(parsed.amount, parsed.txnAmount, nested.amount)
        };
    } catch (e) {
        return { request_id: undefined, from: undefined, to: undefined, amount: undefined, _error: e.message };
    }
}

// ==========================================
// 🔌 CIRCUIT BREAKER
// ==========================================
function isBusinessError(err) {
    if (!err || !err.response) return false;
    if (err.response.status === 422 || err.response.status === 400) return true;
    try {
        const bodyText = JSON.stringify(err.response.data || {}).toLowerCase();
        return /insufficient|low balance|not enough funds|balance too low|does not exist|invalid account|account not found|no such account/.test(bodyText);
    } catch (e) {
        return false;
    }
}

async function callESB(params) {
    const { rawPayload, contentType, requestId, targetSystemHint, routingKeyHint } = params;
    const channel = resolveEsbChannel(contentType);
    const url = ESB_CHANNELS[channel];
    console.log(`🏛️ [ESB Gateway] Forwarding Request ID ${requestId} to ${url} (channel='${channel}', content-type='${contentType}')`);
    return await axios.post(url, rawPayload, {
        timeout: 8000,
        headers: {
            "Content-Type": contentType || "application/json",
            "X-Request-ID": requestId,
            ...(targetSystemHint ? { "X-Target-System": targetSystemHint } : {}),
            ...(routingKeyHint ? { "X-Routing-Key": routingKeyHint } : {})
        }
    });
}

const esbCircuitBreaker = new CircuitBreaker(callESB, {
    timeout: 9000, errorThresholdPercentage: 50, resetTimeout: 99999999, volumeThreshold: 2,
    rollingCountTimeout: 30000, rollingCountBuckets: 10,
    errorFilter: (err) => isBusinessError(err)
});

let currentBreakerState = "CLOSED";
let halfOpenProbeInFlight = false;

esbCircuitBreaker.on("open", () => { currentBreakerState = "OPEN"; console.log("🚨 [ESB BREAKER] >>> OPEN <<<"); });
esbCircuitBreaker.on("close", () => { currentBreakerState = "CLOSED"; console.log("🟢 [ESB BREAKER] >>> CLOSED <<<"); });
esbCircuitBreaker.on("halfOpen", () => { currentBreakerState = "HALF-OPEN"; console.log("⚠️ [ESB BREAKER] >>> HALF-OPEN <<<"); });

const ESB_HEALTH_PATH = process.env.ESB_HEALTH_PATH || "/health";

async function probeEsbOnce() {
    try {
        await axios.get(`${ESB_BASE_URL}${ESB_HEALTH_PATH}`, { timeout: 2000 });
        return { up: true };
    } catch (e) {
        if (e.response) return { up: true, note: `responded ${e.response.status} on ${ESB_HEALTH_PATH}` };
        return { up: false, reason: e.code || e.message };
    }
}

setInterval(async () => {
    const result = await probeEsbOnce();
    if (result.up) {
        if (currentBreakerState === "OPEN") {
            console.log(`🏥 [Prober 1.5s] ESB reachable again — moving to HALF-OPEN.`);
            currentBreakerState = "HALF-OPEN";
        }
    } else {
        if (currentBreakerState !== "OPEN") {
            console.log(`🚨 [Prober 1.5s] ESB verified OFFLINE (${result.reason}). Forcing circuit breaker OPEN.`);
            esbCircuitBreaker.open();
            currentBreakerState = "OPEN";
            halfOpenProbeInFlight = false;
        }
    }
}, 1500);

async function runHalfOpenProbe() {
    if (!pool || currentBreakerState !== "HALF-OPEN" || halfOpenProbeInFlight) return;
    if (engineState === "PAUSED") return;
    halfOpenProbeInFlight = true;
    let claimed;

    try {
        const claimResult = await pool.request().query(`
            WITH ProbeCandidate AS (SELECT TOP (1) id FROM messages WITH (UPDLOCK, ROWLOCK, READPAST) WHERE status IN ('PENDING', 'RETRYING') ORDER BY priority DESC, created_at ASC)
            UPDATE messages SET status = 'PROCESSING', updated_at = GETDATE(), locked_by = 'HALF-OPEN-PROBE' OUTPUT inserted.* WHERE id IN (SELECT id FROM ProbeCandidate);
        `);
        claimed = claimResult.recordset[0];
    } catch (claimErr) { halfOpenProbeInFlight = false; return; }

    if (!claimed) { halfOpenProbeInFlight = false; return; }

    const rawIsBlank = !claimed.raw_payload || !String(claimed.raw_payload).trim();

    if (rawIsBlank) {
        console.log(`☠️ [Half-Open Probe] POISON PILL: Empty payload for Request ID ${claimed.request_id}. Routing to DLQ.`);
        try {
            await pool.request()
                .input("original_id", sql.Int, claimed.id).input("request_id", sql.VarChar, claimed.request_id).input("payload", sql.NVarChar, claimed.payload || "{}")
                .input("error", sql.NVarChar, "Structural Error: Empty payload.").input("target_system", sql.VarChar, claimed.target_system || "cbs")
                .query(`SET XACT_ABORT ON; BEGIN TRANSACTION; INSERT INTO dead_letter_messages (original_message_id, request_id, payload, error_message, target_system) VALUES (@original_id, @request_id, @payload, @error, @target_system); DELETE FROM messages WHERE id=@original_id; COMMIT TRANSACTION;`);
        } catch (dlqErr) {}
        await failWorkflowExecution(claimed.request_id, "POISON_PILL_DLQ");
        halfOpenProbeInFlight = false;
        return;
    }

    try {
        const response = await callESB({ rawPayload: claimed.raw_payload, contentType: claimed.content_type, requestId: claimed.request_id, targetSystemHint: claimed.target_system });
        await pool.request()
            .input("original_id", claimed.id).input("request_id", claimed.request_id).input("payload", claimed.payload).input("cbs_response", typeof response.data === "string" ? response.data : JSON.stringify(response.data))
            .input("target_system", claimed.target_system || "cbs").input("esb_channel", resolveEsbChannel(claimed.content_type))
            .query(`BEGIN TRANSACTION; INSERT INTO processed_messages (original_message_id, request_id, payload, cbs_response, target_system, esb_channel) VALUES (@original_id, @request_id, @payload, @cbs_response, @target_system, @esb_channel); DELETE FROM messages WHERE id=@original_id; COMMIT TRANSACTION;`);
        console.log(`✅ [Half-Open Probe] ESB confirmed healthy. Closing circuit breaker.`);
        await completeWorkflowExecution(claimed.request_id);
        esbCircuitBreaker.close();
        currentBreakerState = "CLOSED";
        halfOpenProbeInFlight = false;
    } catch (probeErr) {
        const isConnectivityFailure = !probeErr.response;
        const businessError = isBusinessError(probeErr);
        const retry = (claimed.retry_count || 0) + 1;
        const errorReason = probeErr.response?.data?.message || probeErr.response?.data?.error || probeErr.message;

        if (!isConnectivityFailure && (businessError || retry >= 3)) {
            try {
                await pool.request()
                    .input("original_id", sql.Int, claimed.id).input("request_id", sql.VarChar, claimed.request_id).input("payload", sql.NVarChar, claimed.payload || "{}")
                    .input("error", sql.NVarChar, errorReason).input("target_system", sql.VarChar, claimed.target_system || "cbs")
                    .query(`SET XACT_ABORT ON; BEGIN TRANSACTION; INSERT INTO dead_letter_messages (original_message_id, request_id, payload, error_message, target_system) VALUES (@original_id, @request_id, @payload, @error, @target_system); DELETE FROM messages WHERE id=@original_id; COMMIT TRANSACTION;`);
            } catch (dlqErr) {}
            await failWorkflowExecution(claimed.request_id, "DLQ_" + (businessError ? "BUSINESS_ERROR" : "MAX_PROBE_RETRIES"));
            esbCircuitBreaker.close();
            currentBreakerState = "CLOSED";
        } else {
            await pool.request().input("id", sql.Int, claimed.id).input("retry", sql.Int, retry)
                .query(`UPDATE messages SET status='PENDING', retry_count=@retry, updated_at=GETDATE(), locked_by=NULL WHERE id=@id`);
            if (isConnectivityFailure) {
                esbCircuitBreaker.open();
                currentBreakerState = "OPEN";
            }
        }
        halfOpenProbeInFlight = false;
    }
}

const limiter = new Bottleneck({ maxConcurrent: 5, minTime: 50 });

// ==========================================
// 💓 WATCHDOGS
// ==========================================
const HEARTBEAT_INTERVAL_MS = 2000;
const HEARTBEAT_STALE_SECONDS = 10;

async function reapStaleWorkerMessages() {
    if (!pool) return;
    try {
        const result = await pool.request().input("stale", sql.Int, HEARTBEAT_STALE_SECONDS).query(`
            UPDATE messages SET status = 'RETRYING', locked_by = NULL, updated_at = GETDATE()
            OUTPUT inserted.id, inserted.request_id, deleted.locked_by AS previous_worker, deleted.workflow_stage AS previous_stage
            WHERE status = 'PROCESSING' AND updated_at < DATEADD(SECOND, -@stale, GETDATE());
        `);
        for (const row of result.recordset) {
            const stoppedAt = row.previous_stage || "UNKNOWN";
            await recoverWorkflowExecution(row.request_id, stoppedAt);
        }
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

// ==========================================
// ⚙️ ASYNCHRONOUS WORKER
// ==========================================
async function processMessage(msg, workerName) {
    if (currentBreakerState === "OPEN") {
        await pool.request().input("id", sql.Int, msg.id).query(`UPDATE messages SET status='PENDING', updated_at=GETDATE() WHERE id=@id`);
        return;
    }

    let currentStage = "RECEIVED";

    if (engineState === "PAUSED") {
        await pool.request().input("id", sql.Int, msg.id).input("stage", sql.VarChar, currentStage)
            .query(`UPDATE messages SET status='PENDING', updated_at=GETDATE(), locked_by=NULL, workflow_stage='RATE_LIMITED_PAUSED', paused_at_stage=@stage WHERE id=@id`);
        await pauseWorkflowExecution(msg.request_id);
        return;
    }

    try {
        await pool.request().input("id", sql.Int, msg.id).input("stage", sql.VarChar, "CLAIMED").query(`UPDATE messages SET workflow_stage=@stage WHERE id=@id`);
    } catch (e) { }
    await updateWorkflowStage(msg.request_id, "CLAIMED");
    currentStage = "CLAIMED";

    const rawIsBlank = !msg.raw_payload || !String(msg.raw_payload).trim();

    if (rawIsBlank) {
        try {
            await pool.request()
                .input("original_id", sql.Int, msg.id).input("request_id", sql.VarChar, msg.request_id).input("payload", sql.NVarChar, msg.payload || "{}")
                .input("error", sql.NVarChar, "Structural Error: Empty payload.").input("target_system", sql.VarChar, msg.target_system || "cbs")
                .query(`BEGIN TRANSACTION; INSERT INTO dead_letter_messages (original_message_id, request_id, payload, error_message, target_system) VALUES (@original_id, @request_id, @payload, @error, @target_system); DELETE FROM messages WHERE id=@original_id; COMMIT TRANSACTION;`);
        } catch (dlqErr) {}
        await failWorkflowExecution(msg.request_id, "POISON_PILL_DLQ");
        return;
    }

    try {
        await pool.request().input("id", sql.Int, msg.id).input("stage", sql.VarChar, "VALIDATED").query(`UPDATE messages SET workflow_stage=@stage WHERE id=@id`);
    } catch (e) { }
    await updateWorkflowStage(msg.request_id, "VALIDATED");
    currentStage = "VALIDATED";

    const retry = (msg.retry_count || 0) + 1;
    const heartbeatTimer = setInterval(async () => {
        try { await pool.request().input("id", sql.Int, msg.id).input("worker", sql.VarChar, workerName).query(`UPDATE messages SET updated_at=GETDATE(), locked_by=@worker WHERE id=@id AND status='PROCESSING'`); } catch (hbErr) { }
    }, HEARTBEAT_INTERVAL_MS);

    try {
        await pool.request().input("id", sql.Int, msg.id).input("stage", sql.VarChar, "ESB_DISPATCH").query(`UPDATE messages SET workflow_stage=@stage WHERE id=@id`);
        await updateWorkflowStage(msg.request_id, "ESB_DISPATCH");

        const response = await esbCircuitBreaker.fire({
            rawPayload: msg.raw_payload,
            contentType: msg.content_type,
            requestId: msg.request_id,
            targetSystemHint: msg.target_system,
            routingKeyHint: msg.routing_key
        });

        try {
            await pool.request().input("id", sql.Int, msg.id).input("stage", sql.VarChar, "RESPONSE_RECEIVED").query(`UPDATE messages SET workflow_stage=@stage WHERE id=@id`);
        } catch (e) { }
        await updateWorkflowStage(msg.request_id, "RESPONSE_RECEIVED");

        const esbResponseString = typeof response.data === "string" ? response.data : JSON.stringify(response.data);

        await pool.request()
            .input("original_id", msg.id).input("request_id", msg.request_id).input("payload", msg.payload).input("cbs_response", esbResponseString)
            .input("target_system", msg.target_system || "cbs").input("esb_channel", resolveEsbChannel(msg.content_type))
            .query(`BEGIN TRANSACTION; INSERT INTO processed_messages (original_message_id, request_id, payload, cbs_response, target_system, esb_channel, processed_at) VALUES (@original_id, @request_id, @payload, @cbs_response, @target_system, @esb_channel, GETDATE()); DELETE FROM messages WHERE id=@original_id; COMMIT TRANSACTION;`);

        await completeWorkflowExecution(msg.request_id);
    } catch (err) {
        const businessError = isBusinessError(err);
        const errorReason = err.response?.data?.message || err.response?.data?.error || err.message;
        const liveBreakerState = currentBreakerState;

        if (businessError || (retry >= 3 && liveBreakerState !== "OPEN")) {
            await pool.request()
                .input("original_id", sql.Int, msg.id).input("request_id", msg.request_id).input("payload", msg.payload).input("error", sql.NVarChar, errorReason).input("target_system", msg.target_system || "cbs")
                .query(`BEGIN TRANSACTION; INSERT INTO dead_letter_messages (original_message_id, request_id, payload, error_message, target_system) VALUES (@original_id, @request_id, @payload, @error, @target_system); DELETE FROM messages WHERE id=@original_id; COMMIT TRANSACTION;`);
            await failWorkflowExecution(msg.request_id, "DLQ_" + (businessError ? "BUSINESS_ERROR" : "MAX_RETRIES"));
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
        for (const record of middlewareRecords) {
            await pool.request().input("id", sql.Int, record.id).query(`UPDATE processed_messages SET reconciled_at = GETDATE() WHERE id = @id`);
        }
    } catch (e) { }
}

// ==========================================
// 🛠️ REST API ENDPOINTS
// ==========================================
async function universalIngestHandler(req, res) {
    const ackTimestamp = new Date().toISOString();
    const contentType = req.headers["content-type"] || "application/json";
    if (req.body === undefined || req.body === null) req.body = "";
    const rawBodyText = typeof req.body === "string" ? req.body : JSON.stringify(req.body);

    const local = extractLocalFields(rawBodyText, contentType);
    const rawRequestId = local.request_id || req.headers["x-request-id"];
    const request_id = rawRequestId && String(rawRequestId).trim() ? String(rawRequestId).trim() : crypto.randomUUID();

    res.setHeader("X-Transaction-ID", request_id);
    res.setHeader("X-ACK-Timestamp", ackTimestamp);

    let targetSystemHint = req.headers["x-target-system"] || (req.body && req.body.target_system) || "cbs";
    let routing_key = req.headers["x-routing-key"] || (req.body && req.body.routing_key) || "generic.inbound";

    const localPayloadJson = JSON.stringify({ ...local, request_id, source_system: targetSystemHint });

    try {
        const targetAccount = local?.from ? String(local.from) : "GENERIC_ACC";

        await pool.request()
            .input("request_id", sql.VarChar, request_id).input("routing_key", sql.VarChar, routing_key).input("payload", sql.NVarChar, localPayloadJson)
            .input("raw_payload", sql.NVarChar, rawBodyText).input("content_type", sql.VarChar, contentType)
            .input("account_number", sql.VarChar, targetAccount).input("target_system", sql.VarChar, targetSystemHint).input("ttlSeconds", sql.Int, 3600)
            .query(`
                BEGIN TRANSACTION;
                DECLARE @NextSeq INT;
                SELECT @NextSeq = ISNULL(MAX(account_sequence_id), 0) + 1 FROM messages WITH (UPDLOCK, HOLDLOCK) WHERE account_number = @account_number;
                INSERT INTO messages (request_id, routing_key, payload, raw_payload, content_type, status, retry_count, priority, account_number, account_sequence_id, target_system, workflow_stage, created_at, updated_at, expires_at)
                VALUES (@request_id, @routing_key, @payload, @raw_payload, @content_type, 'PENDING', 0, 5, @account_number, @NextSeq, @target_system, 'RECEIVED', GETDATE(), GETDATE(), DATEADD(SECOND, @ttlSeconds, GETDATE()));
                COMMIT TRANSACTION;
            `);
        await startWorkflowExecution(request_id, engineState === "PAUSED" ? "RECEIVED_WHILE_PAUSED" : "RECEIVED", { request_id, ...local, channel: resolveEsbChannel(contentType) });
        if (engineState === "PAUSED") await pauseWorkflowExecution(request_id);

        if (String(req.query.async || "").toLowerCase() === "true") {
            res.setHeader("X-Status", engineState === "PAUSED" ? "QUEUED_PAUSED" : "QUEUED");
            return res.json({ message: "Queued", request_id, esb_channel: resolveEsbChannel(contentType), engine_status: engineState });
        }

        if (engineState === "PAUSED") {
            res.setHeader("X-Status", "PAUSED");
            return res.status(202).json({
                message: "Engine is PAUSED",
                request_id, engine_status: engineState, status_url: `/workflow/${request_id}`
            });
        }

        const outcome = await waitForMessageOutcome(request_id, 20000, 300);

        if (outcome.outcome === "PROCESSED") {
            res.setHeader("X-Status", "SUCCESS");
            res.setHeader("X-Processing-Complete", new Date().toISOString());
            const formatted = outcome.record.cbs_response;
            writeResponseToOutputFolder(request_id, null, contentType, formatted, true);
            return res.type(contentType.includes("api") ? "text/plain" : contentType).send(formatted);
        }

        if (outcome.outcome === "DLQ") {
            res.setHeader("X-Status", "FAILED");
            res.setHeader("X-Processing-Complete", new Date().toISOString());
            const errorPayload = JSON.stringify({ status: "FAILED", request_id, error: outcome.record.error_message, retry_count: outcome.record.retry_count });
            writeResponseToOutputFolder(request_id, null, contentType, errorPayload, false);
            return res.status(502).type("application/json").send(errorPayload);
        }

        deliverBackgroundResponseFile(request_id, contentType).catch(e => {});

        res.setHeader("X-Status", "PROCESSING");
        return res.status(202).json({ message: "Still processing", request_id, engine_status: engineState, status_url: `/workflow/${request_id}` });
    } catch (err) {
        res.setHeader("X-Status", "REJECTED");
        if (err.number === 2601 || err.number === 2627) return res.status(409).json({ error: "Duplicate request_id" });
        res.status(500).json({ error: err.message });
    }
}

async function deliverBackgroundResponseFile(requestId, contentType) {
    const outcome = await waitForMessageOutcome(requestId, 60000, 500);
    if (outcome.outcome === "PROCESSED") {
        writeResponseToOutputFolder(requestId, null, contentType, outcome.record.cbs_response, true);
    } else if (outcome.outcome === "DLQ") {
        const errorPayload = JSON.stringify({ status: "FAILED", request_id: requestId, error: outcome.record.error_message, retry_count: outcome.record.retry_count });
        writeResponseToOutputFolder(requestId, null, contentType, errorPayload, false);
    }
}

app.post(["/send", "/csv", "/json", "/xml", "/iso8583", "/plaintext", "/form-urlencoded", "/api"], universalIngestHandler);

app.post(["/pfms/sync-transfer", "/sync-transfer"], async (req, res) => {
    let reqIdForLedger = null;
    const contentType = req.headers["content-type"] || "application/json";
    try {
        if (req.body === undefined || req.body === null) req.body = "";
        const rawBodyText = typeof req.body === "string" ? req.body : JSON.stringify(req.body);
        const local = extractLocalFields(rawBodyText, contentType);
        const reqId = local.request_id || crypto.randomUUID();
        reqIdForLedger = reqId;

        if (engineState === "PAUSED") {
            await startWorkflowExecution(reqId, "REJECTED_ENGINE_PAUSED", local);
            await failWorkflowExecution(reqId, "REJECTED_ENGINE_PAUSED");
            const errBody = { status: "ENGINE_PAUSED", error: "Engine is PAUSED", request_id: reqId };
            writeResponseToOutputFolder(reqId, null, contentType, errBody, false);
            return res.status(503).json(errBody);
        }

        await startWorkflowExecution(reqId, "SYNC_RECEIVED", local);
        await updateWorkflowStage(reqId, "ESB_DISPATCH");

        const response = await esbCircuitBreaker.fire({
            rawPayload: rawBodyText, contentType, requestId: reqId,
            targetSystemHint: req.headers["x-target-system"], routingKeyHint: req.headers["x-routing-key"]
        });
        await updateWorkflowStage(reqId, "RESPONSE_RECEIVED");

        const esbResponseString = typeof response.data === "string" ? response.data : JSON.stringify(response.data);

        await pool.request()
            .input("request_id", sql.VarChar, reqId).input("routing_key", sql.VarChar, "sync.esb").input("payload", sql.NVarChar, JSON.stringify(local))
            .input("cbs_response", sql.NVarChar, esbResponseString).input("target_system", sql.VarChar, req.headers["x-target-system"] || "cbs")
            .input("esb_channel", sql.VarChar, resolveEsbChannel(contentType))
            .query(`INSERT INTO processed_messages (request_id, routing_key, payload, cbs_response, target_system, esb_channel, processed_at) VALUES (@request_id, @routing_key, @payload, @cbs_response, @target_system, @esb_channel, GETDATE());`);

        await completeWorkflowExecution(reqId);
        writeResponseToOutputFolder(reqId, null, contentType, esbResponseString, true);
        res.type(contentType.toLowerCase().includes("api") ? "text/plain" : contentType).send(esbResponseString);
    } catch (err) {
        if (reqIdForLedger) await failWorkflowExecution(reqIdForLedger, "SYNC_ERROR");
        const errBody = { error: err.message };
        if (reqIdForLedger) writeResponseToOutputFolder(reqIdForLedger, null, contentType, errBody, false);
        res.status(500).json(errBody);
    }
});

app.get("/processed", async (req, res) => { res.json((await pool.query("SELECT * FROM processed_messages ORDER BY processed_at DESC")).recordset); });
app.get("/messages", async (req, res) => { res.json((await pool.query("SELECT * FROM messages")).recordset); });
app.get("/stats", async (req, res) => {
    try {
        const p = await pool.query("SELECT COUNT(*) c FROM messages WHERE status IN ('PENDING', 'RETRYING')");
        const pr = await pool.query("SELECT COUNT(*) c FROM processed_messages");
        const d = await pool.query("SELECT COUNT(*) c FROM dead_letter_messages");
        res.json({ queue: p.recordset[0].c, processed: pr.recordset[0].c, dlq: d.recordset[0].c, esb_breaker: currentBreakerState, esb_base_url: ESB_BASE_URL });
    } catch (err) { res.status(500).json({ error: err.message }); }
});

app.get("/reports/mis", async (req, res) => {
    try {
        const daily = await pool.query(`
            SELECT CAST(processed_at AS DATE) AS day, esb_channel, target_system, COUNT(*) AS count
            FROM processed_messages WHERE processed_at >= DATEADD(DAY, -7, GETDATE())
            GROUP BY CAST(processed_at AS DATE), esb_channel, target_system ORDER BY day DESC;
        `);
        const dlqDaily = await pool.query(`
            SELECT CAST(failed_at AS DATE) AS day, target_system, COUNT(*) AS count
            FROM dead_letter_messages WHERE failed_at >= DATEADD(DAY, -7, GETDATE())
            GROUP BY CAST(failed_at AS DATE), target_system ORDER BY day DESC;
        `);
        res.json({ processed_by_day: daily.recordset, dlq_by_day: dlqDaily.recordset });
    } catch (err) { res.status(500).json({ error: err.message }); }
});

app.get("/health", async (req, res) => {
    let dbOk = false, dbErr = null;
    try { await pool.request().query("SELECT 1 AS ok"); dbOk = true; } catch (e) { dbErr = e.message; }
    const esbResult = await probeEsbOnce();
    res.json({
        status: dbOk && esbResult.up ? "UP" : "DEGRADED",
        db: dbOk ? "UP" : "DOWN", db_error: dbErr,
        esb: esbResult.up ? "UP" : "DOWN", esb_target: `${ESB_BASE_URL}${ESB_HEALTH_PATH}`,
        esb_breaker: currentBreakerState, engine: engineState
    });
});

app.get("/dlq", async (req, res) => {
    try { res.json((await pool.query("SELECT * FROM dead_letter_messages ORDER BY failed_at DESC")).recordset); }
    catch (err) { res.status(500).json({ error: err.message }); }
});

app.get("/dlq/:id", async (req, res) => {
    try {
        const result = await pool.request().input("id", sql.Int, req.params.id).query(`SELECT * FROM dead_letter_messages WHERE id = @id`);
        if (!result.recordset[0]) return res.status(404).json({ error: "DLQ message not found" });
        res.json(result.recordset[0]);
    } catch (err) { res.status(500).json({ error: err.message }); }
});

app.put("/dlq/:id", async (req, res) => {
    try {
        const dlqResult = await pool.request().input("id", sql.Int, req.params.id).query(`SELECT * FROM dead_letter_messages WHERE id = @id`);
        if (!dlqResult.recordset[0]) return res.status(404).json({ error: "DLQ message not found" });
        const payload = req.body && req.body.payload !== undefined ? JSON.stringify(req.body.payload) : dlqResult.recordset[0].payload;
        await pool.request().input("id", sql.Int, req.params.id).input("payload", sql.NVarChar, payload).query(`UPDATE dead_letter_messages SET payload = @payload WHERE id = @id`);
        res.json({ message: "DLQ payload updated", id: req.params.id });
    } catch (err) { res.status(500).json({ error: err.message }); }
});

app.put("/dlq/:id/retry", async (req, res) => {
    try {
        const dlqResult = await pool.request().input("id", sql.Int, req.params.id).query(`SELECT * FROM dead_letter_messages WHERE id = @id`);
        const dlqMsg = dlqResult.recordset[0];
        if (!dlqMsg) return res.status(404).json({ error: "DLQ message not found" });

        let payload = dlqMsg.payload;
        if (req.body && req.body.payload) payload = JSON.stringify(req.body.payload);

        let targetAccount = "GENERIC_ACC";
        try { targetAccount = safeParse(payload)?.from ? String(safeParse(payload).from) : "GENERIC_ACC"; } catch (e) { }
        const target_system = dlqMsg.target_system || "cbs";

        const rawForRequeue = payload;
        const contentTypeForRequeue = "application/json";

        await pool.request()
            .input("dlq_id", sql.Int, dlqMsg.id).input("request_id", sql.VarChar, dlqMsg.request_id).input("routing_key", sql.VarChar, dlqMsg.routing_key || "dlq.retry")
            .input("payload", sql.NVarChar, payload).input("raw_payload", sql.NVarChar, rawForRequeue).input("content_type", sql.VarChar, contentTypeForRequeue)
            .input("account_number", sql.VarChar, targetAccount).input("target_system", sql.VarChar, target_system).input("ttlSeconds", sql.Int, 3600)
            .query(`
                BEGIN TRANSACTION;
                DECLARE @NextSeq INT;
                SELECT @NextSeq = ISNULL(MAX(account_sequence_id), 0) + 1 FROM messages WITH (UPDLOCK, HOLDLOCK) WHERE account_number = @account_number;
                INSERT INTO messages (request_id, routing_key, payload, raw_payload, content_type, status, retry_count, priority, account_number, account_sequence_id, target_system, workflow_stage, created_at, updated_at, expires_at)
                VALUES (@request_id, @routing_key, @payload, @raw_payload, @content_type, 'PENDING', 0, 5, @account_number, @NextSeq, @target_system, 'REQUEUED_FROM_DLQ', GETDATE(), GETDATE(), DATEADD(SECOND, @ttlSeconds, GETDATE()));
                DELETE FROM dead_letter_messages WHERE id = @dlq_id;
                COMMIT TRANSACTION;
            `);
        await startWorkflowExecution(dlqMsg.request_id, "REQUEUED_FROM_DLQ", safeParse(payload));
        res.json({ message: "Requeued from DLQ", request_id: dlqMsg.request_id });
    } catch (err) {
        if (err.number === 2601 || err.number === 2627) return res.status(409).json({ error: "A message with this request_id is already queued" });
        res.status(500).json({ error: err.message });
    }
});

app.post("/reprocess/:id", async (req, res) => {
    req.url = `/dlq/${req.params.id}/retry`;
    app._router.handle(req, res, () => res.status(404).json({ error: "Not found" }));
});

app.delete("/dlq/:id", async (req, res) => {
    try {
        const result = await pool.request().input("id", sql.Int, req.params.id).query(`DELETE FROM dead_letter_messages WHERE id = @id`);
        if (result.rowsAffected[0] === 0) return res.status(404).json({ error: "DLQ message not found" });
        res.json({ message: "Deleted from DLQ", id: req.params.id });
    } catch (err) { res.status(500).json({ error: err.message }); }
});

app.post("/engine/pause", async (req, res) => {
    await setEngineState("PAUSED");
    const workflowsPaused = await pauseAllRunningWorkflowExecutions();
    console.log("⏸️ [Engine] Orchestration PAUSED by user.");
    res.json({ status: engineState, workflow_executions_paused: workflowsPaused });
});

app.post("/engine/resume", async (req, res) => {
    await setEngineState("RUNNING");
    const workflowsResumed = await resumeAllPausedWorkflowExecutions();
    console.log("▶️ [Engine] Orchestration RESUMED by user.");
    res.json({ status: engineState, workflow_executions_resumed: workflowsResumed });
});

app.get("/engine/status", (req, res) => { res.json({ status: engineState, esb_breaker: currentBreakerState, esb_base_url: ESB_BASE_URL }); });

app.get("/workflow", async (req, res) => {
    try {
        const result = await pool.query(`SELECT request_id, status, workflow_stage, paused_at_stage, target_system, esb_channel, retry_count, locked_by, updated_at FROM messages ORDER BY updated_at DESC`);
        res.json({ engine_status: engineState, messages: result.recordset });
    } catch (err) { res.status(500).json({ error: err.message }); }
});

app.get("/workflow/:requestId", async (req, res) => {
    try {
        const result = await pool.request().input("rid", sql.VarChar, req.params.requestId).query(`SELECT * FROM messages WHERE request_id = @rid`);
        if (!result.recordset[0]) return res.status(404).json({ error: "Not found" });
        res.json({ engine_status: engineState, ...result.recordset[0] });
    } catch (err) { res.status(500).json({ error: err.message }); }
});

app.get("/workflow-execution", async (req, res) => {
    try { res.json((await pool.query(`SELECT * FROM workflow_execution ORDER BY id DESC`)).recordset); }
    catch (err) { res.status(500).json({ error: err.message }); }
});

app.get("/workflow-execution/:requestId", async (req, res) => {
    try {
        const result = await pool.request().input("rid", sql.VarChar, req.params.requestId).query(`SELECT * FROM workflow_execution WHERE request_id = @rid ORDER BY id DESC`);
        res.json(result.recordset);
    } catch (err) { res.status(500).json({ error: err.message }); }
});

app.get("/responses", (req, res) => {
    try {
        const listDir = (dir) => fs.existsSync(dir) ? fs.readdirSync(dir).map((name) => ({ name, path: path.join(dir, name) })) : [];
        res.json({ processed: listDir(RESPONSE_OUTPUT_SUCCESS_DIR), failed: listDir(RESPONSE_OUTPUT_FAILED_DIR), api: listDir(MIDDLEWARE_API_RESPONSE_DIR) });
    } catch (err) { res.status(500).json({ error: err.message }); }
});

app.get("/esb/status", (req, res) => {
    try {
        const ESB_DIR = path.join(__dirname, "Middleware_Data", "ESB");
        const ARCHIVE_DIR = path.join(ESB_DIR, "archive");
        const REJECTED_DIR = path.join(ESB_DIR, "rejected");
        const listDir = (dir) => fs.existsSync(dir) ? fs.readdirSync(dir, { withFileTypes: true }).filter(e => e.isFile()).map(e => e.name) : [];
        res.json({ watch_folder: ESB_DIR, pending: listDir(ESB_DIR), archived: listDir(ARCHIVE_DIR), rejected: listDir(REJECTED_DIR), esb_gateway: ESB_BASE_URL });
    } catch (err) { res.status(500).json({ error: err.message }); }
});

// ==========================================
// ⏱️ PARALLELIZED WORKER LOOP ALLOCATORS
// ==========================================
const WORKER_POOL = ["Worker Thread Alpha", "Worker Thread Beta"];

async function runWorkerThreadInstance(workerName) {
    if (!pool || isManualProcessing) return;
    if (engineState === "PAUSED") return;
    if (currentBreakerState !== "CLOSED") return;

    const workerIndex = WORKER_POOL.indexOf(workerName);

    try {
        const request = pool.request().input("workerName", sql.VarChar, workerName);
        let query = `
            WITH ClaimBatch AS (
                SELECT TOP (20) id FROM messages WITH (UPDLOCK, ROWLOCK, READPAST)
                WHERE status IN ('PENDING', 'RETRYING')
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

// ==========================================
// 📂 LOCAL FOLDER INGESTION HANDLER
// ==========================================
async function ingestFromFolder(fileName, rawPayload, detectedContentType) {
    let contentType = detectedContentType;
    if (!contentType) {
        contentType = "text/plain";
        if (fileName.endsWith('.xml')) contentType = "application/xml";
        else if (fileName.endsWith('.json')) contentType = "application/json";
        else if (fileName.endsWith('.csv')) contentType = "text/csv";
        else if (fileName.endsWith('.api')) contentType = "application/api";
        else if (fileName.endsWith('.iso')) contentType = "application/iso8583";
        else if (fileName.endsWith('.form')) contentType = "application/x-www-form-urlencoded";
    }

    const request_id = crypto.randomUUID();
    const routing_key = "folder.inbound";
    const local = extractLocalFields(rawPayload, contentType);
    const target_system = "cbs";
    const targetAccount = local?.from ? String(local.from) : "GENERIC_ACC";

    await pool.request()
        .input("request_id", sql.VarChar, request_id).input("routing_key", sql.VarChar, routing_key)
        .input("payload", sql.NVarChar, JSON.stringify({ ...local, request_id })).input("raw_payload", sql.NVarChar, rawPayload).input("content_type", sql.VarChar, contentType)
        .input("account_number", sql.VarChar, targetAccount).input("target_system", sql.VarChar, target_system).input("ttlSeconds", sql.Int, 3600)
        .query(`
            BEGIN TRANSACTION;
            DECLARE @NextSeq INT;
            SELECT @NextSeq = ISNULL(MAX(account_sequence_id), 0) + 1 FROM messages WITH (UPDLOCK, HOLDLOCK) WHERE account_number = @account_number;
            INSERT INTO messages (request_id, routing_key, payload, raw_payload, content_type, status, retry_count, priority, account_number, account_sequence_id, target_system, workflow_stage, created_at, updated_at, expires_at)
            VALUES (@request_id, @routing_key, @payload, @raw_payload, @content_type, 'PENDING', 0, 5, @account_number, @NextSeq, @target_system, 'RECEIVED', GETDATE(), GETDATE(), DATEADD(SECOND, @ttlSeconds, GETDATE()));
            COMMIT TRANSACTION;
        `);

    await startWorkflowExecution(request_id, engineState === "PAUSED" ? "RECEIVED_WHILE_PAUSED" : "RECEIVED", { ...local, request_id });
    if (engineState === "PAUSED") await pauseWorkflowExecution(request_id);

    deliverFolderResponse(request_id, fileName, contentType).catch(e => {});

    return request_id;
}

async function deliverFolderResponse(requestId, fileName, contentType) {
    const outcome = await waitForMessageOutcome(requestId, 30000, 500);
    if (outcome.outcome === "PROCESSED") {
        writeResponseToOutputFolder(requestId, fileName, contentType, outcome.record.cbs_response, true);
    } else if (outcome.outcome === "DLQ") {
        const errorPayload = JSON.stringify({ status: "FAILED", request_id: requestId, error: outcome.record.error_message, retry_count: outcome.record.retry_count });
        writeResponseToOutputFolder(requestId, fileName, contentType, errorPayload, false);
    }
}

const PORT = 5000;
connectDB().then(() => {
    app.listen(PORT, () => {
        console.log(`🚀 High-Throughput Universal Middleware / ESB Gateway running on port ${PORT}`);
        console.log(`🏛️ Downstream integration point: ${ESB_BASE_URL} (channels: json, xml, csv, api)`);
        setInterval(() => runWorkerThreadInstance("Worker Thread Alpha"), 4000);
        setInterval(() => runWorkerThreadInstance("Worker Thread Beta"), 4500);
        setInterval(() => runHalfOpenProbe(), 2000);
        setInterval(() => reapStaleWorkerMessages(), 5000);
        setInterval(() => reapExpiredMessages(), 5000);
        setInterval(() => runReconciliationEngine(), 3600000);

        if (typeof startFolderWatcher === 'function') {
            startFolderWatcher(ingestFromFolder);
        }
    });
});