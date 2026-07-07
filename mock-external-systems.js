const express = require("express");
const app = express();
app.use(express.json());
const { XMLParser } = require("fast-xml-parser");
const { create } = require("xmlbuilder2");
app.use(express.text({
    type: ["application/xml", "text/xml"]
}));

const xmlParser = new XMLParser({
    ignoreAttributes: false
});
const PORT = 4100;
// ==========================================
// XML HELPERS
// ==========================================

function parsePfmsXml(xml) {
    const obj = xmlParser.parse(xml);

    const req = obj.PFMSPaymentRequest;

    return {
        request_id: req.RequestId,
        from: "GOV_PFMS",
        to: req.Beneficiary.AccountNumber,
        amount: Number(req.Payment.Amount),
        transaction_type: req.Payment.TransactionType
    };
}

function buildPfmsXmlResponse(txnId, amount) {

    return create({ version: "1.0" })
        .ele("PFMSPaymentResponse")

        .ele("TransactionId")
        .txt(txnId)
        .up()

        .ele("Status")
        .txt("SUCCESS")
        .up()

        .ele("ProcessedAmount")
        .txt(String(amount))
        .up()

        .ele("ProcessedTime")
        .txt(new Date().toISOString())
        .up()

        .end({
            prettyPrint: true
        });

}
// XML body support

// ==========================================
// 🏛️ GOV SYSTEMS CATALOG
// ==========================================
// Mirrors GOV_SYSTEMS in server.js exactly — supportsNeft/supportsInterbank
// flags must match on both sides, since server.js validates transaction
// type at /send intake AND this mock re-validates it at /transfer (defense
// in depth, same pattern as a real downstream would apply).
const GOV_SYSTEMS = {
    "pfms-pao": { name: "PFMS PAO", supportsInterbank: true, supportsNeft: true },
    "nefms-pmkisan": { name: "NeFMS & PM Kisan", supportsInterbank: true, supportsNeft: false },
    "pfms-2": { name: "PFMS 2.0", supportsInterbank: true, supportsNeft: false },
    "cgps": { name: "CGPS", supportsInterbank: true, supportsNeft: true },
    "sbm": { name: "SBM", supportsInterbank: true, supportsNeft: false },
    "pics": { name: "PICS", supportsInterbank: true, supportsNeft: false },
    "sbms": { name: "SBMS", supportsInterbank: true, supportsNeft: true }
};

// In-memory per-system transaction ledger. Populated by successful
// /:slug/transfer calls, read back by /:slug/transactions — which is what
// server.js's reconciliation engine polls. TxnId is set to the caller's
// X-Request-ID so it lines up symmetrically with request_id on the
// middleware side (same convention as your CBS mock, per the comment in
// server.js: "TxnId maps symmetrically to our request_id").
const ledger = {};
Object.keys(GOV_SYSTEMS).forEach(slug => { ledger[slug] = []; });

// Per-system simulated outage toggle, so you can manually drive the gov
// circuit breaker OPEN/HALF-OPEN/CLOSED during testing without needing to
// actually kill this process.
const outageState = {};
Object.keys(GOV_SYSTEMS).forEach(slug => { outageState[slug] = false; });

function requireKnownSlug(req, res, next) {
    const { slug } = req.params;
    if (!GOV_SYSTEMS[slug]) {
        return res.status(404).json({ error: `Unknown gov system: ${slug}` });
    }
    next();
}

// ==========================================
// 🏥 GET /systems — overall reachability check
// ==========================================
// Polled every 1.5s by armGovHealthProber() in server.js. As long as this
// process is up and responding, the gov breaker can move OPEN -> HALF-OPEN.
// (Per-system outages below are surfaced in the response but don't affect
// this endpoint's own 200 OK — an individual gov system being "down" is a
// business-level 503 on its own /transfer route, not a process-level outage
// of this whole mock service.)
app.get("/systems", (req, res) => {
    res.json(Object.entries(GOV_SYSTEMS).map(([slug, def]) => ({
        slug,
        name: def.name,
        status: outageState[slug] ? "DOWN" : "UP",
        supports_interbank: def.supportsInterbank,
        supports_neft: def.supportsNeft
    })));
});

// ==========================================
// 💸 POST /:slug/transfer — the real transaction endpoint
// ==========================================
// Reads X-Request-ID and X-Transaction-Type headers exactly as
// callGovSystemTransferApi() in server.js sends them.
app.post("/:slug/transfer", requireKnownSlug, (req, res) => {
    const { slug } = req.params;
    const systemDef = GOV_SYSTEMS[slug];
    const requestId = req.header("X-Request-ID");
    const transactionType = (req.header("X-Transaction-Type") || "INTERBANK").toUpperCase();
   let from;
let to;
let amount;

if (
    slug === "pfms-pao" &&
    req.headers["content-type"] &&
    req.headers["content-type"].includes("xml")
) {

    const canonical = parsePfmsXml(req.body);

    from = canonical.from;
    to = canonical.to;
    amount = canonical.amount;

}
else {

    from = req.body.from;
    to = req.body.to;
    amount = req.body.amount;

}

    if (outageState[slug]) {
        // Simulated downstream outage — the gov circuit breaker in
        // server.js will see this as a failed call (counts toward opening
        // the breaker, same as a real network failure would).
        return res.status(503).json({ error: `${systemDef.name} is currently unreachable (simulated outage).` });
    }

    if (transactionType === "NEFT" && !systemDef.supportsNeft) {
        return res.status(422).json({ message: `${systemDef.name} does not support NEFT transactions.` });
    }
    if (transactionType === "INTERBANK" && !systemDef.supportsInterbank) {
        return res.status(422).json({ message: `${systemDef.name} does not support Interbank transactions.` });
    }

    if (!from || !to || amount === undefined || amount === null || isNaN(Number(amount)) || Number(amount) <= 0) {
        return res.status(422).json({ message: "Invalid transfer payload: 'from', 'to', and a positive 'amount' are required." });
    }

    // Small random business-rejection rate so the DLQ / reprocess flow has
    // something real to exercise during testing (same idea as a mock-cbs.js
    // would typically do). Tune or remove as you like.
    if (Math.random() < 0.05) {
        return res.status(422).json({ message: `${systemDef.name} rejected the transaction: insufficient funds (simulated).` });
    }

    const record = {
        TxnId: requestId || `AUTO-${slug.toUpperCase()}-${Date.now()}`,
        FromAccount: String(from),
        ToAccount: String(to),
        Amount: Number(amount),
        Status: "SUCCESS",
        TransactionType: transactionType,
        Time: new Date().toISOString()
    };
    ledger[slug].push(record);

   if (slug === "pfms-pao") {

    const xml = buildPfmsXmlResponse(
        record.TxnId,
        record.Amount
    );

    res.type("application/xml");

    return res.send(xml);

}

res.json({

    status: "SUCCESS",

    txn_id: record.TxnId,

    system: systemDef.name,

    message: `Transfer completed via ${systemDef.name}.`

});
});

// ==========================================
// 📜 GET /:slug/transactions — per-system transaction history
// ==========================================
// Polled by server.js's reconciliation engine (fetchGovTransactionRecords)
// to compare against processed_messages.
app.get("/:slug/transactions", requireKnownSlug, (req, res) => {
    res.json(ledger[req.params.slug]);
});

// ==========================================
// 🛠️ ADMIN: manually toggle an outage for breaker testing
// ==========================================
// Not called by server.js — these are for YOU to drive test scenarios,
// e.g. curl -X POST localhost:4100/admin/pics/outage, watch the gov
// breaker in server.js's logs go OPEN, then curl .../restore and watch the
// half-open probe bring it back to CLOSED.
app.post("/admin/:slug/outage", requireKnownSlug, (req, res) => {
    outageState[req.params.slug] = true;
    res.json({ message: `Simulated outage started for ${req.params.slug}.` });
});

app.post("/admin/:slug/restore", requireKnownSlug, (req, res) => {
    outageState[req.params.slug] = false;
    res.json({ message: `${req.params.slug} restored to healthy.` });
});

// Reset a system's in-memory transaction ledger (handy between test runs).
app.post("/admin/:slug/reset-ledger", requireKnownSlug, (req, res) => {
    ledger[req.params.slug] = [];
    res.json({ message: `Ledger cleared for ${req.params.slug}.` });
});

app.listen(PORT, () => {
    console.log(`🏛️ Mock Gov Systems Service running on port ${PORT}`);
    console.log(`   Systems: ${Object.keys(GOV_SYSTEMS).join(", ")}`);
    console.log(`   GET  /systems`);
    console.log(`   POST /:slug/transfer`);
    console.log(`   GET  /:slug/transactions`);
    console.log(`   POST /admin/:slug/outage | /admin/:slug/restore | /admin/:slug/reset-ledger`);
});