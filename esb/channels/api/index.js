const express = require("express");
const router = express.Router();
const axios = require("axios");
const paymentApiAdapter = require("./adapters/paymentApiAdapter");


const adapters = [paymentApiAdapter];

router.post("/", async (req, res) => {
    let payload = req.body;

    if (typeof payload === "string") {
        try { payload = JSON.parse(payload); } catch (e) { 
            return res.status(400).json({ status: "FAILED", message: "Invalid JSON format" }); 
        }
    }

    for (const adapter of adapters) {
        if (adapter.identify(payload)) {
            const canonical = adapter.toCanonical(payload);
            
            console.log("🚀 SENDING TO CBS:", JSON.stringify(canonical, null, 2));
            
            try {
                // Pointing to the exact endpoint the CBS now expects
                const cbsResponse = await axios.post("http://localhost:4000/process", canonical);
                
                return res.json({
                    status: "SUCCESS",
                    cbs_transaction_id: cbsResponse.data.transactionId || "CBS-PROCESSED",
                    message: "Transaction successfully committed by CBS",
                    raw_cbs_response: cbsResponse.data
                });
                
            } catch (cbsError) {
                console.error("❌ CBS Connection Refused:", cbsError.message);
                return res.status(502).json({
                    status: "FAILED",
                    message: "Core Banking System is currently unreachable or rejected the request",
                    details: cbsError.message
                });
            }
        }
    }

    return res.status(400).json({ 
        status: "FAILED", 
        error: "Unrecognized JSON Payload Layout Pattern Structure" 
    });
});

module.exports = router;