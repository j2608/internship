const express = require("express");
const router = express.Router();
const { XMLParser } = require("fast-xml-parser");
const axios = require("axios");

const parser = new XMLParser();

const formatAAdapter = require("./adapters/pfmsFormat1Adapter");
const formatBAdapter = require("./adapters/pfmsFormat2Adapter");
const formatCAdapter = require("./adapters/cgpsAdapter");
const formatDAdapter = require("./adapters/sbmAdapter");
const formatEAdapter = require("./adapters/picsAdapter");

const adapters = [
    formatAAdapter,
    formatBAdapter,
    formatCAdapter,
    formatDAdapter,
    formatEAdapter
];

const findAdapter = (xmlObj) => adapters.find(a => a.identify(xmlObj));

const CBS_URL = "http://localhost:4000/process"; // mock-cbs.js endpoint

router.post("/", async (req, res) => {
    try {
        const rawXml = req.body;

        if (!rawXml || typeof rawXml !== "string") {
            return res.status(400).json({ error: "Empty or invalid XML body" });
        }

        const xmlObj = parser.parse(rawXml);
        const adapter = findAdapter(xmlObj);

        if (!adapter) {
            return res.status(400).json({ error: "No matching adapter found for this payload" });
        }

        const canonical = adapter.toCanonical(xmlObj);
        console.log("Canonical payload:", canonical);

        // Forward to Mock CBS — note the nested "body" wrapper it expects
        const cbsResponse = await axios.post(CBS_URL, { body: canonical });

        console.log("CBS response:", cbsResponse.data);

        // Convert CBS response back into the adapter's expected reply format (XML), if needed
        const finalResponse = adapter.fromCanonicalResponse
            ? adapter.fromCanonicalResponse(cbsResponse.data)
            : cbsResponse.data;

        res.status(200).send(finalResponse);
    } catch (err) {
        console.error("XML channel error:", err.message);
        res.status(500).json({ error: "Internal server error processing XML payload", details: err.message });
    }
});

module.exports = router;