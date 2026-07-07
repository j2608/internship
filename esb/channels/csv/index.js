const express = require('express');
const { CanonicalRequest } = require('../../core/canonicalModel');
const validator = require('../../core/validator');
const { routeAndRespond } = require('../../core/router');
const isoGenerator = require('../../core/isoGenerator');

const standardCsvAdapter = require('./adapters/standardCsvAdapter');
const pipeCsvAdapter = require('./adapters/pipeCsvAdapter');
const semiCsvAdapter = require('./adapters/semiCsvAdapter');

const router = express.Router();

// 🚨 CRITICAL: Tell Express to parse incoming CSV as raw text strings
router.use(express.text({ type: 'text/csv' }));

const adapters = [
    standardCsvAdapter,
    pipeCsvAdapter,
    semiCsvAdapter
];

router.post('/', async (req, res) => {
    try {
        // req.body is now a raw string instead of a JSON object
        const rawText = req.body.trim(); 

        const adapter = adapters.find(a => a.identify(rawText));
        
        if (!adapter) {
            return res.status(400).send("ERROR,N/A,Unrecognized CSV Delimiter Format");
        }

        const rawCanonical = adapter.toCanonical(rawText);
        const canonicalReq = new CanonicalRequest(rawCanonical);
        
        const validation = validator.validate(canonicalReq);
        if (!validation || validation.valid === false) {
             const errorArray = validation?.missing || validation?.errors || ['Missing fields'];
             const errorRes = { 
                 status: 'FAILED', 
                 transactionId: 'N/A', 
                 message: `Validation Failed: ${errorArray.join(' ')}` 
             };
             return res.status(400).send(adapter.fromCanonicalResponse(errorRes));
        }

        const targetPayload = isoGenerator.generateDestinationPayload(canonicalReq);
        const canonicalRes = await routeAndRespond(canonicalReq, targetPayload);

        const finalCsvOut = adapter.fromCanonicalResponse(canonicalRes);
        
        // Return as plain text/csv
        res.setHeader('Content-Type', 'text/csv');
        res.status(200).send(finalCsvOut);

    } catch (err) {
        res.status(500).send(`ERROR,N/A,${err.message}`);
    }
});

module.exports = router;