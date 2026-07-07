const express = require('express');
const { CanonicalRequest } = require('../../core/canonicalModel');
const validator = require('../../core/validator');
const { routeAndRespond } = require('../../core/router');
const isoGenerator = require('../../core/isoGenerator');

// 1. Import all 5 JSON Adapters
const pfmsJsonFormat1Adapter = require('./adapters/pfmsJsonFormat1Adapter');
const pfmsJsonFormat2Adapter = require('./adapters/pfmsJsonFormat2Adapter');
const cgpsJsonAdapter = require('./adapters/cgpsJsonAdapter');
const sbmJsonAdapter = require('./adapters/sbmJsonAdapter');
const picsJsonAdapter = require('./adapters/picsJsonAdapter');

const router = express.Router();

// 2. Register Adapters in Detection Prioritization Array
const adapters = [
    pfmsJsonFormat1Adapter,
    pfmsJsonFormat2Adapter,
    cgpsJsonAdapter,
    sbmJsonAdapter,
    picsJsonAdapter
];

router.post('/', async (req, res) => {
    try {
        // 3. Dynamically scan incoming payload fingerprint against adapters
        const adapter = adapters.find(a => a.identify(req.body));
        
        if (!adapter) {
            return res.status(400).json({ error: "Unrecognized JSON Payload Layout Pattern Structure" });
        }

        // 4. Transform to unified Enterprise Canonical Model
        const rawCanonical = adapter.toCanonical(req.body);
        const canonicalReq = new CanonicalRequest(rawCanonical);
        
        // 5. System Core Validation Defense
        const validation = validator.validate(canonicalReq);
        if (!validation || validation.valid === false) {
             const errorArray = validation?.missing || validation?.errors || ['Required canonical elements missing'];
             const errorRes = { 
                 status: 'FAILED', 
                 transactionId: 'N/A', 
                 message: `ESB Validation Core Failed. Details: ${errorArray.join(', ')}` 
             };
             return res.status(400).json(adapter.fromCanonicalResponse(errorRes));
        }

        // 6. ISO Target Generation & CBS Processing Link
        const targetPayload = isoGenerator.generateDestinationPayload(canonicalReq);
        const canonicalRes = await routeAndRespond(canonicalReq, targetPayload);

        // 7. Re-map structural response customized back to specific system specification
        const finalJsonOut = adapter.fromCanonicalResponse(canonicalRes);
        res.status(200).json(finalJsonOut);

    } catch (err) {
        res.status(500).json({ error: err.message });
    }
});

module.exports = router;