const express = require('express');
const { XMLParser } = require('fast-xml-parser'); 
const { CanonicalRequest } = require('../../core/canonicalModel');
const validator = require('../../core/validator');
const { routeAndRespond } = require('../../core/router');
const isoGenerator = require('../../core/isoGenerator');

// 1. Import all 5 Adapters
const pfmsFormat1Adapter = require('./adapters/pfmsFormat1Adapter');
const pfmsFormat2Adapter = require('./adapters/pfmsFormat2Adapter');
const cgpsAdapter = require('./adapters/cgpsAdapter');
const sbmAdapter = require('./adapters/sbmAdapter');
const picsAdapter = require('./adapters/picsAdapter');

// 👇 Declared exactly ONE time
const router = express.Router();
const parser = new XMLParser({ ignoreAttributes: false });

// 2. Load them into the routing array
const adapters = [
    pfmsFormat1Adapter, 
    pfmsFormat2Adapter, 
    cgpsAdapter, 
    sbmAdapter, 
    picsAdapter
];

router.post('/', async (req, res) => {
    try {
        const xmlObj = parser.parse(req.body);
        
        // 3. Find the adapter that understands this specific XML
        const adapter = adapters.find(a => a.identify(xmlObj));
        
        if (!adapter) {
            return res.status(400).send("<Error>Unrecognized XML Document Structure Layout</Error>");
        }

        // 4. Transform to Canonical Model
        const rawCanonical = adapter.toCanonical(xmlObj);
        const canonicalReq = new CanonicalRequest(rawCanonical);
        
        // 5. Validate
        const validation = validator.validate(canonicalReq);
        if (!validation || validation.valid === false) {
             // Safely fallback whether your validator uses .missing, .errors, or just fails
             const errorArray = validation?.missing || validation?.errors || ['Required fields missing or invalid format'];
             
             const errorRes = { 
                 status: 'FAILED', 
                 transactionId: 'N/A', 
                 message: `ESB Validation Core Failed. Details: ${errorArray.join(', ')}` 
             };
             return res.status(400).send(adapter.fromCanonicalResponse(errorRes));
        }

        // 6. Generate Payload & Route
        const targetPayload = isoGenerator.generateDestinationPayload(canonicalReq);
        const canonicalRes = await routeAndRespond(canonicalReq, targetPayload);

        // 7. Send the formatted XML receipt back to the client
        const finalXml = adapter.fromCanonicalResponse(canonicalRes);
        res.type('application/xml').send(finalXml);

    } catch (err) {
        res.status(500).send(`<Error>${err.message}</Error>`);
    }
});

module.exports = router;