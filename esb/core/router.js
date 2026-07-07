const axios = require('axios');
const { CanonicalResponse } = require('./canonicalModel');

// Ensure this matches exactly where your Mock CBS is running
const CBS_BASE_URL = 'http://localhost:4000';

async function routeAndRespond(canonicalReq, targetPayload) {
    // 🚦 OVERRIDE: Force ALL traffic to the CBS transfer endpoint
    const targetUrl = `${CBS_BASE_URL}/transfer`;

    const headers = { 'X-Request-ID': canonicalReq.requestId };
    if (typeof targetPayload === 'string') {
        headers['Content-Type'] = 'application/xml';
    } else {
        headers['Content-Type'] = 'application/json';
    }

    try {
        console.log(`[ESB Router] OVERRIDE ACTIVE: Forcing dispatch to ${targetUrl}`);
        const response = await axios.post(targetUrl, targetPayload, { headers, timeout: 5000 });
        
        return new CanonicalResponse(
            response.data.status || 'SUCCESS',
            response.data.txn_id || response.data.transactionId || 'TXN_UNKNOWN',
            response.data.message || 'Settlement Processed Successfully'
        );
    } catch (err) {
        const errStatus = err.response?.status === 422 ? 'REJECTED' : 'FAILED';
        const errMsg = err.response?.data?.message || err.message || 'Connection to CBS failed';
        
        console.error(`❌ [ESB Router Error] Target: ${targetUrl} | Reason: ${errMsg}`);
        
        return new CanonicalResponse(errStatus, 'N/A', errMsg);
    }
}

module.exports = { routeAndRespond };