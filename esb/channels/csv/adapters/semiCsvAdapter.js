module.exports = {
    // Identify: European legacy formats often use semicolons
    identify: (rawText) => rawText.includes(';'),
    
    toCanonical: (rawText) => {
        const parts = rawText.split(';');
        return {
            requestId: parts[0].trim(),
            sourceSystem: 'CSV_SEMI',
            destinationSystem: 'cbs',
            fromAccount: parts[1].trim(),
            toAccount: parts[2].trim(),
            amount: Number(parts[3].trim())
        };
    },

    fromCanonicalResponse: (canRes) => {
        // Output: SUCCESS;TxnID;Message
        return `${canRes.status};${canRes.transactionId};${canRes.message || 'Processed'}`;
    }
};