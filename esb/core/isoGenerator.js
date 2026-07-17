function generateDestinationPayload(canonicalReq) {
    // If your CBS is upgraded to accept XML in the future, 
    // you would return the ISO-20022 XML string here.
    
    // For now, we adapt to what the existing mock-cbs.js expects (JSON)
    if (canonicalReq.destinationSystem === 'cbs') {
        return {
            body: {
                fromAccount: canonicalReq.fromAccount,
                toAccount: canonicalReq.toAccount,
                amount: canonicalReq.amount
            }
        };
    }
    
    // Downstream JSON format for Gov Systems
    return {
        request_id: canonicalReq.requestId,
        from: canonicalReq.fromAccount,
        to: canonicalReq.toAccount,
        amount: canonicalReq.amount,
        transaction_type: canonicalReq.transactionType
    };
}
module.exports = { generateDestinationPayload };