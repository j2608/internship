module.exports = {
    identify: (obj) => !!obj.txnId && !!obj.debitAccount,
    
    toCanonical: (obj) => ({
        requestId: obj.txnId,
        sourceSystem: 'JSON_PFMS_V1',
        destinationSystem: 'cbs',
        fromAccount: obj.debitAccount,
        toAccount: obj.creditAccount,
        amount: Number(obj.txnAmount)
    }),

    fromCanonicalResponse: (canRes) => ({
        pfmsStatus: canRes.status,
        cbsReference: canRes.transactionId,
        details: canRes.message || 'Processed Successfully'
    })
};