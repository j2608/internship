module.exports = {
    identify: (obj) => !!obj.grant_id && !!obj.from_acc,
    
    toCanonical: (obj) => ({
        requestId: obj.grant_id,
        sourceSystem: 'JSON_SBM',
        destinationSystem: 'cbs',
        fromAccount: obj.from_acc,
        toAccount: obj.to_acc,
        amount: Number(obj.grant_val)
    }),

    fromCanonicalResponse: (canRes) => ({
        grant_status: canRes.status,
        bank_ref: canRes.transactionId,
        info: canRes.message || 'Grant Credited'
    })
};