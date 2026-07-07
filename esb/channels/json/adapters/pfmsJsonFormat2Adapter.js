module.exports = {
    identify: (obj) => !!obj.meta && !!obj.meta.id && !!obj.transfer,
    
    toCanonical: (obj) => ({
        requestId: obj.meta.id,
        sourceSystem: 'JSON_PFMS_V2',
        destinationSystem: 'cbs',
        fromAccount: obj.transfer.source,
        toAccount: obj.transfer.target,
        amount: Number(obj.transfer.value)
    }),

    fromCanonicalResponse: (canRes) => ({
        receipt: {
            status: canRes.status,
            ref: canRes.transactionId,
            msg: canRes.message || 'Processed Successfully'
        }
    })
};