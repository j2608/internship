module.exports = {
    identify: (obj) => !!obj.sysId && !!obj.payer,
    
    toCanonical: (obj) => ({
        requestId: obj.sysId,
        sourceSystem: 'JSON_PICS',
        destinationSystem: 'cbs',
        fromAccount: obj.payer,
        toAccount: obj.payee,
        amount: Number(obj.total)
    }),

    fromCanonicalResponse: (canRes) => ({
        status: canRes.status,
        cbsId: canRes.transactionId,
        msg: canRes.message || 'Disbursed'
    })
};