module.exports = {
    identify: (obj) => !!obj.pensionRef && !!obj.sourceAcc,
    
    toCanonical: (obj) => ({
        requestId: obj.pensionRef,
        sourceSystem: 'JSON_CGPS',
        destinationSystem: 'cbs',
        fromAccount: obj.sourceAcc,
        toAccount: obj.beneficiaryAcc,
        amount: Number(obj.amount)
    }),

    fromCanonicalResponse: (canRes) => ({
        pensionStatus: canRes.status,
        txnRef: canRes.transactionId,
        narration: canRes.message || 'Pension Settled'
    })
};