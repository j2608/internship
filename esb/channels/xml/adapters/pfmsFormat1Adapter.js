const { create } = require('xmlbuilder2');

module.exports = {
    identify: (xmlObj) => !!xmlObj.PaymentRequest,
    
    toCanonical: (xmlObj) => ({
        requestId: xmlObj.PaymentRequest.MsgId,
        sourceSystem: 'XML_PFMS_V1',
        destinationSystem: 'cbs', 
        fromAccount: xmlObj.PaymentRequest.SourceAccount,
        toAccount: xmlObj.PaymentRequest.TargetAccount,
        amount: Number(xmlObj.PaymentRequest.TotalAmount)
    }),

    fromCanonicalResponse: (canRes) => {
        return create({ version: '1.0', encoding: 'UTF-8' })
            .ele('PaymentResponse')
                .ele('Status').txt(canRes.status).up()
                .ele('CoreBankingReference').txt(canRes.transactionId).up()
                .ele('Description').txt(canRes.message || 'Processed').up()
            .end({ prettyPrint: true });
    }
};
