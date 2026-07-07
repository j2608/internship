const { create } = require('xmlbuilder2');

module.exports = {
    identify: (xmlObj) => !!xmlObj.FundTransferV2,
    
    toCanonical: (xmlObj) => ({
        requestId: xmlObj.FundTransferV2.Header.RefID,
        sourceSystem: 'XML_PFMS_V2',
        destinationSystem: 'cbs',
        fromAccount: xmlObj.FundTransferV2.Body.DebitAcc,
        toAccount: xmlObj.FundTransferV2.Body.CreditAcc,
        amount: Number(xmlObj.FundTransferV2.Body.Amount)
    }),

    fromCanonicalResponse: (canRes) => {
        return create({ version: '1.0', encoding: 'UTF-8' })
            .ele('FundTransferReceipt')
                .ele('TxnStatus').txt(canRes.status).up()
                .ele('BankTxnId').txt(canRes.transactionId).up()
                .ele('Message').txt(canRes.message || 'Processed').up()
            .end({ prettyPrint: true });
    }
};