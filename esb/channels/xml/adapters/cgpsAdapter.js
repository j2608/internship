const { create } = require('xmlbuilder2');

module.exports = {
    identify: (xmlObj) => !!xmlObj.PensionTransfer,
    
    toCanonical: (xmlObj) => ({
        requestId: xmlObj.PensionTransfer.TxnRef,
        sourceSystem: 'XML_CGPS',
        destinationSystem: 'cbs', 
        fromAccount: xmlObj.PensionTransfer.TreasuryAcc,
        toAccount: xmlObj.PensionTransfer.PensionerAcc,
        amount: Number(xmlObj.PensionTransfer.Value)
    }),

    fromCanonicalResponse: (canRes) => {
        return create({ version: '1.0', encoding: 'UTF-8' })
            .ele('PensionReceipt')
                .ele('State').txt(canRes.status).up()
                .ele('BankTxnId').txt(canRes.transactionId).up()
                .ele('Note').txt(canRes.message || 'Processed').up()
            .end({ prettyPrint: true });
    }
};