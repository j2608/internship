const { create } = require('xmlbuilder2');

module.exports = {
    // Looks for lowercase/snake_case tags specific to PICS
    identify: (xmlObj) => !!xmlObj.Disbursement,
    
    toCanonical: (xmlObj) => ({
        requestId: xmlObj.Disbursement.txn_id,
        sourceSystem: 'XML_PICS',
        destinationSystem: 'cbs', 
        fromAccount: xmlObj.Disbursement.sender,
        toAccount: xmlObj.Disbursement.receiver,
        amount: Number(xmlObj.Disbursement.sum)
    }),

    fromCanonicalResponse: (canRes) => {
        return create({ version: '1.0', encoding: 'UTF-8' })
            .ele('DisbursementResponse')
                .ele('status').txt(canRes.status).up()
                .ele('cbs_id').txt(canRes.transactionId).up()
                .ele('msg').txt(canRes.message || 'Processed').up()
            .end({ prettyPrint: true });
    }
};