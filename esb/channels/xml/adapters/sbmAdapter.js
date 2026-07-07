const { create } = require('xmlbuilder2');

module.exports = {
    identify: (xmlObj) => !!xmlObj.SanitationGrant,
    
    toCanonical: (xmlObj) => ({
        requestId: xmlObj.SanitationGrant.GrantID,
        sourceSystem: 'XML_SBM',
        destinationSystem: 'cbs', 
        fromAccount: xmlObj.SanitationGrant.NodalAgencyAcc,
        toAccount: xmlObj.SanitationGrant.BeneficiaryAcc,
        amount: Number(xmlObj.SanitationGrant.GrantAmount)
    }),

    fromCanonicalResponse: (canRes) => {
        return create({ version: '1.0', encoding: 'UTF-8' })
            .ele('GrantReceipt')
                .ele('Result').txt(canRes.status).up()
                .ele('Reference').txt(canRes.transactionId).up()
                .ele('Details').txt(canRes.message || 'Processed').up()
            .end({ prettyPrint: true });
    }
};