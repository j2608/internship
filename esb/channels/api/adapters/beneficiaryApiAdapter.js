module.exports = {

    identify: (payload) => {

        return (

            payload.beneficiaryAccount &&

            payload.beneficiaryName

        );

    },

    toCanonical: (payload) => ({

        requestId: payload.requestId || "BEN-" + Date.now(),

        sourceSystem: "API_BENEFICIARY",

        destinationSystem: "CBS",

        operation: "ADD_BENEFICIARY",

        customerAccount: payload.customerAccount,

        beneficiaryAccount: payload.beneficiaryAccount,

        beneficiaryName: payload.beneficiaryName,

        ifsc: payload.ifsc,

        bankName: payload.bankName

    }),

    fromCanonicalResponse: (response) => ({

        status: response.status,

        beneficiaryId: response.beneficiaryId,

        message: response.message

    })

};