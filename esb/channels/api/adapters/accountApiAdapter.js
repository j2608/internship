module.exports = {

    identify: (payload) => {

        return payload.accountNumber && payload.customerName;

    },

    toCanonical: (payload) => ({

        requestId: payload.requestId || "ACC-" + Date.now(),

        sourceSystem: "API_ACCOUNT",

        destinationSystem: "CBS",

        operation: "ACCOUNT_CREATION",

        accountNumber: payload.accountNumber,

        customerName: payload.customerName,

        accountType: payload.accountType,

        mobile: payload.mobile,

        aadhaar: payload.aadhaar

    }),

    fromCanonicalResponse: (response) => ({

        status: response.status,

        accountNumber: response.accountNumber,

        message: response.message

    })

};