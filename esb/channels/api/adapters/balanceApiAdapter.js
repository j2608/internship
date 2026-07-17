module.exports = {

    identify: (payload) => {

        return payload.accountNumber && payload.balanceInquiry;

    },

    toCanonical: (payload) => ({

        requestId: payload.requestId || "BAL-" + Date.now(),

        sourceSystem: "API_BALANCE",

        destinationSystem: "CBS",

        operation: "BALANCE_INQUIRY",

        accountNumber: payload.accountNumber

    }),

    fromCanonicalResponse: (response) => ({

        status: response.status,

        availableBalance: response.balance,

        currency: response.currency,

        message: response.message

    })

};