module.exports = {
    // 1. Identify if this payload belongs to this adapter
    identify: (payload) => {
        return (
            payload.from &&
            payload.to &&
            payload.amount
        );
    },

    // 2. Transform the incoming JSON into the strict CBS nested format
    toCanonical: (payload) => ({
        header: {
            requestId: payload.requestId || "PAY-" + Date.now(),
            sourceSystem: "API_PAYMENT",
            timestamp: new Date().toISOString()
        },
        body: {
            fromAccount: payload.from,
            toAccount: payload.to,
            amountDetails: {
                value: Number(payload.amount),
                currency: payload.currency || "INR"
            },
            transactionDetails: {
                type: payload.transactionType || "NEFT",
                remarks: payload.remarks || ""
            }
        }
    }),

    // 3. Normalize the response back to a clean status format
    fromCanonicalResponse: (response) => ({
        status: response.status || "SUCCESS",
        transactionId: response.transactionId || "N/A",
        message: response.message || "Processed"
    })
};