// ======================================
// ESB Transformer
// ======================================
// Converts data from any adapter into the
// Enterprise Canonical Model
// ======================================

const CanonicalModel = require("./canonicalModel");

module.exports = {

    transform(data) {

        const message = new CanonicalModel();

        message.requestId = data.requestId;

        message.sourceSystem = data.sourceSystem;

        message.destinationSystem = data.destinationSystem;

        message.channel = data.channel;

        message.transactionType = data.transactionType;

        message.fromAccount = data.fromAccount;

        message.toAccount = data.toAccount;

        message.amount = Number(data.amount);

        message.currency = data.currency || "INR";

        message.ifsc = data.ifsc || "";

        message.remarks = data.remarks || "";

        message.priority = data.priority || "NORMAL";

        message.status = "READY";

        return message;

    }

};