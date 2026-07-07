class CanonicalRequest {
    constructor(data) {
        this.requestId = data.requestId;
        this.sourceSystem = data.sourceSystem;
        this.destinationSystem = data.destinationSystem;
        this.transactionType = data.transactionType || 'INTERBANK';
        this.fromAccount = data.fromAccount;
        this.toAccount = data.toAccount;
        this.amount = Number(data.amount);
        this.currency = data.currency || 'INR';
    }
}

class CanonicalResponse {
    constructor(status, transactionId, message, balance) {
        this.status = status;               // SUCCESS | REJECTED | FAILED
        this.transactionId = transactionId; // The reference ID back from CBS or Gov System
        this.message = message;             // Clear text reason or confirmation message
        this.balance = balance || null;
    }
}

module.exports = { CanonicalRequest, CanonicalResponse };