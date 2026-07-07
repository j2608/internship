function validate(canonicalMessage) {
    const required = ['requestId', 'fromAccount', 'toAccount', 'amount', 'destinationSystem'];
    const missing = required.filter(field => !canonicalMessage[field]);

    if (missing.length > 0) {
        throw new Error(`ESB Validation Core Failed. Missing fields: ${missing.join(', ')}`);
    }
    if (isNaN(canonicalMessage.amount) || canonicalMessage.amount <= 0) {
        throw new Error('ESB Validation Core Failed. Amount must be a positive numeric value.');
    }
    return true;
}

module.exports = { validate };