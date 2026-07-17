const express = require('express');
const app = express();
const PORT = 4000;

app.use(express.json());

// Simulated account balances
const accountBalances = {
    "ACC789": 1000,   // low balance, will fail for amount=5000
    "ACC111": 100000, // high balance, will succeed
};

app.post('/process', (req, res) => {
    console.log("📥 CBS received transaction:", JSON.stringify(req.body, null, 2));

    const body = req.body.body;

    if (!body || !body.fromAccount || !body.toAccount || typeof body.amount !== 'number') {
        return res.status(400).json({
            status: "REJECTED",
            message: "Invalid payload structure"
        });
    }

    const balance = accountBalances[body.fromAccount];

    if (balance === undefined) {
        return res.status(404).json({
            status: "REJECTED",
            message: `Unknown account: ${body.fromAccount}`
        });
    }

    if (balance < body.amount) {
        return res.status(422).json({
            status: "REJECTED",
            message: `Insufficient balance. Available: ${balance}, Requested: ${body.amount}`
        });
    }

    // Simulate deduction
    accountBalances[body.fromAccount] -= body.amount;

    return res.status(200).json({
        status: "COMMITTED",
        transactionId: "TXN-" + Math.floor(Math.random() * 1000000),
        timestamp: new Date().toISOString()
    });
});

app.listen(PORT, () => {
    console.log(`🏦 Mock CBS is running on http://localhost:${PORT}`);
});