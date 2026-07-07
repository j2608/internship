const express = require("express");
const sql = require("mssql");
const app = express();
const PORT = 4000;

app.use(express.json());

// ==========================================
// 🛠️ CORS CROSS-ORIGIN RESOURCE SHARING
// ==========================================
app.use((req, res, next) => {
    res.setHeader("Access-Control-Allow-Origin", "*");
    res.setHeader("Access-Control-Allow-Methods", "GET, POST, OPTIONS");
    res.setHeader("Access-Control-Allow-Headers", "Content-Type, X-Request-ID");
    if (req.method === "OPTIONS") return res.sendStatus(200);
    next();
});

// ==========================================
// 🗄️ CBSDB SQL SERVER CONNECTION POOL
// ==========================================
// NOTE: uses the same SQL Server instance/credentials as the middleware's
// MiddlewareDB connection, just pointed at CBSDB. Update user/password here
// if CBSDB actually lives under different credentials.
const config = {
    user: "sa",
    password: "Ananya123",
    server: "localhost",
    database: "CBSDB",
    options: { encrypt: false, trustServerCertificate: true }
};

let pool;

async function connectDB() {
    try {
        pool = await sql.connect(config);
        console.log("✅ [CBS] Connected to CBSDB SQL Server Pool");
    } catch (err) {
        console.error("❌ [CBS] Database Initialization Error:", err.message);
        process.exit(1);
    }
}

// ==========================================
// 💸 TRANSACTION TRANSFER GATEWAY
// ==========================================
app.post("/transfer", async (req, res) => {
    const { from, to, amount } = req.body;
    const transferAmount = Number(amount);
    const txnId = req.headers["x-request-id"] || `UNKNOWN-${Date.now()}`;

    console.log(`📥 [CBS API] processing: From Account [${from}] ➡️ To Account [${to}] | Amount: $${transferAmount}`);

    try {
        // 🚀 Strict existence checking. No more generic fallbacks!
        const accountResult = await pool.request()
            .input("from", sql.VarChar, from)
            .query("SELECT Balance FROM Accounts WHERE AccountNo = @from");

        if (accountResult.recordset.length === 0) {
            console.log(`❌ [CBS REJECT] Invalid Account Access: Account "${from}" does not exist.`);

            await pool.request()
                .input("txnId", sql.VarChar, txnId)
                .input("from", sql.VarChar, from)
                .input("to", sql.VarChar, to)
                .input("amount", sql.Decimal(18, 2), transferAmount)
                .query(`
                    INSERT INTO Transactions (TxnId, FromAccount, ToAccount, Amount, Status, Time)
                    VALUES (@txnId, @from, @to, @amount, 'REJECTED', GETDATE());
                `);

            return res.status(422).json({ 
                status: "REJECTED", 
                message: `The account number '${from}' is invalid or does not exist in the CBS directory.` 
            });
        }

        const currentBalance = accountResult.recordset[0].Balance;

        // Balance asset check verification
        if (currentBalance < transferAmount) {
            console.log(`❌ [CBS REJECT] Insufficient Assets inside Account: ${from}. Balance: $${currentBalance}`);

            await pool.request()
                .input("txnId", sql.VarChar, txnId)
                .input("from", sql.VarChar, from)
                .input("to", sql.VarChar, to)
                .input("amount", sql.Decimal(18, 2), transferAmount)
                .query(`
                    INSERT INTO Transactions (TxnId, FromAccount, ToAccount, Amount, Status, Time)
                    VALUES (@txnId, @from, @to, @amount, 'REJECTED', GETDATE());
                `);

            return res.status(422).json({ 
                status: "REJECTED", 
                message: `Insufficient balance inside source account balance pool.` 
            });
        }

        // Deduct transaction amount from ledger + record the transaction atomically
        const updateResult = await pool.request()
            .input("txnId", sql.VarChar, txnId)
            .input("from", sql.VarChar, from)
            .input("to", sql.VarChar, to)
            .input("amount", sql.Decimal(18, 2), transferAmount)
            .query(`
                BEGIN TRANSACTION;
                UPDATE Accounts SET Balance = Balance - @amount WHERE AccountNo = @from;
                INSERT INTO Transactions (TxnId, FromAccount, ToAccount, Amount, Status, Time)
                VALUES (@txnId, @from, @to, @amount, 'SUCCESS', GETDATE());
                SELECT Balance FROM Accounts WHERE AccountNo = @from;
                COMMIT TRANSACTION;
            `);

        const remainingBalance = updateResult.recordset[0].Balance;
        console.log(`✅ [CBS APPROVED] Success! Account Remainder: $${remainingBalance}`);

        return res.status(200).json({ 
            status: "SUCCESS", 
            message: "Settlement complete.",
            remainingBalance: remainingBalance
        });

    } catch (err) {
        console.error("❌ [CBS FATAL] Transfer processing error:", err.message);
        return res.status(500).json({ status: "ERROR", message: "Internal CBS processing error." });
    }
});

// Utility lookup endpoint to read accounts status from dashboard
app.get("/accounts", async (req, res) => {
    try {
        const result = await pool.request().query("SELECT AccountNo, Balance FROM Accounts");
        const accountBalances = {};
        result.recordset.forEach(row => { accountBalances[row.AccountNo] = row.Balance; });
        res.json(accountBalances);
    } catch (err) {
        res.status(500).json({ status: "ERROR", message: err.message });
    }
});

// ==========================================
// 🧾 TRANSACTION LEDGER LOOKUP (for Reconciliation Engine)
// ==========================================
app.get("/transactions", async (req, res) => {
    try {
        const result = await pool.request().query("SELECT TxnId, FromAccount, ToAccount, Amount, Status, Time FROM Transactions ORDER BY Time DESC");
        res.json(result.recordset);
    } catch (err) {
        res.status(500).json({ status: "ERROR", message: err.message });
    }
});

connectDB().then(() => {
    app.listen(PORT, () => {
        console.log(`🏦 Corrected CBS Mock Bank Server Listening securely on Port ${PORT}`);
    });
});