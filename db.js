const sql = require("mssql");

const config = {
    user: "sa",
    password: "Ananya123",
    server: "LAPTOP-TGFR10UJ",
    database: "MiddlewareDB",
    options: {
        encrypt: false,
        trustServerCertificate: true
    }
};

async function connectDB() {
    try {
        console.log("Trying to connect to SQL Server...");

        await sql.connect(config);

        console.log("Connected to SQL Server");
    } catch (err) {
        console.log("Database Connection Error:");
        console.log(err);
    }
}

module.exports = { sql, connectDB };