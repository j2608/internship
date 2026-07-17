const express = require('express');
const sql = require('mssql');

const jsonChannel = require('./channels/json');
const xmlChannel = require('./channels/xml');
const csvChannel = require('./channels/csv');
const apiRouter = require('./channels/api/index');

const app = express();

// ---- Database connection config ----
// TODO: replace these with your actual SQL Server details
const dbConfig = {
    user: 'sa',
    password: 'Ananya123',
    server: 'localhost',        // or 'localhost\\SQLEXPRESS' if using a named instance
    database: 'middlewareDB',
    options: {
        encrypt: false,               // true if using Azure SQL
        trustServerCertificate: true
    }
};

let pool;

sql.connect(dbConfig)
    .then((connectedPool) => {
        pool = connectedPool;
        console.log('✅ Connected to SQL Server');
    })
    .catch((err) => {
        console.error('❌ DB connection failed:', err.message);
    });

// ---- Attach pool to every incoming request ----
app.use((req, res, next) => {
    req.pool = pool;
    next();
});

// ---- Body parsers ----
app.use(express.json());
app.use(express.text({ type: ['application/xml', 'text/xml', 'text/csv', 'application/api'] }));

// ---- Routes ----
app.use('/api', apiRouter);
app.use('/channel/json', jsonChannel);
app.use('/channel/xml', xmlChannel);
app.use('/channel/csv', csvChannel);
app.use('/channel/api', apiRouter);

const PORT = 4200;
app.listen(PORT, () => {
    console.log(`🚀 Synchronous ESB Layer running on port ${PORT}`);
});