const express = require('express');
const sql = require('mssql');
const { CanonicalRequest } = require('../../core/canonicalModel');
const validator = require('../../core/validator');
const { routeAndRespond } = require('../../core/router');
const isoGenerator = require('../../core/isoGenerator');

const standardCsvAdapter = require('./adapters/standardCsvAdapter');
const pipeCsvAdapter = require('./adapters/pipeCsvAdapter');
const semiCsvAdapter = require('./adapters/semiCsvAdapter');

const router = express.Router();
router.use(express.text({ type: 'text/csv' }));

const adapters = [standardCsvAdapter, pipeCsvAdapter, semiCsvAdapter];

router.post('/', async (req, res) => {
    const crypto = require('crypto');
    const transactionId = crypto.randomUUID();
    const pool = req.pool;
    const routingKey = req.headers['x-routing-key'] || 'csv.inbound';
    const targetSystem = req.headers['x-target-system'] || 'cbs';

    try {
        const rawText = (req.body || '').trim();
        const adapter = adapters.find(a => a.identify(rawText));

        if (!adapter) {
            const ackError = `ACK,${transactionId},RECEIVED\nERROR,${transactionId},Unrecognized CSV Delimiter Format`;
            res.setHeader('Content-Type', 'text/csv');
            res.setHeader('X-Transaction-ID', transactionId);
            res.setHeader('X-Status', 'FAILED');
            return res.status(400).send(ackError);
        }

        const rawCanonical = adapter.toCanonical(rawText);
        const canonicalReq = new CanonicalRequest(rawCanonical);
        const requestId = canonicalReq.requestId || transactionId;

        res.setHeader('X-Transaction-ID', transactionId);
        res.setHeader('X-ACK-Status', 'RECEIVED');
        res.setHeader('X-ACK-Timestamp', new Date().toISOString());

        const validation = validator.validate(canonicalReq);
        if (!validation || validation.valid === false) {
            const errorArray = validation?.missing || validation?.errors || ['Missing fields'];
            const errorRes = {
                status: 'FAILED',
                transactionId,
                message: `Validation Failed: ${errorArray.join(' ')}`
            };
            const errorCsv = adapter.fromCanonicalResponse(errorRes);

            if (pool) {
                await pool.request()
                    .input('request_id', sql.VarChar, requestId)
                    .input('routing_key', sql.VarChar, routingKey)
                    .input('payload', sql.NVarChar, JSON.stringify(canonicalReq))
                    .input('error_message', sql.NVarChar, errorRes.message)
                    .input('target_system', sql.VarChar, targetSystem)
                    .query(`
                        INSERT INTO dead_letter_messages (request_id, routing_key, payload, error_message, target_system)
                        VALUES (@request_id, @routing_key, @payload, @error_message, @target_system);
                    `);
            }

            res.setHeader('Content-Type', 'text/csv');
            res.setHeader('X-Status', 'VALIDATION_FAILED');
            return res.status(400).send(`ACK,${transactionId},RECEIVED\n${errorCsv}`);
        }

        const targetPayload = isoGenerator.generateDestinationPayload(canonicalReq);

        if (pool) {
            const targetAccount = canonicalReq.fromAccount || 'GENERIC_ACC';
            const payloadJson = JSON.stringify({
                request_id: requestId,
                from: canonicalReq.fromAccount,
                to: canonicalReq.toAccount,
                amount: canonicalReq.amount,
                source_system: canonicalReq.sourceSystem,
                target_system: targetSystem
            });

            await pool.request()
                .input('request_id', sql.VarChar, requestId)
                .input('routing_key', sql.VarChar, routingKey)
                .input('payload', sql.NVarChar, payloadJson)
                .input('account_number', sql.VarChar, targetAccount)
                .input('target_system', sql.VarChar, targetSystem)
                .input('ttlSeconds', sql.Int, 3600)
                .query(`
                    BEGIN TRANSACTION;
                    DECLARE @NextSeq INT;
                    SELECT @NextSeq = ISNULL(MAX(account_sequence_id), 0) + 1 FROM messages WITH (UPDLOCK, HOLDLOCK) WHERE account_number = @account_number;
                    INSERT INTO messages (request_id, routing_key, payload, status, retry_count, priority, account_number, account_sequence_id, target_system, workflow_stage, created_at, updated_at, expires_at)
                    VALUES (@request_id, @routing_key, @payload, 'PENDING', 0, 5, @account_number, @NextSeq, @target_system, 'RECEIVED', GETDATE(), GETDATE(), DATEADD(SECOND, @ttlSeconds, GETDATE()));
                    COMMIT TRANSACTION;
                `);

            try {
                await pool.request()
                    .input('request_id', sql.VarChar, requestId)
                    .query(`UPDATE messages SET status = 'PROCESSING', workflow_stage = 'CALLING_CBS', locked_by = 'CSV_GATEWAY', updated_at = GETDATE() WHERE request_id = @request_id`);
            } catch (reserveErr) {
                console.error('❌ [CSV] Failed to reserve message:', reserveErr.message);
            }
        }

        const canonicalRes = await routeAndRespond(canonicalReq, targetPayload);
        canonicalRes.transactionId = transactionId;
        const finalCsvOut = adapter.fromCanonicalResponse(canonicalRes);

        let queuedMessageId = null;
        try {
            const queuedResult = await pool.request()
                .input('request_id', sql.VarChar, requestId)
                .query(`SELECT TOP 1 id FROM messages WHERE request_id = @request_id ORDER BY id DESC`);
            queuedMessageId = queuedResult.recordset[0]?.id || null;
        } catch (lookupErr) { }

        if (pool) {
            await pool.request()
                .input('original_id', sql.Int, queuedMessageId)
                .input('request_id', sql.VarChar, requestId)
                .input('payload', sql.NVarChar, JSON.stringify(canonicalReq))
                .input('cbs_response', sql.NVarChar, JSON.stringify(canonicalRes))
                .input('target_system', sql.VarChar, targetSystem)
                .query(canonicalRes.status === 'SUCCESS' ? `
                    BEGIN TRANSACTION;
                    INSERT INTO processed_messages (original_message_id, request_id, payload, cbs_response, target_system, processed_at)
                    VALUES (@original_id, @request_id, @payload, @cbs_response, @target_system, GETDATE());
                    UPDATE messages SET status = 'COMPLETED', workflow_stage = 'COMPLETED', updated_at = GETDATE(), locked_by = NULL WHERE request_id = @request_id;
                    COMMIT TRANSACTION;
                ` : `
                    BEGIN TRANSACTION;
                    INSERT INTO dead_letter_messages (original_message_id, request_id, routing_key, payload, error_message, target_system)
                    VALUES (@original_id, @request_id, 'csv.inbound', @payload, @cbs_response, @target_system);
                    UPDATE messages SET status = 'DLQ', workflow_stage = 'DLQ', updated_at = GETDATE(), locked_by = NULL WHERE request_id = @request_id;
                    COMMIT TRANSACTION;
                `);
        }

        res.setHeader('Content-Type', 'text/csv');
        res.setHeader('X-Status', canonicalRes.status || 'SUCCESS');
        res.setHeader('X-Processing-Complete', new Date().toISOString());
        return res.status(200).send(`ACK,${transactionId},RECEIVED\n${finalCsvOut}`);
    } catch (err) {
        const errorResponse = `ACK,${transactionId},RECEIVED\nERROR,${transactionId},${err.message}`;
        res.setHeader('Content-Type', 'text/csv');
        res.setHeader('X-Status', 'ERROR');
        res.setHeader('X-Transaction-ID', transactionId);
        return res.status(500).send(errorResponse);
    }
});

module.exports = router;
