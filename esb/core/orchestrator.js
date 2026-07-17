// core/Orchestrator.js
const sql = require('mssql');
const stepsRegistry = require('../steps/registry'); // Your individual step files

class Orchestrator {
    constructor(dbPool) {
        this.dbPool = dbPool;
    }

    // The sequential order of your pipeline
    static PIPELINE_STAGES = [
        'QUEUED', 'ESB_ENTRY', 'VALIDATION', 'TRANSFORMATION', 
        'ROUTING', 'EXTERNAL_CBS', 'RESPONSE_PROCESSING', 'DATABASE_UPDATE', 'COMPLETED'
    ];

    async run(requestId) {
        let isRunning = true;

        while (isRunning) {
            // 1. Fetch current state from your specific schema
            const state = await this.fetchExecutionState(requestId);

            // 2. Safe Halt Evaluation
            if (['PAUSED', 'STOPPED', 'FAILED', 'COMPLETED'].includes(state.status)) {
                console.log(`[Engine] Halt condition met for ${requestId}: ${state.status}`);
                break;
            }

            if (state.status === 'PAUSING') {
                await this.dbPool.query(`
                    UPDATE workflow_execution 
                    SET status = 'PAUSED', paused_at = GETDATE() 
                    WHERE request_id = '${requestId}'
                `);
                console.log(`[Engine] Safely paused ${requestId}.`);
                break;
            }

            // 3. Determine the next stage
            const currentIndex = Orchestrator.PIPELINE_STAGES.indexOf(state.current_stage || 'QUEUED');
            const nextStage = Orchestrator.PIPELINE_STAGES[currentIndex + 1];

            if (!nextStage || nextStage === 'COMPLETED') {
                await this.dbPool.query(`
                    UPDATE workflow_execution 
                    SET current_stage = 'COMPLETED', status = 'COMPLETED', completed_at = GETDATE() 
                    WHERE request_id = '${requestId}'
                `);
                break;
            }

            // 4. Execute the actual business logic for this stage
            const StepClass = stepsRegistry[nextStage];
            const payload = state.payload_data ? JSON.parse(state.payload_data) : {};
            const stepInstance = new StepClass(requestId, payload);
            
            try {
                const updatedPayload = await stepInstance.execute();
                
                // 5. Save progress to your table
                await this.advanceStage(requestId, nextStage, updatedPayload);

            } catch (error) {
                console.error(`[Engine] Error at ${nextStage} for ${requestId}:`, error);
                await this.dbPool.query(`
                    UPDATE workflow_execution 
                    SET status = 'FAILED' 
                    WHERE request_id = '${requestId}'
                `);
                isRunning = false;
            }
        }
    }

    async fetchExecutionState(requestId) {
        const result = await this.dbPool.request()
            .input('reqId', sql.VarChar, requestId)
            .query(`SELECT current_stage, status, payload_data FROM workflow_execution WHERE request_id = @reqId`);
        return result.recordset[0];
    }

    async advanceStage(requestId, newStage, newPayload) {
        await this.dbPool.request()
            .input('reqId', sql.VarChar, requestId)
            .input('stage', sql.VarChar, newStage)
            .input('payload', sql.NVarChar, JSON.stringify(newPayload))
            .query(`
                UPDATE workflow_execution 
                SET current_stage = @stage, payload_data = @payload 
                WHERE request_id = @reqId
            `);
    }
}

module.exports = Orchestrator;