const chokidar = require('chokidar');
const fs = require('fs-extra');
const path = require('path');

// Define the root directory for your watched folders
const WATCH_BASE = path.join(__dirname, '../Middleware_Data');

const FOLDERS = {
    input: path.join(WATCH_BASE, 'Input'),
    processing: path.join(WATCH_BASE, 'Processing'),
    processed: path.join(WATCH_BASE, 'Processed'),
    failed: path.join(WATCH_BASE, 'Failed')
};

async function ensureDirectories() {
    for (const key in FOLDERS) {
        await fs.ensureDir(FOLDERS[key]);
    }
}

/**
 * Initializes the folder watcher.
 * @param {Function} ingestCallback - The async function from server.js to process the file
 */
module.exports = function startFolderWatcher(ingestCallback) {
    ensureDirectories().then(() => {
        console.log(`📂 Folder Watcher online. Monitoring: ${FOLDERS.input}`);
        
        const watcher = chokidar.watch(FOLDERS.input, {
            persistent: true,
            // stabilityThreshold ensures we don't pick up a file until it's finished writing
            awaitWriteFinish: { stabilityThreshold: 2000, pollInterval: 100 }
        });

        watcher.on("ready", () => {
            console.log("✅ Watcher Ready");
        });

        watcher.on("error", (err) => {
            console.error("Watcher Error:", err);
        });

        watcher.on('add', async (filePath) => {
            const fileName = path.basename(filePath);
            console.log(`📥 Folder Watcher detected file: ${fileName}`);
            
            // 💡 FIX: Create a 100% unique filename using a timestamp
            const uniqueFileName = Date.now() + "_" + fileName;
            
            // Use the unique name for the processing path to prevent clashes 
            // if an old file was left behind during a server crash.
            const processingPath = path.join(FOLDERS.processing, uniqueFileName);
            
            try {
                // 1. Atomically move to processing to lock/claim the file
                await fs.move(filePath, processingPath);
                
                // 2. Read raw content
                const fileContent = await fs.readFile(processingPath, 'utf-8');
                
                // 3. Delegate processing logic back to server.js via the callback
                // Note: We still pass the original 'fileName' so your logs/ESB know what it was called.
                if (typeof ingestCallback === 'function') {
                    await ingestCallback(fileName, fileContent);
                }

                // 4. Move to processed folder upon successful completion
                await fs.move(processingPath, path.join(FOLDERS.processed, uniqueFileName));
                console.log(`✅ File ingested and queued: ${fileName} (Archived as ${uniqueFileName})`);

            } catch (error) {
                console.error(`❌ Folder Watcher failed to process ${fileName}:`, error.message);
                
                // Move to failed folder if ingestion or processing crashes
                try {
                    await fs.move(processingPath, path.join(FOLDERS.failed, uniqueFileName));
                    console.log(`📦 Moved failed file to Failed folder as: ${uniqueFileName}`);
                } catch (moveErr) {
                    console.error(`Failed to move ${fileName} to Failed folder:`, moveErr.message);
                }
            }
        });
    }).catch(err => {
        console.error("❌ Failed to initialize Folder Watcher directories:", err.message);
    });
};