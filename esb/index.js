const express = require('express');
const jsonChannel = require('./channels/json');
const xmlChannel = require('./channels/xml');
const csvChannel = require('./channels/csv');

const app = express();

app.use(express.json());
app.use(express.text({ type: ['application/xml', 'text/xml', 'text/csv'] }));

// Make sure these three lines are here!
app.use('/channel/json', jsonChannel);
app.use('/channel/xml', xmlChannel);
app.use('/channel/csv', csvChannel);

const PORT =4200; ;
app.listen(PORT, () => {
    console.log(`🚀 Synchronous ESB Layer running on port ${PORT}`);
});