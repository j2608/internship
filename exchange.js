const queues = {
  payments: [],
  emails: [],
  notifications: [],
  dlq: []
};

function publish(exchange, message) {
  if (exchange === "direct:payments") {
    queues.payments.push(message);
  }

  if (exchange === "fanout:notifications") {
    queues.emails.push(message);
    queues.notifications.push(message);
  }

  if (exchange === "dlq") {
    queues.dlq.push(message);
  }
}

function getQueue(name) {
  return queues[name];
}

function ack(queueName, index) {
  queues[queueName].splice(index, 1);
}

module.exports = { publish, getQueue, ack };