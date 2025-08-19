const { Kafka } = require("kafkajs");

const kafka = new Kafka({ clientId: "alert-processor", brokers: ["localhost:9092"] });
const consumer = kafka.consumer({ groupId: "alert-group" });
const producer = kafka.producer();

const dangerThresholds = {
  temperature: 40,
  wind: 80,
  rainfall: 2
};

// Keeps track of last alerts per city
const lastSentAlerts = new Map();

const run = async () => {
  await consumer.connect();
  await producer.connect();

  await consumer.subscribe({ topic: "weather-data", fromBeginning: false });

  await consumer.run({
    eachMessage: async ({ message }) => {
      try {
        const data = JSON.parse(message.value.toString());
        let alerts = [];

        if (data.temperature > dangerThresholds.temperature) {
          alerts.push("High temperature");
        }
        if (data.wind > dangerThresholds.wind) {
          alerts.push("High wind speed");
        }
        if (data.rainfall > dangerThresholds.rainfall) {
          alerts.push("High rainfall");
        }

        if (alerts.length > 0) {
          const alertMessage = alerts.join(", ");

          const lastAlert = lastSentAlerts.get(data.city);
          if (lastAlert === alertMessage) {
            // No change in alert — skip
            return;
          }

          // Save latest alert
          lastSentAlerts.set(data.city, alertMessage);

          const alertMsg = {
            city: data.city,
            alert: alertMessage,
            timestamp: new Date().toISOString(),
          };

          await producer.send({
            topic: "weather-alerts",
            messages: [{ value: JSON.stringify(alertMsg) }],
          });

          console.log("🚨 Alert sent:", alertMsg);
        } else {
          // If no current alert, clear the last alert entry
          lastSentAlerts.delete(data.city);
        }
      } catch (error) {
        console.error("❌ Error processing message:", error);
      }
    },
  });
};

run().catch(console.error);
