require("dotenv").config({ path: __dirname + "/.env" });
const express = require("express");
const cors = require("cors");
const mongoose = require("mongoose");
const { Kafka } = require("kafkajs");
const Alert = require("./models/alert");

const app = express();
app.use(cors());
app.use(express.json());

const PORT = process.env.PORT || 5000;
const MONGO_URI = process.env.MONGO_URI || "mongodb://localhost:27017/weatherDB";

// === MongoDB Connection ===
mongoose.connect(MONGO_URI, {
  useNewUrlParser: true,
  useUnifiedTopology: true,
})
  .then(() => console.log("✅ Connected to MongoDB"))
  .catch((err) => console.error("❌ MongoDB connection error:", err));

// === In-Memory Weather Cache ===
let latestWeather = [];

function updateWeather(newData) {
  const index = latestWeather.findIndex((d) => d.city === newData.city);
  if (index !== -1) {
    latestWeather[index] = newData;
  } else {
    latestWeather.push(newData);
  }
}

// === Kafka Setup ===
const kafka = new Kafka({ clientId: "api-consumer", brokers: ["localhost:9092"] });

// === Alert Consumer ===
const alertConsumer = kafka.consumer({ groupId: "api-alert-group" });

const consumeAlerts = async () => {
  await alertConsumer.connect();
  await alertConsumer.subscribe({ topic: "weather-alerts", fromBeginning: false });

  await alertConsumer.run({
    eachMessage: async ({ message }) => {
      try {
        const data = JSON.parse(message.value.toString());
        const newAlert = new Alert(data);
        await newAlert.save();
        console.log("📥 Alert saved to MongoDB:", newAlert);
      } catch (err) {
        console.error("❌ Failed to save alert:", err.message);
      }
    },
  });
};

// === Weather Data Consumer ===
const weatherConsumer = kafka.consumer({ groupId: "api-weather-group" });

const consumeWeather = async () => {
  await weatherConsumer.connect();
  await weatherConsumer.subscribe({ topic: "weather-data", fromBeginning: false });

  await weatherConsumer.run({
    eachMessage: async ({ message }) => {
      try {
        const weatherData = JSON.parse(message.value.toString());
        updateWeather(weatherData);
        console.log("🌤️ Weather data updated:", weatherData);
      } catch (err) {
        console.error("❌ Error processing weather data:", err.message);
      }
    },
  });
};

// Start Consumers
consumeAlerts().catch(console.error);
consumeWeather().catch(console.error);

// === REST APIs ===
app.get("/api/weather", (req, res) => {
  res.json(latestWeather);
});

app.get("/api/alerts", async (req, res) => {
  try {
    const alerts = await Alert.find().sort({ timestamp: -1 });
    res.json(alerts);
  } catch (err) {
    res.status(500).json({ error: "Failed to fetch alerts" });
  }
});

app.listen(PORT, () => console.log(`🌐 Server running on port ${PORT}`));
