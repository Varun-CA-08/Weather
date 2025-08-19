require("dotenv").config({ path: __dirname + "/.env" });
const { Kafka } = require("kafkajs");
const axios = require("axios");

const kafka = new Kafka({
  clientId: "weather-producer",
  brokers: ["localhost:9092"]
});
const producer = kafka.producer();

const cities = [
  { name: "Delhi", lat: 28.6139, lon: 77.2090 },
  { name: "Mumbai", lat: 19.076, lon: 72.8777 },
  { name: "Bangalore", lat: 12.9716, lon: 77.5946 },
];

const API_KEY = process.env.OPENWEATHER_API_KEY;

if (!API_KEY) {
  console.error("❌ OPENWEATHER_API_KEY not set in .env");
  process.exit(1);
}

console.log("Using API key:", API_KEY);

async function fetchWeatherData(city) {
  try {
    const url = `https://api.openweathermap.org/data/2.5/weather?lat=${city.lat}&lon=${city.lon}&appid=${API_KEY}&units=metric`;
    const res = await axios.get(url);

    return {
      city: city.name,
      temperature: res.data.main.temp,
      wind: res.data.wind.speed * 3.6, // Convert m/s to km/h
      rainfall: res.data.rain ? res.data.rain["1h"] || 0 : 0,
      timestamp: new Date().toISOString(),
    };
  } catch (err) {
    console.error(`❌ Failed to fetch weather for ${city.name}:`, err.message);
    return null;
  }
}

async function run() {
  await producer.connect();
  console.log("✅ Kafka producer connected");

  setInterval(async () => {
    for (const city of cities) {
      const weatherData = await fetchWeatherData(city);
      if (weatherData) {
        await producer.send({
          topic: "weather-data",
          messages: [{ value: JSON.stringify(weatherData) }],
        });
        console.log("📡 Weather data sent to Kafka:", weatherData);
      }
    }
  }, 20 * 1000); // Every 20 seconds
}

run().catch(console.error);
