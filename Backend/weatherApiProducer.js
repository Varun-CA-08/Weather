// const { updateWeather } = require("./server.js"); // assuming server.js is in the same directory

// require("dotenv").config({ path: __dirname + "/.env" });

// const { Kafka } = require("kafkajs");
// const axios = require("axios");

// const kafka = new Kafka({
//   clientId: "weather-producer",
//   brokers: ["localhost:9092"],
// });

// const producer = kafka.producer();

// // City name to coordinates mapping
// const cities = [
//   { name: "Delhi", lat: 28.6139, lon: 77.2090 },
//   { name: "Mumbai", lat: 19.0760, lon: 72.8777 },
//   { name: "Bangalore", lat: 12.9716, lon: 77.5946 },
// ];

// const API_KEY = process.env.OPENWEATHER_API_KEY;

// console.log("Using API key:", API_KEY); // Confirm API key is loaded

// async function fetchWeatherData(city) {
//   try {
//     const url = `https://api.openweathermap.org/data/2.5/weather?lat=${city.lat}&lon=${city.lon}&appid=${API_KEY}&units=metric`;

//     const res = await axios.get(url);

//     const data = {
//       city: city.name,
//       temperature: res.data.main.temp,
//       wind: res.data.wind.speed * 3.6, // Convert m/s to km/h
//       rainfall: res.data.rain ? res.data.rain["1h"] || 0 : 0,
//     };

//     return data;
//   } catch (err) {
//     console.error(`Failed to fetch weather for ${city.name}:`, err.message);
//     return null;
//   }
// }

// async function run() {
//   await producer.connect();

//   setInterval(async () => {
//     for (const city of cities) {
//       const data = await fetchWeatherData(city);
//       if (data) {
//         await producer.send({
//           topic: "weather-data",
//           messages: [{ value: JSON.stringify(data) }],
//         });
//         console.log("✅ Weather data sent:", data);
//       }
//     }
//   }, 60 * 1000); // Every 60 seconds
// }

// run().catch(console.error);
