require("dotenv").config({ path: __dirname + "/.env" });

console.log("✅ Loaded Mongo URI:", process.env.MONGO_URI);

if (!process.env.MONGO_URI) {
  console.error("❌ MONGO_URI not set in .env");
  process.exit(1);
}

if (!process.env.EMAIL_USER || !process.env.EMAIL_PASS) {
  console.error("❌ Email credentials missing in .env");
  process.exit(1);
}

const { Kafka } = require("kafkajs");
const mongoose = require("mongoose");
const Alert = require("./models/alert");
const nodemailer = require("nodemailer");

// MongoDB connection
mongoose.connect(process.env.MONGO_URI, {
  useNewUrlParser: true,
  useUnifiedTopology: true,
}).then(() => {
  console.log("✅ MongoDB connected in notifierConsumer");
}).catch((err) => {
  console.error("❌ MongoDB connection failed:", err.message);
  process.exit(1);
});

const kafka = new Kafka({ clientId: "notifier", brokers: ["localhost:9092"] });
const consumer = kafka.consumer({ groupId: "notifier-group" });

// Email transporter setup
const transporter = nodemailer.createTransport({
  host: "smtp.gmail.com",
  port: 587, // Changed from 465 to 587
  secure: false, // false for TLS (STARTTLS)
  auth: {
    user: process.env.EMAIL_USER,
    pass: process.env.EMAIL_PASS,
  },
});


const run = async () => {
  await consumer.connect();
  await consumer.subscribe({ topic: "weather-alerts", fromBeginning: true });

  await consumer.run({
    eachMessage: async ({ message }) => {
      const alert = JSON.parse(message.value.toString());
      alert.timestamp = alert.timestamp || new Date(); // Ensure timestamp exists

      try {
        // Save to MongoDB
        await Alert.create(alert);
        console.log("📦 Alert saved to DB:", alert);

        // Email setup
        const mailOptions = {
          from: `"Weather Notifier" <${process.env.EMAIL_USER}>`,
          to: "user@example.com", // Replace with real user's email or loop through users
          subject: `🚨 Weather Alert: ${alert.alert} in ${alert.city}`,
          text: `A weather alert has been triggered for ${alert.city}:\n\n${alert.alert}\n\nTime: ${new Date(alert.timestamp).toLocaleString()}`,
        };

        // Send email
        const info = await transporter.sendMail(mailOptions);
        console.log("📧 Alert email sent:", info.response);
      } catch (err) {
        console.error("❌ Error handling alert:", err.message);
      }
    },
  });
};

run().catch((err) => {
  console.error("❌ Error in notifierConsumer run:", err.message);
});
