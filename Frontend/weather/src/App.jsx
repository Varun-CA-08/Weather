import React, { useEffect, useState } from "react";
import axios from "axios";
import "./App.css";

function App() {
  const [weatherData, setWeatherData] = useState([]);
  const [alerts, setAlerts] = useState([]);

  // Fetch weather data every 10 seconds
  useEffect(() => {
    const fetchWeather = async () => {
      try {
        const res = await axios.get("http://localhost:5000/api/weather");
        setWeatherData(res.data);
        console.log("🌤️ Weather data:", res.data);
      } catch (err) {
        console.error("❌ Failed to fetch weather data:", err);
      }
    };

    fetchWeather(); // fetch immediately
    const interval = setInterval(fetchWeather, 10000);
    return () => clearInterval(interval);
  }, []);

  // Fetch alerts every 10 seconds
  useEffect(() => {
    const fetchAlerts = async () => {
      try {
        const res = await axios.get("http://localhost:5000/api/alerts");
        setAlerts(res.data);
        console.log("🚨 Alerts:", res.data);
      } catch (err) {
        console.error("❌ Failed to fetch alerts:", err);
      }
    };

    fetchAlerts(); // fetch immediately
    const interval = setInterval(fetchAlerts, 10000);
    return () => clearInterval(interval);
  }, []);

  return (
    <div className="container">
      <h1>🌦️ Real-Time Weather Dashboard</h1>

      <section className="section">
        <h2>🌡️ Current Weather</h2>
        <div className="cards">
          {weatherData.length === 0 ? (
            <p>Loading weather data...</p>
          ) : (
            weatherData.map((w, i) => (
              <div key={i} className="card">
                <h3>{w.city}</h3>
                <p><strong>Temp:</strong> {w.temperature.toFixed(1)}°C</p>
                <p><strong>Wind:</strong> {w.wind.toFixed(1)} km/h</p>
                <p><strong>Rainfall:</strong> {w.rainfall.toFixed(1)} mm</p>
                <p className="timestamp">
                  {new Date(w.timestamp).toLocaleString()}
                </p>
              </div>
            ))
          )}
        </div>
      </section>

      <section className="section">
        <h2>🚨 Active Alerts</h2>
        {alerts.length === 0 ? (
          <p className="no-alerts">No alerts at the moment.</p>
        ) : (
          alerts.map((a, i) => (
            <div key={i} className="alert-box">
              <strong>{a.city}</strong>: {a.alert} <br />
              <small>{new Date(a.timestamp).toLocaleString()}</small>
            </div>
          ))
        )}
      </section>
    </div>
  );
}

export default App;
