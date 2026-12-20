CREATE TABLE IF NOT EXISTS weather (
    id SERIAL PRIMARY KEY,
    city VARCHAR(100),
    region VARCHAR(50),
    temperature FLOAT,
    feels_like FLOAT,
    humidity INT,
    wind_speed FLOAT,
    pressure INT,
    cloudiness INT,
    weather_description VARCHAR(255),
    date TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);