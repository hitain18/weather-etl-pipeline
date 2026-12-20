import os
from datetime import datetime, timedelta
import requests
import psycopg2
from airflow.decorators import dag, task

API_KEY = os.getenv("OPENWEATHER_API_KEY")
POSTGRES_USER = os.getenv("POSTGRES_USER")
POSTGRES_PASSWORD = os.getenv("POSTGRES_PASSWORD")
POSTGRES_DB = os.getenv("POSTGRES_DB")

CITIES = [
    {"name": "London", "region": "England", "lat": 51.5074, "lon": -0.1278},
    {"name": "Manchester", "region": "England", "lat": 53.4808, "lon": -2.2426},
    {"name": "Birmingham", "region": "England", "lat": 52.4862, "lon": -1.8904},
    {"name": "Leeds", "region": "England", "lat": 53.8008, "lon": -1.5491},
    {"name": "Liverpool", "region": "England", "lat": 53.4084, "lon": -2.9916},
    {"name": "Bristol", "region": "England", "lat": 51.4545, "lon": -2.5879},
    {"name": "Sheffield", "region": "England", "lat": 53.3811, "lon": -1.4701},
    {"name": "Newcastle", "region": "England", "lat": 54.9783, "lon": -1.6178},
    {"name": "Nottingham", "region": "England", "lat": 52.9548, "lon": -1.1581},
    {"name": "Brighton", "region": "England", "lat": 50.8225, "lon": -0.1372},
    {"name": "Oxford", "region": "England", "lat": 51.7520, "lon": -1.2577},
    {"name": "York", "region": "England", "lat": 53.9591, "lon": -1.0815},
    {"name": "Edinburgh", "region": "Scotland", "lat": 55.9533, "lon": -3.1883},
    {"name": "Glasgow", "region": "Scotland", "lat": 55.8642, "lon": -4.2518},
    {"name": "Aberdeen", "region": "Scotland", "lat": 57.1497, "lon": -2.0943},
    {"name": "Inverness", "region": "Scotland", "lat": 57.4778, "lon": -4.2247},
    {"name": "Cardiff", "region": "Wales", "lat": 51.4816, "lon": -3.1791},
    {"name": "Swansea", "region": "Wales", "lat": 51.6214, "lon": -3.9436},
    {"name": "Belfast", "region": "Northern Ireland", "lat": 54.5973, "lon": -5.9301},
    {"name": "Derry", "region": "Northern Ireland", "lat": 54.9966, "lon": -7.3086},
]

default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}


@dag(
    dag_id="weather_etl_dag",
    default_args=default_args,
    start_date=datetime(2025, 1, 1),
    schedule="@daily",
    catchup=False,
)
def weather_etl_pipeline():
    @task
    def extract_weather():
        raw_results = []
        for city in CITIES:
            url = (
                f"https://api.openweathermap.org/data/2.5/weather"
                f"?lat={city['lat']}&lon={city['lon']}&appid={API_KEY}&units=metric"
            )
            response = requests.get(url, timeout=15)
            response.raise_for_status()
            raw_results.append(
                {
                    "city": city["name"],
                    "region": city["region"],
                    "payload": response.json(),
                }
            )
        return raw_results

    @task
    def transform_weather(raw_results):
        cleaned_records = []
        timestamp = datetime.utcnow().isoformat()
        for item in raw_results:
            data = item["payload"]
            cleaned_records.append(
                {
                    "city": item["city"],
                    "region": item["region"],
                    "temperature": data["main"]["temp"],
                    "feels_like": data["main"]["feels_like"],
                    "humidity": data["main"]["humidity"],
                    "wind_speed": data["wind"]["speed"],
                    "pressure": data["main"]["pressure"],
                    "cloudiness": data["clouds"]["all"],
                    "weather_description": data["weather"][0]["description"],
                    "date": timestamp,
                }
            )
        return cleaned_records

    @task
    def load_weather(cleaned_records):
        conn = psycopg2.connect(
            host="postgres",
            port="5432",
            database=POSTGRES_DB,
            user=POSTGRES_USER,
            password=POSTGRES_PASSWORD,
        )
        cursor = conn.cursor()

        for record in cleaned_records:
            cursor.execute(
                """
                INSERT INTO weather (
                    city, region, temperature, feels_like, humidity,
                    wind_speed, pressure, cloudiness, weather_description, date
                )
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                """,
                (
                    record["city"],
                    record["region"],
                    record["temperature"],
                    record["feels_like"],
                    record["humidity"],
                    record["wind_speed"],
                    record["pressure"],
                    record["cloudiness"],
                    record["weather_description"],
                    record["date"],
                ),
            )
            print(f"Inserted {record['city']} ({record['region']}): {record['temperature']}°C")

        conn.commit()
        cursor.close()
        conn.close()

    raw_data = extract_weather()
    clean_data = transform_weather(raw_data)
    load_weather(clean_data)


weather_etl_pipeline()
