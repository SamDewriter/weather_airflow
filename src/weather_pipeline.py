import requests
from dotenv import load_dotenv
import os
from datetime import datetime
from sqlalchemy import create_engine, text
import logging

logging.basicConfig(level=logging.INFO)


load_dotenv()

API_KEY = os.getenv("API_KEY")
DB_NAME = os.getenv("DB_NAME")
DB_USER = os.getenv("DB_USER")
DB_PASSWORD = os.getenv("DB_PASSWORD")
DB_HOST = os.getenv("DB_HOST")
DB_PORT = os.getenv("DB_PORT")

DB_URL = f"postgresql+psycopg2://{DB_USER}:{DB_PASSWORD}@{DB_HOST}:{DB_PORT}/{DB_NAME}"

LOCATIONS = {
    "London": {"lat": 51.5074, "lon": -0.1278},
    "Lagos": {"lat": 6.5244, "lon": 3.3792},
    "Abuja": {"lat": 9.0765, "lon": 7.3986},
    "Nairobi": {"lat": -1.2921, "lon": 36.8219}
}

FIELDS = {
    "location": ("location", "name"),
    "region":   ("location", "region"),
    "temp_c":   ("current",  "temp_c"),
    "country":  ("location", "country"),
    "lat":      ("location", "lat"),
    "lon":      ("location", "lon"),
    "condition":("current",  "condition", "text"),
    "wind_kph": ("current",  "wind_kph"),
    "humidity": ("current",  "humidity"),
    "wind_degree": ("current", "wind_degree"),
    "wind_dir": ("current",  "wind_dir"),
}

BASE_URL = "http://api.weatherapi.com/v1/current.json"

today = datetime.now().strftime("%Y-%m-%d")
OUTPUT_DIR = "output"
DAILY_DIR = os.path.join(OUTPUT_DIR, today)
os.makedirs(OUTPUT_DIR, exist_ok=True)
os.makedirs(DAILY_DIR, exist_ok=True)


# Write a function that checks the last time we load data for a location and only fetches if it's been more than 24 hours. This can be done by checking the file modification time of the raw JSON files in the DAILY_DIR. If the file exists and is less than 24 hours old, we can skip fetching for that location.
# A table on our database called weather_table_cursor
def should_fetch(city: str) -> bool:
    """Check if we should fetch new data for a city based on last loaded time from the database."""
    engine = create_engine(DB_URL)
    with engine.connect() as conn:
        result = conn.execute(text("""
            SELECT MAX(_airflow_loaded_at) FROM weather_table_cursor WHERE city = :city
        """), {"city": city})
        last_loaded = result.scalar()
        if last_loaded is None:
            return True  # No data for this city, so we should fetch
        return (datetime.now().date() - last_loaded).days >= 1
    
def fetch_weather(locations: dict = None, retries: int = 3, timeout: int = 10) -> list:
    """Fetch current weather for each location. Returns list of raw API responses."""
    if locations is None:
        locations = LOCATIONS
    fetched_data = []

    for city, coords in locations.items():
        if not should_fetch(city):
            continue
        params = {"key": API_KEY, "q": f"{coords['lat']},{coords['lon']}"}

        for attempt in range(1, retries + 1):
            try:
                response = requests.get(BASE_URL, params=params, timeout=timeout)
                response.raise_for_status()
                data = response.json()

                with open(os.path.join(DAILY_DIR, f"{city.lower()}_raw.json"), "w") as f:
                    f.write(response.text)
                logging.info(f"Successfully fetched weather for {city} on attempt {attempt}")
                fetched_data.append(data)
                break
            except requests.exceptions.HTTPError as e:
                logging.error(f"HTTP error for {city} (attempt {attempt}/{retries}): {e}")
                break  # Don't retry on 4xx client errors
            except requests.exceptions.ConnectionError as e:
                logging.error(f"Connection error for {city} (attempt {attempt}/{retries}): {e}")
            except requests.exceptions.Timeout:
                logging.error(f"Timeout for {city} (attempt {attempt}/{retries})")
            except requests.exceptions.RequestException as e:
                logging.error(f"Unexpected error for {city} (attempt {attempt}/{retries}): {e}")

            if attempt == retries:
                logging.error(f"Failed to fetch weather for {city} after {retries} attempts.")

    return fetched_data


def _get_nested(d: dict, *keys):
    for key in keys:
        d = d[key]
    return d


def transform_weather(ti=None, raw_data: list = None, **_) -> list:
    """Extract and flatten selected fields from raw API responses."""
    if raw_data is None:
        raw_data = ti.xcom_pull(task_ids='extract_weather')
    cleaned = []
    for record in raw_data:
        try:
            cleaned.append({field: _get_nested(record, *path) for field, path in FIELDS.items()})
        except KeyError as e:
            logging.warning(f"Skipping malformed record — missing key: {e}")
    return cleaned


def load_to_db(ti=None, cleaned_data: list = None, **_):
    if cleaned_data is None:
        cleaned_data = ti.xcom_pull(task_ids='transform_weather')
    # Create db connection
    engine = create_engine(DB_URL)

    today = datetime.now().date()
    engine = create_engine(DB_URL)

    with engine.begin() as conn:
        # Create table with a unique constraint on (city, date) to enforce idempotency
        conn.execute(text("""
            CREATE TABLE IF NOT EXISTS weather_daily (
                city VARCHAR(50),
                region VARCHAR(50),
                country VARCHAR(50),
                lat FLOAT,
                lon FLOAT,
                temp_c FLOAT,
                condition TEXT,
                _airflow_loaded_at DATE DEFAULT CURRENT_DATE,
                UNIQUE (city, _airflow_loaded_at)
            )
        """))
        # Add constraint to existing tables that predate this change
        conn.execute(text("""
            DO $$
            BEGIN
                IF NOT EXISTS (
                    SELECT 1 FROM pg_constraint
                    WHERE conname = 'weather_daily_city_airflow_loaded_at_key'
                ) THEN
                    ALTER TABLE weather_daily
                        ADD CONSTRAINT weather_daily_city_airflow_loaded_at_key
                        UNIQUE (city, _airflow_loaded_at);
                END IF;
            END$$
        """))

        inserted = 0
        skipped = 0
        for record in cleaned_data:
            result = conn.execute(text("""
                INSERT INTO weather_daily (city, region, country, lat, lon, temp_c, condition, _airflow_loaded_at)
                VALUES (:city, :region, :country, :lat, :lon, :temp_c, :condition, :loaded_at)
                ON CONFLICT (city, _airflow_loaded_at) DO UPDATE SET
                    temp_c    = EXCLUDED.temp_c,
                    condition = EXCLUDED.condition,
                    wind_kph  = EXCLUDED.wind_kph,
                    humidity  = EXCLUDED.humidity
            """), {
                "city":      record["location"],
                "region":    record.get("region"),
                "country":   record.get("country"),
                "lat":       record.get("lat"),
                "lon":       record.get("lon"),
                "temp_c":    record["temp_c"],
                "condition": record["condition"],
                "loaded_at": today,
            })
            if result.rowcount == 1:
                inserted += 1
            else:
                skipped += 1

    logging.info(f"Load complete — inserted: {inserted}, updated (re-run): {skipped}.")


# Extract data
# if __name__ == "__main__":
#     raw = fetch_weather()
#     cleaned = transform_weather(raw_data=raw)
#     load_to_db(cleaned_data=cleaned)

