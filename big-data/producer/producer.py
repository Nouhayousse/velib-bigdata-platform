"""Producteur Kafka : collecte Vélib' (GBFS) + météo (Open-Meteo)."""
import json
import logging
import os
import time
from datetime import datetime, timezone

import requests
from confluent_kafka import Producer

GBFS_URL = os.getenv(
    "GBFS_URL",
    "https://velib-metropole-opendata.smovengo.cloud/opendata/Velib_Metropole/gbfs.json",
)
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
TOPIC_STATIONS = os.getenv("KAFKA_TOPIC_STATIONS", "stations")
TOPIC_INFO = os.getenv("KAFKA_TOPIC_STATION_INFO", "station_information")
TOPIC_WEATHER = os.getenv("KAFKA_TOPIC_WEATHER", "weather")

POLL_SECONDS = int(os.getenv("POLL_INTERVAL_SECONDS", "60"))
INFO_SECONDS = int(os.getenv("INFO_INTERVAL_SECONDS", "3600"))
WEATHER_SECONDS = int(os.getenv("WEATHER_INTERVAL_SECONDS", "900"))

PARIS_LAT, PARIS_LON = 48.8566, 2.3522
WEATHER_URL = (
    "https://api.open-meteo.com/v1/forecast"
    f"?latitude={PARIS_LAT}&longitude={PARIS_LON}"
    "&current=temperature_2m,precipitation,wind_speed_10m,weather_code"
    "&timezone=UTC"
)

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("producer")


def now_iso():
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def get_json(url):
    response = requests.get(url, timeout=15)
    response.raise_for_status()
    return response.json()


def discover_feeds():
    """Lit gbfs.json et renvoie {nom_du_flux: url}."""
    data = get_json(GBFS_URL)["data"]
    feeds = data.get("feeds") or data[next(iter(data))]["feeds"]
    return {f["name"]: f["url"] for f in feeds}


def on_delivery(err, msg):
    if err is not None:
        log.error("Echec d'envoi Kafka : %s", err)


def send(producer, topic, key, value):
    producer.produce(topic, key=str(key), value=json.dumps(value), on_delivery=on_delivery)
    producer.poll(0)


def publish_stations(producer, url):
    payload = get_json(url)
    feed_ts = payload.get("last_updated")
    ingested_at = now_iso()
    stations = payload["data"]["stations"]
    for s in stations:
        types = {}
        for item in s.get("num_bikes_available_types", []):
            types.update(item)
        send(producer, TOPIC_STATIONS, s["station_id"], {
            "station_id": str(s["station_id"]),
            "station_code": s.get("stationCode"),
            "num_bikes_available": s.get("num_bikes_available"),
            "mechanical": types.get("mechanical"),
            "ebike": types.get("ebike"),
            "num_docks_available": s.get("num_docks_available"),
            "is_installed": s.get("is_installed"),
            "is_renting": s.get("is_renting"),
            "is_returning": s.get("is_returning"),
            "last_reported": s.get("last_reported"),
            "feed_last_updated": feed_ts,
            "ingested_at": ingested_at,
        })
    producer.flush(10)
    log.info("stations : %d messages envoyes", len(stations))


def publish_station_info(producer, url):
    payload = get_json(url)
    ingested_at = now_iso()
    stations = payload["data"]["stations"]
    for s in stations:
        send(producer, TOPIC_INFO, s["station_id"], {
            "station_id": str(s["station_id"]),
            "station_code": s.get("stationCode"),
            "name": s.get("name"),
            "lat": s.get("lat"),
            "lon": s.get("lon"),
            "capacity": s.get("capacity"),
            "ingested_at": ingested_at,
        })
    producer.flush(10)
    log.info("station_information : %d messages envoyes", len(stations))


def publish_weather(producer):
    current = get_json(WEATHER_URL)["current"]
    current["ingested_at"] = now_iso()
    send(producer, TOPIC_WEATHER, "paris", current)
    producer.flush(10)
    log.info("meteo : %s", current)


def main():
    producer = Producer({
        "bootstrap.servers": KAFKA_BOOTSTRAP,
        "compression.type": "gzip",
        "linger.ms": 50,
    })
    feeds = {}
    last_info = last_weather = float("-inf")

    while True:
        started = time.monotonic()

        try:
            if not feeds:
                feeds = discover_feeds()
                log.info("flux decouverts : %s", list(feeds))
            publish_stations(producer, feeds["station_status"])
        except Exception:
            log.exception("echec collecte station_status")
            feeds = {}

        if started - last_info >= INFO_SECONDS:
            try:
                if not feeds:
                    feeds = discover_feeds()
                publish_station_info(producer, feeds["station_information"])
                last_info = started
            except Exception:
                log.exception("echec collecte station_information")

        if started - last_weather >= WEATHER_SECONDS:
            try:
                publish_weather(producer)
                last_weather = started
            except Exception:
                log.exception("echec collecte meteo")

        time.sleep(max(0.0, POLL_SECONDS - (time.monotonic() - started)))


if __name__ == "__main__":
    main()