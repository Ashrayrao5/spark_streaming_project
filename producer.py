# producer.py
# Fetches fresh air quality data from OpenAQ API every FETCH_INTERVAL seconds
# and saves it as a JSON file into WATCH_DIR for Spark to pick up.
#
# Uses the working 3-step flow: locations → sensors → measurements

import json
import os
import time
from datetime import datetime, timedelta, timezone

import requests

import config

HEADERS = {"Accept": "application/json", "X-API-Key": config.OPENAQ_API_KEY}


def api_get(url, params=None):
    resp = requests.get(url, params=params, headers=HEADERS, timeout=30)
    resp.raise_for_status()
    return resp.json()


def fetch_location_ids():
    data = api_get(f"{config.BASE_URL}/locations", params={
        "parameters_id": config.API_PARAM_ID,
        "limit":         10,
        "order_by":      "id",
        "sort_order":    "desc",
    })
    return [r["id"] for r in data.get("results", [])]


def fetch_location_meta(loc_id):
    try:
        data    = api_get(f"{config.BASE_URL}/locations/{loc_id}")
        results = data.get("results", [])
        if not results:
            return {"city": f"loc_{loc_id}", "country": "unknown"}
        loc         = results[0]
        country_obj = loc.get("country", {})
        return {
            "city":    loc.get("locality") or loc.get("name") or f"loc_{loc_id}",
            "country": country_obj.get("name") or country_obj.get("code") or "unknown",
        }
    except Exception:
        return {"city": f"loc_{loc_id}", "country": "unknown"}


def fetch_sensor_ids(loc_id):
    try:
        data = api_get(f"{config.BASE_URL}/locations/{loc_id}/sensors")
        return [
            s["id"] for s in data.get("results", [])
            if isinstance(s.get("parameter"), dict)
            and s["parameter"].get("id") == config.API_PARAM_ID
        ]
    except Exception:
        return []


def fetch_measurements(sensor_id):
    now  = datetime.now(timezone.utc)
    data = api_get(f"{config.BASE_URL}/sensors/{sensor_id}/measurements", params={
        "datetime_from": (now - timedelta(hours=1)).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "datetime_to":   now.strftime("%Y-%m-%dT%H:%M:%SZ"),
        "limit":         100,
    })
    return data.get("results", [])


def flatten(r, sensor_id, meta):
    param   = r.get("parameter", {})
    period  = r.get("period", {})
    coords  = r.get("coordinates", {})
    dt_from = period.get("datetimeFrom", {}) if isinstance(period, dict) else {}

    return {
        "fetched_at":       datetime.now(timezone.utc).isoformat(),
        "sensor_id":        sensor_id,
        "parameter":        param.get("name", "unknown") if isinstance(param, dict) else "unknown",
        "unit":             param.get("units", "")       if isinstance(param, dict) else "",
        "value":            r.get("value"),
        "measurement_time": dt_from.get("utc")           if isinstance(dt_from, dict) else None,
        "city":             meta.get("city",    "unknown"),
        "country":          meta.get("country", "unknown"),
        "latitude":         coords.get("latitude")        if isinstance(coords, dict) else None,
        "longitude":        coords.get("longitude")       if isinstance(coords, dict) else None,
    }


def fetch_batch():
    records = []
    for loc_id in fetch_location_ids():
        meta       = fetch_location_meta(loc_id)
        sensor_ids = fetch_sensor_ids(loc_id)
        time.sleep(0.4)

        for sensor_id in sensor_ids:
            for r in fetch_measurements(sensor_id):
                records.append(flatten(r, sensor_id, meta))
            time.sleep(0.4)

    return records


def run():
    os.makedirs(config.WATCH_DIR, exist_ok=True)
    print(f"Producer started. Fetching every {config.FETCH_INTERVAL}s → {config.WATCH_DIR}")

    batch = 0
    while True:
        batch += 1
        try:
            records = fetch_batch()

            # Only write a file if we actually got records.
            # Empty files cause bronze's isEmpty() check to return early,
            # which means BRONZE_LOCAL_PATH never gets created.
            if records:
                timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
                filepath  = os.path.join(config.WATCH_DIR, f"batch_{timestamp}.json")
                with open(filepath, "w") as f:
                    json.dump(records, f)
                print(f"  [batch {batch}] Wrote {len(records)} records → {filepath}")
            else:
                print(f"  [batch {batch}] No records this cycle — skipping file write")

        except Exception as e:
            print(f"  [batch {batch}] Fetch failed: {e}")

        time.sleep(config.FETCH_INTERVAL)


if __name__ == "__main__":
    run()
