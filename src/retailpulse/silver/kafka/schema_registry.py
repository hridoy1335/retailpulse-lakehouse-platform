# Databricks notebook source
# ============================================================
# RetailPulse - Confluent Schema Registry helper
# ============================================================

from urllib.parse import quote

import requests
from requests.auth import HTTPBasicAuth


def fetch_latest_avro_schema(
    registry_url,
    api_key,
    api_secret,
    subject,
    expected_schema_id,
):
    """Fetch the exact current Avro subject schema and validate its ID."""
    if not registry_url or not api_key or not api_secret or not subject:
        raise ValueError("Schema Registry configuration is incomplete.")

    endpoint = (
        f"{registry_url.rstrip('/')}/subjects/"
        f"{quote(subject, safe='')}/versions/latest"
    )
    response = requests.get(
        endpoint,
        auth=HTTPBasicAuth(api_key, api_secret),
        timeout=20,
    )
    response.raise_for_status()
    payload = response.json()

    actual_schema_id = int(payload["id"])
    schema_type = str(payload.get("schemaType", "AVRO")).upper()
    if schema_type != "AVRO":
        raise ValueError(
            f"Subject '{subject}' is {schema_type}, but Silver expects AVRO."
        )
    if actual_schema_id != int(expected_schema_id):
        raise RuntimeError(
            f"Schema ID changed for subject '{subject}'. "
            f"Expected {expected_schema_id}, received {actual_schema_id}. "
            "Update the Silver schema mapping and compatibility tests before deployment."
        )

    schema_text = payload.get("schema")
    if not schema_text:
        raise ValueError(f"No Avro schema was returned for subject '{subject}'.")

    return schema_text