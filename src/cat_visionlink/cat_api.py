"""
CAT VisionLink API Interface

Handles OAuth 2.0 authentication and ISO 15143 compliant API requests
to the CAT VisionLink telematics system.
"""

import base64
import logging
from dataclasses import dataclass
from datetime import datetime, timezone

import httpx

log = logging.getLogger(__name__)

TOKEN_URL = "https://fedlogin.cat.com/as/token.oauth2"
FLEET_URL = "https://services.cat.com/telematics/iso15143/fleet/1"
EQUIPMENT_URL = "https://services.cat.com/telematics/iso15143/fleet/equipment/makeModelSerial"


@dataclass
class EquipmentData:
    """Parsed equipment telemetry data from CAT VisionLink API."""

    serial_number: str
    make: str
    model: str
    latitude: float | None = None
    longitude: float | None = None
    engine_running: bool | None = None
    cumulative_hours: float | None = None
    odometer_km: float | None = None
    fuel_percent: float | None = None
    fuel_consumed_litres: float | None = None
    fuel_consumed_last_24h: float | None = None
    last_upload_dt: datetime | None = None


class CatApiClient:
    """Client for interacting with CAT VisionLink API."""

    def __init__(self, client_id: str, client_secret: str):
        self.client_id = client_id
        self.client_secret = client_secret
        self._access_token: str | None = None
        self._http_client: httpx.AsyncClient | None = None

    def _get_http_client(self) -> httpx.AsyncClient:
        if self._http_client is None:
            self._http_client = httpx.AsyncClient(timeout=30.0)
        return self._http_client

    async def close(self):
        if self._http_client is not None:
            await self._http_client.aclose()
            self._http_client = None

    async def _get_access_token(self) -> str:
        """Retrieve OAuth 2.0 access token using client credentials flow."""
        if self._access_token:
            return self._access_token

        credentials = f"{self.client_id}:{self.client_secret}"
        encoded_credentials = base64.b64encode(credentials.encode()).decode()

        client = self._get_http_client()
        response = await client.post(
            TOKEN_URL,
            headers={
                "Authorization": f"Basic {encoded_credentials}",
                "Content-Type": "application/x-www-form-urlencoded",
            },
            data={
                "grant_type": "client_credentials",
                "scope": "manage:all",
            },
        )
        response.raise_for_status()

        token_data = response.json()
        self._access_token = token_data["access_token"]
        log.info("Successfully retrieved CAT API access token")
        return self._access_token

    def invalidate_token(self):
        """Invalidate the current access token to force re-authentication."""
        self._access_token = None

    async def _api_get(self, url: str) -> dict:
        """Make an authenticated GET request to the CAT API."""
        token = await self._get_access_token()
        client = self._get_http_client()

        response = await client.get(
            url,
            headers={
                "Authorization": f"Bearer {token}",
                "Accept": "application/iso15143-snapshot+json",
            },
        )

        # If unauthorized, try refreshing token once
        if response.status_code == 401:
            log.warning("Token expired, refreshing...")
            self.invalidate_token()
            token = await self._get_access_token()
            response = await client.get(
                url,
                headers={
                    "Authorization": f"Bearer {token}",
                    "Accept": "application/iso15143-snapshot+json",
                },
            )

        response.raise_for_status()
        return response.json()

    async def get_fleet_overview(self) -> dict:
        """Get overview of all equipment in the fleet."""
        return await self._api_get(FLEET_URL)

    async def get_equipment(self, make: str, model: str, serial: str) -> dict:
        """Get detailed data for a specific piece of equipment."""
        url = f"{EQUIPMENT_URL}/{make}/{model}/{serial}"
        return await self._api_get(url)

    async def get_equipment_data(
        self, make: str, model: str, serial: str
    ) -> EquipmentData | None:
        """
        Fetch and parse equipment data into a structured format.

        Returns None if the equipment is not found or data cannot be parsed.
        """
        try:
            raw_data = await self.get_equipment(make, model, serial)
            return self._parse_equipment_data(raw_data, serial, make, model)
        except httpx.HTTPStatusError as e:
            log.error(f"HTTP error fetching equipment {serial}: {e}")
            return None
        except Exception as e:
            log.error(f"Error fetching equipment {serial}: {e}")
            return None

    def _parse_equipment_data(
        self, raw_data: dict, serial: str, make: str, model: str
    ) -> EquipmentData:
        """Parse raw API response into EquipmentData structure."""
        equipment = EquipmentData(
            serial_number=serial,
            make=make,
            model=model,
        )

        # Find equipment in response
        equipment_list = raw_data.get("Equipment", [])
        if not equipment_list:
            log.warning(f"No equipment data in response for {serial}")
            return equipment

        # Use first equipment entry (should only be one for specific query)
        eq = equipment_list[0]

        # Location
        location = eq.get("Location", {})
        if location:
            equipment.latitude = location.get("Latitude")
            equipment.longitude = location.get("Longitude")

        # Engine status
        engine_status = eq.get("EngineStatus", {})
        if engine_status:
            equipment.engine_running = engine_status.get("Running")

        # Cumulative operating hours
        hours_data = eq.get("CumulativeOperatingHours", {})
        if hours_data:
            equipment.cumulative_hours = hours_data.get("Hour")
            dt_str = hours_data.get("Datetime")
            if dt_str:
                try:
                    equipment.last_upload_dt = datetime.strptime(
                        dt_str, "%Y-%m-%dT%H:%M:%SZ"
                    ).replace(tzinfo=timezone.utc)
                except ValueError:
                    log.warning(f"Could not parse datetime: {dt_str}")

        # Odometer (distance)
        distance = eq.get("Distance", {})
        if distance:
            equipment.odometer_km = distance.get("Odometer")

        # Fuel remaining
        fuel_remaining = eq.get("FuelRemaining", {})
        if fuel_remaining:
            equipment.fuel_percent = fuel_remaining.get("Percent")

        # Fuel used (cumulative)
        fuel_used = eq.get("FuelUsed", {})
        if fuel_used:
            equipment.fuel_consumed_litres = fuel_used.get("FuelConsumed")

        # Fuel used last 24 hours
        fuel_used_24h = eq.get("FuelUsedLast24", {})
        if fuel_used_24h:
            equipment.fuel_consumed_last_24h = fuel_used_24h.get("FuelConsumed")

        return equipment
