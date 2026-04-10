"""
CAT VisionLink Processor

A Doover cloud processor that fetches equipment telemetry data from the
CAT VisionLink API and updates the device UI.
"""

import logging
from datetime import timedelta

from pydoover.processor import Application
from pydoover.models import MessageCreateEvent, DeploymentEvent, ScheduleEvent
from pydoover.ui import ApplicationVariant

from .app_config import CatVisionlinkConfig
from .app_tags import CatVisionlinkTags
from .app_ui import CatVisionlinkUI
from .cat_api import CatApiClient

log = logging.getLogger()


class CatVisionlinkApplication(Application):
    """CAT VisionLink telematics processor."""

    config_cls = CatVisionlinkConfig
    tags_cls = CatVisionlinkTags
    ui_cls = CatVisionlinkUI

    async def setup(self):
        """Initialize the processor."""
        log.info("Setting up CAT VisionLink processor")

        # Initialize API client
        self.cat_client = CatApiClient(
            client_id=self.config.cat_api_id.value,
            client_secret=self.config.cat_api_secret.value,
        )

        log.info(
            f"Initialized for {self.config.machine_make.value} "
            f"{self.config.machine_model.value} "
            f"(S/N: {self.config.machine_serial.value})"
        )

    async def close(self):
        """Clean up resources."""
        if hasattr(self, "cat_client") and self.cat_client:
            await self.cat_client.close()

    async def on_message_create(self, message: MessageCreateEvent):
        await self.fetch_data()

    async def on_deployment(self, deployment: DeploymentEvent):
        await self.fetch_data()

    async def on_schedule(self, event: ScheduleEvent):
        await self.fetch_data()

    async def fetch_data(self):
        """Fetch equipment data and update tags."""
        log.info("Fetching equipment data from CAT VisionLink API...")

        equipment = await self.cat_client.get_equipment_data(
            make=self.config.machine_make.value,
            model=self.config.machine_model.value,
            serial=self.config.machine_serial.value,
        )

        if equipment is None:
            log.error("Failed to fetch equipment data")
            return

        log.info(
            f"Received data for {equipment.make} {equipment.model} "
            f"(S/N: {equipment.serial_number})"
        )

        # Update tags (UI auto-updates via tag bindings)
        if equipment.engine_running is not None:
            await self.tags.engine_running.set(equipment.engine_running)
        if equipment.cumulative_hours is not None:
            await self.tags.run_hours.set(equipment.cumulative_hours)
        if equipment.odometer_km is not None:
            await self.tags.odometer_km.set(equipment.odometer_km)
        if equipment.fuel_percent is not None:
            await self.tags.fuel_percent.set(equipment.fuel_percent)
            await self.tags.fuel_level.set(equipment.fuel_percent)
        if equipment.fuel_consumed_last_24h is not None:
            await self.tags.fuel_used_24h.set(equipment.fuel_consumed_last_24h)
        if equipment.fuel_consumed_litres is not None:
            await self.tags.fuel_used_total.set(equipment.fuel_consumed_litres)

        # Update location via channel aggregate
        if equipment.latitude is not None and equipment.longitude is not None:
            await self.api.update_channel_aggregate(
                "location",
                {"lat": equipment.latitude, "long": equipment.longitude},
            )

        log.info(
            f"Engine: {equipment.engine_running}, "
            f"Hours: {equipment.cumulative_hours}, "
            f"Fuel: {equipment.fuel_percent}%"
        )

        # Update connection health
        if equipment.last_upload_dt is not None:
            await self.ping_connection(
                equipment.last_upload_dt,
                offline_at=equipment.last_upload_dt + timedelta(hours=24),
            )
