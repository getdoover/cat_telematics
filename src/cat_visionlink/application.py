"""
CAT VisionLink Processor

A Doover cloud processor that fetches equipment telemetry data from the
CAT VisionLink API and updates the device UI.
"""

import logging
from datetime import timedelta

from pydoover.cloud.processor import (
    Application,
    MessageCreateEvent,
    DeploymentEvent,
)
from pydoover.cloud.processor.types import ScheduleEvent
from pydoover.ui import ApplicationVariant

from .app_config import CatVisionlinkConfig
from .cat_api import CatApiClient
from .app_ui import CatVisionlinkUI

log = logging.getLogger()


class CatVisionlinkApplication(Application):
    """CAT VisionLink telematics processor."""

    config: CatVisionlinkConfig

    async def setup(self):
        """Initialize the processor."""
        log.info("Setting up CAT VisionLink processor")

        # Initialize API client
        self.cat_client = CatApiClient(
            client_id=self.config.cat_api_id.value,
            client_secret=self.config.cat_api_secret.value,
        )

        # Initialize UI
        self.ui = CatVisionlinkUI(self.config)
        self.ui_manager.add_children(*self.ui.fetch())
        self.ui_manager.set_variant(ApplicationVariant.stacked)

        log.info(
            f"Initialized for {self.config.machine_make.value} "
            f"{self.config.machine_model.value} "
            f"(S/N: {self.config.machine_serial.value})"
        )

    async def close(self):
        """Clean up resources."""
        if hasattr(self, "cat_client") and self.cat_client:
            self.cat_client.close_sync()

    async def on_message_create(self, message: MessageCreateEvent):
        await self.fetch()

    async def on_deploy(self, deployment: DeploymentEvent):
        if not self.config.hide_ui.value:
            await self.ui_manager.push_async(record_log=False, even_if_empty=True)
        await self.fetch()

    async def on_schedule(self, event: ScheduleEvent):
        await self.fetch()

    async def fetch(self):
        """Fetch equipment data and update UI."""
        log.info("Fetching equipment data from CAT VisionLink API...")

        try:
            equipment = self.cat_client.get_equipment_data_sync(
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

            # Convert last upload datetime to unix timestamp
            last_updated = None
            if equipment.last_upload_dt:
                last_updated = equipment.last_upload_dt.timestamp()

            # Update UI with equipment data
            self.ui.update(
                engine_running=equipment.engine_running,
                latitude=equipment.latitude,
                longitude=equipment.longitude,
                run_hours=equipment.cumulative_hours,
                odometer_km=equipment.odometer_km,
                fuel_level_percent=equipment.fuel_percent,
                fuel_used_24h=equipment.fuel_consumed_last_24h,
                fuel_used_total=equipment.fuel_consumed_litres,
                last_updated=last_updated,
            )
            await self.ui_manager.update_location_async(
                lat=equipment.latitude,
                long=equipment.longitude,
            )

            # Push UI updates
            if not self.config.hide_ui.value:
                await self.ui_manager.push_async(
                    record_log=True,
                    even_if_empty=True,
                    publish_fields=["currentValue"],
                )
                log.info("Pushed UI updates")

            log.info(
                f"Engine: {equipment.engine_running}, "
                f"Hours: {equipment.cumulative_hours}, "
                f"Fuel: {equipment.fuel_percent}%"
            )

            # Publish tags to tag_values channel
            if equipment.engine_running is not None:
                await self.set_tag("engine_running", equipment.engine_running)
            if equipment.cumulative_hours is not None:
                await self.set_tag("run_hours", equipment.cumulative_hours)
            if equipment.odometer_km is not None:
                await self.set_tag("odometer_km", equipment.odometer_km)
            if equipment.fuel_percent is not None:
                await self.set_tag("fuel_percent", equipment.fuel_percent)

            # Update connection health
            if equipment.last_upload_dt is not None:
                await self.ping_connection(
                    equipment.last_upload_dt,
                    offline_at=equipment.last_upload_dt + timedelta(hours=24),
                )

        except Exception as e:
            log.error(f"Error processing equipment data: {e}", exc_info=True)
