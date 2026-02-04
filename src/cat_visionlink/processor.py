"""
CAT VisionLink Processor

A Doover cloud processor that fetches equipment telemetry data from the
CAT VisionLink API and updates the device UI.
"""

import logging
from datetime import datetime

from pydoover.cloud.processor import ProcessorBase

from .cat_api import CatApiClient
from .app_ui import CatVisionlinkUI

log = logging.getLogger()


class target(ProcessorBase):
    """CAT VisionLink telematics processor."""

    def setup(self):
        """Initialize the processor."""
        log.info("Setting up CAT VisionLink processor")

        # Get configuration from deployment config
        self.cat_api_id = self.deployment_config.get("cat_api_id")
        self.cat_api_secret = self.deployment_config.get("cat_api_secret")
        self.machine_make = self.deployment_config.get("machine_make")
        self.machine_model = self.deployment_config.get("machine_model")
        self.machine_serial = self.deployment_config.get("machine_serial_number")

        if not all([self.cat_api_id, self.cat_api_secret, self.machine_make,
                    self.machine_model, self.machine_serial]):
            log.error("Missing required configuration parameters")
            return

        # Initialize UI
        self.ui = CatVisionlinkUI()
        self.ui_manager.add_children(*self.ui.fetch())

        # Initialize API client
        self.cat_client = CatApiClient(
            client_id=self.cat_api_id,
            client_secret=self.cat_api_secret,
        )

        log.info(
            f"Initialized for {self.machine_make} {self.machine_model} "
            f"(S/N: {self.machine_serial})"
        )

    def process(self):
        """Fetch equipment data and update UI."""
        log.info("Fetching equipment data from CAT VisionLink API...")

        try:
            equipment = self.cat_client.get_equipment_data_sync(
                make=self.machine_make,
                model=self.machine_model,
                serial=self.machine_serial,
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

            # Push UI updates
            self.ui_manager.push()

            log.info(
                f"Updated UI - Engine: {equipment.engine_running}, "
                f"Hours: {equipment.cumulative_hours}, "
                f"Fuel: {equipment.fuel_percent}%"
            )

        except Exception as e:
            log.error(f"Error processing equipment data: {e}", exc_info=True)

    def close(self):
        """Clean up resources."""
        if hasattr(self, 'cat_client') and self.cat_client:
            self.cat_client.close_sync()
