"""
Configuration export for CAT VisionLink processor.

For cloud processors, the config schema is defined directly in doover_config.json.
This module provides the export function required by the Doover CLI.
"""

import json
from pathlib import Path

from pydoover import config, ui
from pydoover.ui import Colour
from pydoover.cloud.processor import ScheduleConfig, SubscriptionConfig

class CatVisionlinkConfig(config.Schema):
    """CAT VisionLink configuration."""

    def __init__(self):

        self.hide_ui = config.Boolean("Hide UI", description="Hide the UI.", default=False)

        self.cat_api_id = config.String("CAT API ID", description="The CAT API ID.")
        self.cat_api_secret = config.String("CAT API Secret", description="The CAT API Secret.")
        self.machine_make = config.String("Machine Make", description="The machine make.")
        self.machine_model = config.String("Machine Model", description="The machine model.")
        self.machine_serial = config.String("Machine Serial", description="The machine serial.")

        self.schedule = ScheduleConfig()


def export():
    CatVisionlinkConfig().export(
        Path(__file__).parents[2] / "doover_config.json", "cat_visionlink"
    )

if __name__ == "__main__":
    export()