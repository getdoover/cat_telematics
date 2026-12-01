"""Installation configuration for the CAT VisionLink processor.

This class is the source of truth for the config schema. `doover app publish`
generates the JSON schema from it at publish time; it is not committed to
doover_config.json.
"""

from pathlib import Path

from pydoover import config
from pydoover.config import ApplicationPosition
from pydoover.processor import ScheduleConfig


class CatVisionlinkConfig(config.Schema):
    """CAT VisionLink configuration."""

    hide_ui = config.Boolean("Hide UI", description="Hide the UI.", default=False)

    cat_api_id = config.String("CAT API ID", description="The CAT API ID.")
    cat_api_secret = config.String("CAT API Secret", description="The CAT API Secret.")
    machine_make = config.String("Machine Make", description="The machine make.")
    machine_model = config.String("Machine Model", description="The machine model.")
    machine_serial = config.String("Machine Serial", description="The machine serial.")

    schedule = ScheduleConfig()
    position = ApplicationPosition()


def export():
    CatVisionlinkConfig.export(
        Path(__file__).parents[2] / "doover_config.json", "cat_visionlink"
    )
