from typing import Any

from pydoover.cloud.processor import run_app

from .application import CatVisionlinkApplication
from .app_config import CatVisionlinkConfig


def handler(event: dict[str, Any], context):
    """
    Run the application.
    """
    CatVisionlinkConfig.clear_elements()
    run_app(CatVisionlinkApplication(config=CatVisionlinkConfig()), event, context)
