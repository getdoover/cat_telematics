from typing import Any

from pydoover.processor import run_app

from .application import CatVisionlinkApplication


def handler(event: dict[str, Any], context):
    """
    Run the application.
    """
    run_app(CatVisionlinkApplication(), event, context)
