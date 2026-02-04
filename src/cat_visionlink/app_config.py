"""
Configuration export for CAT VisionLink processor.

For cloud processors, the config schema is defined directly in doover_config.json.
This module provides the export function required by the Doover CLI.
"""

import json
from pathlib import Path


def export():
    """Export config - for processors this is a no-op as config is in doover_config.json."""
    config_path = Path(__file__).parents[2] / "doover_config.json"

    # Verify the config file exists and is valid JSON
    with open(config_path) as f:
        config = json.load(f)

    print(f"Config valid: {list(config.keys())}")


if __name__ == "__main__":
    export()
