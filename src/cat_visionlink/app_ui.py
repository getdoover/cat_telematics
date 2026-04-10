from pydoover import ui
from pydoover.ui import Colour, Widget

from .app_tags import CatVisionlinkTags


class CatVisionlinkUI(ui.UI, hidden="$config.app().hide_ui"):
    engine_on = ui.BooleanVariable(
        "Engine Running",
        value=CatVisionlinkTags.engine_running,
        icon="engine",
    )

    run_hours = ui.NumericVariable(
        "Engine Hours",
        value=CatVisionlinkTags.run_hours,
        precision=1,
        units="hrs",
        icon="clock",
    )

    odometer = ui.NumericVariable(
        "Odometer",
        value=CatVisionlinkTags.odometer_km,
        precision=1,
        units="km",
        icon="road",
    )

    fuel_level = ui.NumericVariable(
        "Fuel Level",
        value=CatVisionlinkTags.fuel_level,
        precision=0,
        units="%",
        icon="gas-pump",
        form=Widget.linear,
        ranges=[
            ui.Range("Low", 0, 20, Colour.red),
            ui.Range("Medium", 20, 50, Colour.orange),
            ui.Range("Good", 50, 100, Colour.green),
        ],
    )

    fuel_used_24h = ui.NumericVariable(
        "Fuel Used (24h)",
        value=CatVisionlinkTags.fuel_used_24h,
        precision=0,
        units="L",
        icon="gas-pump",
    )

    fuel_used_total = ui.NumericVariable(
        "Cumulative Fuel",
        value=CatVisionlinkTags.fuel_used_total,
        precision=0,
        units="L",
        icon="gas-pump",
    )


def export():
    from pathlib import Path

    CatVisionlinkUI(None, None, None).export(
        Path(__file__).parents[2] / "doover_config.json", "cat_visionlink"
    )
