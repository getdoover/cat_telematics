from typing import TYPE_CHECKING

from pydoover import ui

if TYPE_CHECKING:
    from .app_config import CatVisionlinkConfig


class CatVisionlinkUI:
    def __init__(self, config: "CatVisionlinkConfig"):
        # Status
        # self.status_icon = ui.StatusIcon("status_icon")
        self.engine_on = ui.BooleanVariable("engine_on", "Engine Running", icon="engine")
        # self.last_updated = ui.DateTimeVariable("last_updated", "Last Data Update")

        # Equipment metrics
        self.run_hours = ui.NumericVariable(
            "run_hours",
            "Engine Hours",
            precision=1,
            units="hrs",
            icon="clock"
        )
        self.odometer = ui.NumericVariable(
            "odometer",
            "Odometer",
            precision=1,
            units="km",
            icon="road",
        )

        self.fuel_level = ui.NumericVariable(
            "fuel_level",
            "Fuel Level",
            precision=0,
            units="%",
            icon="gas-pump",
            display_type="radialGauge",
            ranges=[
                ui.Range("Low", 0, 20, ui.Colour.red),
                ui.Range("Medium", 20, 50, ui.Colour.orange),
                ui.Range("Good", 50, 100, ui.Colour.green),
            ],
        )
        self.fuel_used_24h = ui.NumericVariable(
            "fuel_used_24h",
            "Fuel Used (24h)",
            precision=0,
            units="L",
            icon="gas-pump",
        )
        self.fuel_used_total = ui.NumericVariable(
            "fuel_used_total",
            "Cumulative Fuel",
            precision=0,
            units="L",
            icon="gas-pump",
        )


    def fetch(self):
        return (
            # self.status_icon,
            self.engine_on,
            # self.last_updated,
            # self.location,
            self.run_hours,
            self.odometer,
            # self.fuel,
            # self.connection_info,
            self.fuel_level,
            self.fuel_used_24h,
            self.fuel_used_total,
        )

    def update(
        self,
        engine_running: bool | None = None,
        latitude: float | None = None,
        longitude: float | None = None,
        run_hours: float | None = None,
        odometer_km: float | None = None,
        fuel_level_percent: float | None = None,
        fuel_used_24h: float | None = None,
        fuel_used_total: float | None = None,
        last_updated: float | None = None,
    ):
        # # Update status icon based on engine state
        # if engine_running is True:
        #     self.status_icon.update("on")
        # elif engine_running is False:
        #     self.status_icon.update("off")
        # else:
        #     self.status_icon.update("idle")

        if engine_running is not None:
            self.engine_on.update(engine_running)

        # if latitude is not None and longitude is not None:
        #     self.location.update(latitude, longitude, 0)

        if run_hours is not None:
            self.run_hours.update(run_hours)

        if odometer_km is not None:
            self.odometer.update(odometer_km)

        if fuel_level_percent is not None:
            self.fuel_level.update(fuel_level_percent)

        if fuel_used_24h is not None:
            self.fuel_used_24h.update(fuel_used_24h)

        if fuel_used_total is not None:
            self.fuel_used_total.update(fuel_used_total)

        # if last_updated is not None:
        #     self.last_updated.update(last_updated)
        #     # self.connection_info.update(last_updated)
