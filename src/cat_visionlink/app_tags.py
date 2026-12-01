from pydoover import tags


class CatVisionlinkTags(tags.Tags):
    engine_running = tags.Boolean(default=None)
    run_hours = tags.Number(default=None)
    odometer_km = tags.Number(default=None)
    fuel_percent = tags.Number(default=None)
    fuel_level = tags.Number(default=None)
    fuel_used_24h = tags.Number(default=None)
    fuel_used_total = tags.Number(default=None)
