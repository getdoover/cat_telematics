from pydoover.tags import Tag, Tags


class CatVisionlinkTags(Tags):
    engine_running = Tag("boolean", default=None)
    run_hours = Tag("number", default=None)
    odometer_km = Tag("number", default=None)
    fuel_percent = Tag("number", default=None)
    fuel_level = Tag("number", default=None)
    fuel_used_24h = Tag("number", default=None)
    fuel_used_total = Tag("number", default=None)
