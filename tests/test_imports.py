"""
Basic tests for the CAT VisionLink processor.

This ensures all modules are importable.
"""


def test_import_processor():
    from cat_visionlink.application import CatVisionlinkApplication

    assert CatVisionlinkApplication
    assert CatVisionlinkApplication.config_cls is not None
    assert CatVisionlinkApplication.tags_cls is not None
    assert CatVisionlinkApplication.ui_cls is not None


def test_import_ui():
    from pydoover.ui import UI

    from cat_visionlink.app_ui import CatVisionlinkUI

    assert issubclass(CatVisionlinkUI, UI)


def test_import_tags():
    from cat_visionlink.app_tags import CatVisionlinkTags

    assert CatVisionlinkTags


def test_import_cat_api():
    from cat_visionlink.cat_api import CatApiClient, EquipmentData

    assert CatApiClient
    assert EquipmentData


def test_config():
    from cat_visionlink.app_config import CatVisionlinkConfig

    schema = CatVisionlinkConfig.to_schema()
    assert isinstance(schema, dict)
    assert len(schema["properties"]) > 0
