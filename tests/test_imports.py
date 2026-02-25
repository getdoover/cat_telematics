"""
Basic tests for the CAT VisionLink processor.

This ensures all modules are importable.
"""


def test_import_processor():
    from cat_visionlink.application import CatVisionlinkApplication

    assert CatVisionlinkApplication


def test_import_ui():
    from cat_visionlink.app_ui import CatVisionlinkUI

    assert CatVisionlinkUI


def test_import_cat_api():
    from cat_visionlink.cat_api import CatApiClient, EquipmentData

    assert CatApiClient
    assert EquipmentData


def test_target_export():
    from cat_visionlink import CatVisionlinkConfig

    assert CatVisionlinkConfig
