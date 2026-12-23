from __future__ import annotations

from pathlib import Path

import pytest

from manufacturing_digital_twin.metadata import PlantMetadata, load_metadata


@pytest.fixture(scope="session")
def metadata() -> PlantMetadata:
    return load_metadata(Path("config/devices.json"))
