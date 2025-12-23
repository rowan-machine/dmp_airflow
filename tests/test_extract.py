import json
import tempfile
from pathlib import Path

import pytest

from extract import (
    extract_from_json_file,
    extract,
)


# =============================================================================
# JSON file extraction
# =============================================================================

def test_extract_from_json_file_valid():
    data = [
        {"policy_id": "P1", "premium_usd": 100},
        {"policy_id": "P2", "premium_usd": 200},
    ]

    with tempfile.NamedTemporaryFile(mode="w", suffix=".json", delete=False) as f:
        json.dump(data, f)
        path = f.name

    try:
        result = extract_from_json_file(path)

        assert isinstance(result, list)
        assert len(result) == 2
        assert result[0]["policy_id"] == "P1"
    finally:
        Path(path).unlink()


def test_extract_from_json_file_missing_file():
    with pytest.raises(FileNotFoundError):
        extract_from_json_file("does_not_exist.json")


def test_extract_from_json_file_invalid_top_level():
    with tempfile.NamedTemporaryFile(mode="w", suffix=".json", delete=False) as f:
        json.dump({"not": "a list"}, f)
        path = f.name

    try:
        with pytest.raises(ValueError, match="top-level"):
            extract_from_json_file(path)
    finally:
        Path(path).unlink()


def test_extract_from_json_file_invalid_row_type():
    data = [
        {"policy_id": "P1"},
        ["not", "a", "dict"],
    ]

    with tempfile.NamedTemporaryFile(mode="w", suffix=".json", delete=False) as f:
        json.dump(data, f)
        path = f.name

    try:
        with pytest.raises(ValueError, match="index"):
            extract_from_json_file(path)
    finally:
        Path(path).unlink()


# =============================================================================
# Dispatcher behavior
# =============================================================================

def test_extract_dispatcher_json():
    data = [{"id": 1}]

    with tempfile.NamedTemporaryFile(mode="w", suffix=".json", delete=False) as f:
        json.dump(data, f)
        path = f.name

    try:
        result = extract(
            source_type="json",
            path=path,
        )

        assert result == data
    finally:
        Path(path).unlink()


def test_extract_dispatcher_invalid_source():
    with pytest.raises(ValueError, match="Unsupported source_type"):
        extract(source_type="unknown")
