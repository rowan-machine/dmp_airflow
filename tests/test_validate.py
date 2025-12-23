import pytest

from validate import (
    validate_dataset_count,
    YamlExpectedCountProvider,
)


def test_validate_dataset_count_passes(tmp_path):
    config = tmp_path / "validation.yml"
    config.write_text(
        """
policies:
  expected_count: 2
"""
    )

    provider = YamlExpectedCountProvider(str(config))

    # should not raise
    validate_dataset_count(
        dataset="policies",
        actual_count=2,
        provider=provider,
    )


def test_validate_dataset_count_fails(tmp_path):
    config = tmp_path / "validation.yml"
    config.write_text(
        """
policies:
  expected_count: 3
"""
    )

    provider = YamlExpectedCountProvider(str(config))

    with pytest.raises(ValueError, match="expected=3, actual=2"):
        validate_dataset_count(
            dataset="policies",
            actual_count=2,
            provider=provider,
        )


def test_missing_dataset_config_raises(tmp_path):
    config = tmp_path / "validation.yml"
    config.write_text(
        """
claims:
  expected_count: 5
"""
    )

    provider = YamlExpectedCountProvider(str(config))

    with pytest.raises(ValueError, match="No expected count configured"):
        validate_dataset_count(
            dataset="policies",
            actual_count=2,
            provider=provider,
        )
