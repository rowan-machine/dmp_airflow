from typing import Protocol
import yaml


class ExpectedCountProvider(Protocol):
    def get_expected_count(self, dataset: str) -> int:
        ...


class YamlExpectedCountProvider:
    """
    Reads expected dataset counts from a YAML config file.

    Expected format:

    policies:
      expected_count: 2

    claims:
      expected_count: 5
    """

    def __init__(self, path: str):
        with open(path, "r") as f:
            self.config = yaml.safe_load(f) or {}

    def get_expected_count(self, dataset: str) -> int:
        try:
            return int(self.config[dataset]["expected_count"])
        except KeyError:
            raise ValueError(
                f"No expected count configured for dataset '{dataset}'"
            )


def validate_dataset_count(
    *,
    dataset: str,
    actual_count: int,
    provider: ExpectedCountProvider,
) -> None:
    expected = provider.get_expected_count(dataset)

    if actual_count != expected:
        raise ValueError(
            f"{dataset} count validation failed: "
            f"expected={expected}, actual={actual_count}"
        )
