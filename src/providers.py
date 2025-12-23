class StaticExpectedCountProvider:
    """
    Placeholder for Service Delivery system.
    Used in local dev and tests.
    """

    def __init__(self, expected_count: int):
        self.expected_count = expected_count

    def get_expected_policy_count(self) -> int:
        return self.expected_count

    def get_expected_claim_count(self) -> int:
        return self.expected_count
