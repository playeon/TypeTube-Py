from dataclasses import dataclass
from typing import Any, Optional


@dataclass
class RateLimitInfo:
    limit: Optional[int] = None
    remaining: Optional[int] = None
    reset: Optional[int] = None
    retry_after: Optional[int] = None


class TypeTubeError(Exception):
    def __init__(
        self,
        message: str,
        code: str = "UNKNOWN_ERROR",
        status_code: int = 500,
        details: Any = None,
        retry_after: Optional[int] = None,
        rate_limit: Optional[RateLimitInfo] = None,
    ) -> None:
        super().__init__(message)
        self.code = code
        self.status_code = status_code
        self.details = details
        self.retry_after = retry_after
        self.rate_limit = rate_limit

    @property
    def is_rate_limited(self) -> bool:
        return self.status_code == 429
