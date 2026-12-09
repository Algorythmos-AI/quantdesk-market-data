"""Refusals specific to market data. Each is a core FailClosedError: a caller that catches one serves nothing."""

from __future__ import annotations

from quantdesk_core.errors import FailClosedError


class FeedNotNamed(FailClosedError):
    """A data request that does not name exactly one allowed feed (an unnamed feed follows the subscription: B9)."""


class FeedPaused(FeedNotNamed):
    """A request that names a paused feed (IEX, indicative). Refused before any request; there is no fallback."""


class RateLimited(FailClosedError):
    """Alpaca answered 429. The budget was halved and the owner paged; nothing is retried behind the caller's back."""


class BudgetExhausted(FailClosedError):
    """No request token is available within the caller's wait. The request was not sent."""


class DataAuthError(FailClosedError):
    """The data host refused the credentials (401) or the subscription (403)."""


class UpstreamError(FailClosedError):
    """The data host answered 5xx, or an answer that is not the documented shape."""


class EntitlementError(FailClosedError):
    """SIP or OPRA did not answer 200. The service refuses to serve data."""


class StreamError(FailClosedError):
    """A stream protocol failure: an error frame, an unreadable frame, an unexpected close."""


class QuoteNotFound(FailClosedError):
    """The feed answered but holds no quote for the symbol asked about."""


class PruneRefused(FailClosedError):
    """The tape prune cannot decide anything safely (no retention set, no bucket, no tape root). Nothing is deleted."""


class TapeLocked(FailClosedError):
    """The tape root's lock is held by another prune or archive run, or cannot be taken. This run does nothing.
    `read_only` says the lock file could not be created because the file system is read-only."""

    read_only: bool = False
