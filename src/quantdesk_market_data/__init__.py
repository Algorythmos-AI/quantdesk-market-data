"""quantdesk-market-data: the only holder of the data credentials and of the login's one SIP and one OPRA stream.

It serves quotes, halts, bars, the calendar and its own health to the engines and the execution gateway over an
internal HTTP API, refuses to serve when the data entitlement cannot be proven, and records the tape. It never talks
to the trading host's order routes and holds no trading credential of its own.
"""

__version__ = "0.1.0"

# The one name this service goes by: the `service` field of its health document, the api's scopes and
# `expected_services`, and the stem of its api key id (`market-data-1`).
SERVICE_NAME = "market-data"
API_KEY_ID = f"{SERVICE_NAME}-1"
