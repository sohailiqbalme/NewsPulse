"""newspulse — Python SDK for indirect PSX macro/sector catalyst signals.

The scrapers and classifier live in the Go core (newspulsed); this package
is a thin, typed client over the language-neutral wire contract
(openapi.yaml + schemas/signal.json + asyncapi.yaml).
"""

from .client import (
    AsyncNewsPulseClient,
    SourceType,
    Entity,
    NotFoundError,
    NewsPulseClient,
    NewsPulseError, Provenance,
    Signal,
    SignalPage,
)

__version__ = "0.2.0"

__all__ = [
    "AsyncNewsPulseClient",
    "SourceType",
    "Entity",
    "NotFoundError",
    "NewsPulseClient",
    "NewsPulseError, Provenance",
    "Signal",
    "SignalPage",
    "__version__",
]
