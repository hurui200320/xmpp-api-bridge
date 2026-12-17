"""Inbound dispatch: translated messages into the updates event log and long-poll wakeup."""

from .ingest import UpdateIngestor as UpdateIngestor
from .notify import UpdateNotifier as UpdateNotifier
