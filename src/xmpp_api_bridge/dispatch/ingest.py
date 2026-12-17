"""Inbound dispatch: translated messages into rows of the updates event log.

The inbound pipeline follows the atomic order required by the architecture
invariants (AGENTS.md, "Internal architecture invariants"): translate, persist
into ``updates`` with an immediate commit, then wake the long-poll waiters.
The OMEMO phase extends the front of this pipeline with the decrypt step;
skipping the commit before the wake would lose messages to re-fetching, which
the Double Ratchet makes impossible.
"""

from ..db import UpdatesRepository
from ..xmpp import InboundMessage
from .notify import UpdateNotifier


class UpdateIngestor:
  """Stores translated inbound messages and wakes update waiters."""

  def __init__(
    self,
    *,
    updates: UpdatesRepository,
    notifier: UpdateNotifier,
    store_raw_xml: bool,
  ) -> None:
    self._updates = updates
    self._notifier = notifier
    self._store_raw_xml = store_raw_xml

  async def ingest(self, message: InboundMessage) -> None:
    """Store one inbound message; dedup collisions are dropped silently.

    The payload JSON is the ``MessageUpdate`` contract without its envelope
    fields: ``event_id`` depends on the row's ``seq`` and is materialized by
    the read path from ``(created_at_ms, seq)``, and ``raw_xml`` lives in its
    own column, controlled by the ``storage.store_raw_xml`` setting. The
    ``type`` discriminator stays inside the payload so the stored JSON alone
    reconstructs a complete update; the row's ``type`` column duplicates it
    for type-filtered queries. A dedup collision (the same ``dedup_key``
    already stored) means the message is already in the log; the wake happens
    only after a row was actually committed.
    """
    payload = message.update.model_dump(mode="json", exclude={"event_id", "raw_xml"})
    seq = await self._updates.insert(
      update_type=message.update.type,
      payload=payload,
      raw_xml=message.raw_xml if self._store_raw_xml else None,
      dedup_key=message.dedup_key,
    )
    if seq is None:
      return
    await self._notifier.wake()
