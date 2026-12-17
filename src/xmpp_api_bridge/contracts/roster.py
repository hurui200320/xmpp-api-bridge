"""Presence subscription handling contract (the Roster tag of docs/api/openapi.yaml)."""

from typing import Literal

from .base import ApiModel


class SubscriptionRequest(ApiModel):
  """One roster subscription action (schema SubscriptionRequest)."""

  jid: str
  action: Literal["approve", "reject", "subscribe", "remove"]
  remark: str | None = None
