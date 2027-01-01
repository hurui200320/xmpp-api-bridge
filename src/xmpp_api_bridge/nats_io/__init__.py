"""The nats_io package: the only place that imports nats-py and holds the NATS client.

Only this package touches nats-py (AGENTS.md, "NATS access through the wrapper"); other packages receive
typed methods and plain value objects and never see nats-py client objects, JetStream API dictionaries,
or nats-py error types. This slice (issue #11) owns the connection lifecycle, the expected-stream
validation, the publication gate and rebuild, the ordered event publication (ConnectionEvent), and the
runtime-status reporting for the conditions it owns; RPC subscriptions arrive with their own slices.

Package-public names: ``NatsConnection``, ``NatsConnectError``, ``EventPublisher``, ``PublicationFailure``,
``REVALIDATION_RETRY_DELAY_SECONDS``, ``StreamValidationOutcome``, and ``ValidationFailureReason``. The ``wire``,
``validation``, ``connection``, and ``publish`` modules are package-internal: cross-package callers import only from
``xmpp_api_bridge.nats_io``; the white-box tests of this package may import the modules directly
(AGENTS.md, "Underscore means internal").
"""

from xmpp_api_bridge.nats_io.connection import REVALIDATION_RETRY_DELAY_SECONDS, NatsConnection
from xmpp_api_bridge.nats_io.publish import EventPublisher, PublicationFailure
from xmpp_api_bridge.nats_io.validation import StreamValidationOutcome, ValidationFailureReason
from xmpp_api_bridge.nats_io.wire import NatsConnectError

__all__ = [
  "NatsConnection",
  "NatsConnectError",
  "EventPublisher",
  "PublicationFailure",
  "REVALIDATION_RETRY_DELAY_SECONDS",
  "StreamValidationOutcome",
  "ValidationFailureReason",
]
