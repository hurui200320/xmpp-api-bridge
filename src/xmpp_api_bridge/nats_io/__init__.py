"""The nats_io package: the only place that imports nats-py and holds the NATS client.

Only this package touches nats-py (AGENTS.md, "NATS access through the wrapper"); other packages receive
typed methods and plain value objects and never see nats-py client objects, JetStream API dictionaries,
or nats-py error types. This slice (issue #10) owns the connection lifecycle, the expected-stream
validation, and the runtime-status reporting for the conditions it owns; event publication and RPC
subscriptions arrive with their own slices.

Package-public names: ``NatsConnection``, ``StreamValidationOutcome``, and ``ValidationFailureReason``.
The ``wire``, ``validation``, and ``connection`` modules are package-internal: cross-package callers
import only from ``xmpp_api_bridge.nats_io``; the white-box tests of this package may import the modules
directly (AGENTS.md, "Underscore means internal").
"""

from xmpp_api_bridge.nats_io.connection import NatsConnection
from xmpp_api_bridge.nats_io.validation import StreamValidationOutcome, ValidationFailureReason

__all__ = [
  "NatsConnection",
  "StreamValidationOutcome",
  "ValidationFailureReason",
]
