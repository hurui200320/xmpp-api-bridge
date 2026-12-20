"""The probe package: the bridge's single owner of the minimal HTTP health-probe listener.

Only this package parses bounded probe HTTP requests and writes probe responses (AGENTS.md, "Minimal probe
ownership"); the listener contract — endpoints, wire rules, admission bounds, lifecycle — lives in
docs/40-Health-Probe.md, the design source of truth; the ``listener`` module docstring records the
implementation mechanics and the public API.

Package-public names: ``ProbeListener`` and ``ProbeListenerError``.
"""

from xmpp_api_bridge.probe.listener import ProbeListener, ProbeListenerError

__all__ = ["ProbeListener", "ProbeListenerError"]
