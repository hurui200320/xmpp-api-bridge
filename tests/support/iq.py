"""White-box assertions for the slixmpp resources a bridge IQ registers (see xmpp/iq_correlation.py)."""

import unittest

from slixmpp import ClientXMPP

from xmpp_api_bridge.xmpp import XmppClient


def registered_client(bridge: XmppClient) -> ClientXMPP:
  client = bridge._client  # pyright: ignore[reportPrivateUsage] — inspect the live slixmpp seam in tests only
  assert client is not None
  return client


def assert_iq_released(test: unittest.TestCase, client: ClientXMPP, iq_id: str) -> None:
  test.assertNotIn(f"IqTimeout_{iq_id}", client.scheduled_events)
  test.assertFalse(client.remove_handler(f"IqCallback_{iq_id}"), f"IQ callback for {iq_id} survived settlement")
