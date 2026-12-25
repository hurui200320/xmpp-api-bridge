"""Unit tests for the fake server's own IQ block-boundary parsing.

The scripted scenarios observe the bridge's wire output through ``_ScriptedPeer.take_iq``; these
tests pin the boundary rules that observation relies on (``_iq_block_end``): the self-closing form
slixmpp uses for empty answers, the wait for ``</iq>`` when children are present, and the
earliest-boundary rule that keeps a self-closing iq followed by another iq from being returned as
one concatenated block.
"""

import unittest

from .fake_xmpp_server import _iq_block_end  # pyright: ignore[reportPrivateUsage]


class IqBlockBoundaryTest(unittest.TestCase):
  """The block-boundary rules of ``_iq_block_end``."""

  def test_block_with_children_ends_at_its_closer(self) -> None:
    buffer = b"<iq id='a' type='result'><query xmlns='urn:x'/></iq>"
    self.assertEqual(_iq_block_end(buffer, 0), len(buffer))

  def test_childless_block_ends_at_the_self_close(self) -> None:
    buffer = b"<iq id='a' type='result'/>"
    self.assertEqual(_iq_block_end(buffer, 0), len(buffer))

  def test_self_closing_child_waits_for_the_outer_closer(self) -> None:
    # A nested self-closing element must not end the outer block: the '<' between the open tag and
    # the child's '/>' marks children, so the block ends at its own '</iq>'.
    buffer = b"<iq id='a' type='get'><ping xmlns='urn:xmpp:ping'/></iq>"
    self.assertEqual(_iq_block_end(buffer, 0), len(buffer))

  def test_self_closing_block_before_another_iq_is_returned_alone(self) -> None:
    # The earliest boundary wins: the self-closing iq is returned alone, never concatenated with the
    # block behind it.
    first = b"<iq id='a' type='result'/>"
    buffer = first + b"<iq id='b' type='result'><query xmlns='urn:x'/></iq>"
    self.assertEqual(_iq_block_end(buffer, 0), len(first))

  def test_children_block_before_a_later_self_closing_iq(self) -> None:
    # The '</iq>' boundary can also win: it ends the first block even though a self-closing iq
    # follows it.
    first = b"<iq id='a' type='result'><query xmlns='urn:x'/></iq>"
    buffer = first + b"<iq id='b' type='result'/>"
    self.assertEqual(_iq_block_end(buffer, 0), len(first))

  def test_incomplete_block_returns_none(self) -> None:
    self.assertIsNone(_iq_block_end(b"<iq id='a' type='result'><query xmlns='urn:x'/>", 0))
    self.assertIsNone(_iq_block_end(b"<iq id='a' type='result'", 0))

  def test_scan_respects_the_start_offset(self) -> None:
    # Both boundary searches begin at ``start``, so noise before it cannot produce a boundary.
    prefix = b"leading <presence/> noise "
    block = b"<iq id='a' type='result'/>"
    self.assertEqual(_iq_block_end(prefix + block, len(prefix)), len(prefix) + len(block))
