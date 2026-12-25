"""The independent XEP-0115 verification-string computation shared by the discovery test suites.

Re-implemented from XEP-0115 section 5.4 on purpose: the issue #14 acceptance criterion is that an
independent client can recompute the bridge's published verification string from its disco#info
response without the XMPP library's generator, so the tests compare against this implementation
rather than calling slixmpp.

Public API: ``xep0115_verstring``.
"""

import base64
import hashlib


def xep0115_verstring(identities: list[tuple[str, str, str, str]], features: set[str]) -> str:
  """The XEP-0115 section 5.4 generation string for identity/feature-only disco#info data.

  ``identities`` are (category, type, lang, name) tuples — empty parts included, as the
  specification requires — sorted and joined with '/', then the sorted feature vars; the sha-1
  digest is base64-encoded. Data forms would contribute further lines, but the bridge and the test
  peers advertise none.
  """
  generation = "<".join(sorted("/".join(identity) for identity in identities)) + "<"
  generation += "<".join(sorted(features)) + "<"
  return base64.b64encode(hashlib.sha1(generation.encode()).digest()).decode()
