"""slixmpp wrapper package: the only place that imports slixmpp (see AGENTS.md, "XMPP access through the wrapper")."""

from .client import BRIDGE_PLUGINS as BRIDGE_PLUGINS
from .client import BridgeXmppClient as BridgeXmppClient
from .client import InboundCallback as InboundCallback
from .client import build_client as build_client
from .errors import XmppConnectionError as XmppConnectionError
from .errors import XmppError as XmppError
from .errors import XmppInvalidRecipient as XmppInvalidRecipient
from .errors import XmppNotConnectedError as XmppNotConnectedError
from .translator import InboundMessage as InboundMessage
from .translator import translate_inbound_message as translate_inbound_message
