"""Raw stanza escape-hatch contracts (the Raw XMPP tag of docs/api/openapi.yaml)."""

from pydantic import Field

from .base import ApiModel


class RawStanzaRequest(ApiModel):
  """A raw message or presence stanza (schema RawStanzaRequest)."""

  xml: str


class IqRequest(ApiModel):
  """A raw iq request (schema IqRequest)."""

  xml: str
  # `null` and omitted both mean "use the schema default" (15 seconds); the
  # iq handler applies it, this model only mirrors the wire shape
  # (docs/api/openapi.yaml, schema IqRequest).
  timeout_seconds: int | None = Field(default=None, ge=1, le=60)


class IqResponse(ApiModel):
  """The awaited iq response stanza (schema IqResponse)."""

  response_xml: str
