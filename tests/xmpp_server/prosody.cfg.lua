-- Prosody XMPP server configuration for the local integration test server.
--
-- JID domain is xmpp.test, the RFC 2606 reserved TLD, so stanzas can never
-- reach any real server and the test credentials can never authenticate
-- anywhere real.
--
-- This is a full standalone config (the docker image's env template is not
-- used) so every setting is explicit and deterministic for tests.

-- Server identity and administration

-- No server admins: the account under test must hold the same role as the
-- production bridge (a normal registered user); admin status changes
-- permission outcomes in several server modules.
admins = {}

authentication = "internal_hashed"
storage = "internal"

-- Logging: docker collects stdout
log = {
  { levels = { min = "info" }, to = "console" };
}

-- Client connections: STARTTLS on 5222, direct TLS on 5223 (the standard ports)
c2s_ports = { 5222 }
c2s_direct_tls_ports = { 5223 }
c2s_require_encryption = true

-- Server-to-server: enabled for a future second local instance (federation
-- tests). These ports are NOT published to the host by compose.yaml, and the
-- .test domain cannot federate with the real internet.
s2s_ports = { 5269 }
s2s_direct_tls_ports = { 5270 }
-- Allow server dialback (XEP-0220) so local instances can authenticate each
-- other with the local CA / self-signed certificates instead of public PKI.
s2s_secure_auth = false

-- HTTP services: file share upload/download and websocket. HTTPS on 5281 is
-- the canonical listener: slot URLs must be https:// so OMEMO media sends can
-- build valid aesgcm:// URLs (XEP-0454: only https:// URLs may be converted).
-- Plain HTTP on 5280 stays mapped for curl-style debugging only; it is never
-- referenced by generated URLs.
http_ports = { 5280 }
https_ports = { 5281 }
http_interfaces = { "*", "::" }
https_interfaces = { "*", "::" }
-- Upload slot URLs are built from this, so they resolve to the host-mapped
-- port without any DNS record.
http_external_url = "https://127.0.0.1:5281/"

-- No rate limits: the limits module is omitted so deterministic tests are
-- never throttled.

-- XEP-0198 stream management (issue #16): the hibernation window must comfortably outlast a
-- same-client recovery reconnect (seconds) so the successful-resumption test is not flaky, yet
-- stay short enough that the failed-resumption test can pause the relay's accepting socket and
-- wait the hibernated state out deterministically instead of restarting the container.
smacks_hibernation_time = "5s"

modules_enabled = {
  "roster";
  "saslauth";
  "tls";
  "dialback";
  "disco";
  "carbons";
  "pep";       -- PEP/pubsub: required for OMEMO key distribution
  "private";
  "blocklist";
  "vcard4";
  "vcard_legacy";
  "version";
  "ping";
  "smacks";    -- stream management/resumption (XEP-0198), core since 0.12
  "mam";       -- message archive
  "offline";
  "register";  -- kept for password changes; account creation stays disabled
  "websocket"; -- served on the shared HTTP port
  "bookmarks"; -- MUC bookmark sync (XEP-0402), needed for MUC workflows
  "cloud_notify"; -- push notifications (XEP-0357); idle without a push backend
}

-- No in-band registration, but password changes are still allowed for
-- existing accounts.
allow_registration = false

-- Message archive retention
archive_expires_after = "3d"

-- Main virtual host
VirtualHost "xmpp.test"

-- MUC (group chat) component
Component "conference.xmpp.test" "muc"
  modules_enabled = { "muc_mam" }
  muc_log_expires_after = "3d"

-- HTTP file share component
-- Defined manually here (note: the docker env template's option name for the
-- expiry is misspelled, so the template is not a reliable reference).
Component "upload.xmpp.test" "http_file_share"
  -- Upload/download HTTP traffic is served on the shared HTTPS port under the
  -- host the client actually connects to (no DNS involved locally).
  http_host = "127.0.0.1"
  http_file_share_expires_after = "3d"
  -- Modest limits, plenty for tests.
  http_file_share_size_limit = 1 * 1024 * 1024 * 1024
  http_file_share_global_quota = 3 * 1024 * 1024 * 1024
  http_paths = { file_share = "/share" }
  -- only offer upload service to local users, not remote servers
  modules_disabled = { "s2s" }
