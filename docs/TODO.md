+ Apache 2.0 for OpenAPI schema
+ workflow/pipeline to run test (Lint, typecheck, test, build)
+ Dockerfile for the project, add workflow to publish to ghcr
+ Docker/ghcr images containing the OMEMO dependencies (slixmpp-omemo / python-omemo, AGPL-3.0-only) have an effective
  combined license of AGPL-3.0-only: state this in README and the org.opencontainers.image.licenses label when the
  image is published
+ If client SDK generation (OpenAPI Generator / Kiota) is ever used instead of hand-written DTOs, revisit
  RecipientError's if/then in docs/api/openapi.yaml (generator support for if/then is weak); hand-written DTOs are
  unaffected
