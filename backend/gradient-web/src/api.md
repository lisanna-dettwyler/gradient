Gradient is a Nix-based Continuous Integration system. It evaluates Nix flakes,
schedules derivation builds across remote machines, and exposes build artefacts
through an integrated binary cache.

## Authentication

Most endpoints require authentication. Three methods are accepted:

| Method | How to send | How to obtain |
|---|---|---|
| JWT (cookie) | `jwt_token` httpOnly cookie | Set automatically on login |
| JWT (header) | `Authorization: Bearer <token>` | `POST /auth/basic/login` or OIDC flow |
| API Key | `Authorization: Bearer GRAD<key>` | `POST /user/keys` |

Cookie auth is the default for browser clients - the `jwt_token` cookie is set
by the login and OIDC-callback endpoints and cleared on logout. The
`Authorization` header is accepted as a fallback (e.g. for CI/scripts).

### Artefact downloads

`GET /builds/{build}/download/{filename}` serves build artefacts declared in
`nix-support/hydra-build-products`. Access is granted when any of the following
conditions is met:

- The owning project is **public** - no credentials required.
- A short-lived (1 h) **download token** is supplied via `?token=<download_token>`.
  Obtain one from `GET /builds/{build}/download-token` while authenticated.
  Tokens are scoped to the build's derivation and are safe to embed in URLs.
- A valid session (`jwt_token` cookie or `Authorization: Bearer` header) belonging
  to a member of the owning project, or of any project with a build of the
  same derivation (the rule every other build read uses).

## Rate limiting

All HTTP endpoints enforce a per-client-IP token-bucket rate limit. The
limiter keys solely on client IP, so authenticated and anonymous requests
share the same tier. Clients that exceed their bucket receive HTTP
`429 Too Many Requests`. The tier depends on the route:

| Tier | Routes | Refill | Burst |
|---|---|---|---|
| auth | `/auth/basic/login`, `/auth/basic/register`, `/auth/verify-email`, `/auth/resend-verification`, `/auth/oauth/*`, `/auth/oidc/*`, `/auth/cli/start` | 1 req / 6 s | 5 |
| cli-poll | `/auth/cli/poll` | 1 req / s | 10 |
| username-check | `/auth/check-username` | 1 req / 2 s | 15 |
| webhook | `/hooks/*` | 1 req / 20 ms | 1500 |
| cache | `/cache/{cache}/*` (public NAR surface) and `/cache/{cache}/proto` | 1 req / 20 ms | 3000 |
| cache-inspect | `/cache/{cache}/{ls,serve}/*` | 1 req / 333 ms | 180 |
| cache-log | `/cache/{cache}/log/*` | 1 req / 333 ms | 900 |
| cache-upload | `POST /caches/{cache}/nars`, `PUT /caches/{cache}/nars/{hash}/chunk`, `POST /caches/{cache}/nars/{hash}/finalize` | 1 req / 2 ms | 10000 |
| source-upload | `POST /build-requests/source`, `PUT /build-requests/source/{upload}/chunk`, `POST /build-requests/source/{upload}/finalize`, `GET /build-requests/source/by-hash/{hash}` | 1 req / 2 ms | 10000 |
| default | everything else | 1 req / 200 ms | 150 |

A refusal on an upload route (`429`, `503`, `413`, `401`) leaves after the server has read the
request body, so a reverse proxy that streams the body relays the status and its `Retry-After`
instead of answering `502 Bad Gateway` on a closed upstream connection.
A chunk that does not fit the caller's budget for unfinished source uploads
(`max_source_upload_size`) first drops the caller's uploads idle for an hour; a budget that
stays full answers `503` with `Retry-After`, while a single upload above the budget answers `413`.

Client IP is taken from `X-Forwarded-For` / `X-Real-IP` (deployments are
expected behind a reverse proxy), falling back to the connection peer IP.

## Source Uploads

`gradient build` and `gradient run` pack the tracked files of a checkout into one NAR and
stage it in chunks (`PUT /build-requests/source/{upload}/chunk`, upload id
`<blake3 of the NAR>-<nonce>`), then `POST /build-requests/source/{upload}/finalize` stores
the NAR as `/nix/store/<hash>-source` and queues the evaluation. A CI fan-out on one commit
runs dozens of such commands on the same tree, so one upload per source is enough:

- Every finalize records the server's own blake3 hash of the stored NAR with the stored path,
  per project (`finalized_source_nars`).
- `GET /build-requests/source/by-hash/{hash}?project=<p>` answers `present` with the stored
  path and NAR size while the project still holds that NAR (a record whose NAR the garbage
  collection took is dropped and answers `absent`), `in_flight` while another caller is
  uploading or finalizing it, or `absent`. `claim=<upload id>` (the id the caller stages the
  NAR under next) marks an absent hash as in flight for that upload; `wait=<secs>` (at most
  60) holds the answer while the upload in flight lasts, and the client asks again until its
  own bound (the CLI waits five minutes, then uploads). The callers of a CI fan-out share one
  API key: an upload is told apart by its id, not by its account.
- A finalize with `source_hash` in the body and no chunks staged under `{upload}` queues the
  evaluation on the recorded NAR: the same `build-request` task, commit row (`rev`,
  `last_modified`), input overrides and run options as after an upload, and the reply is kept
  for a repeated request under the same upload id. `404` names a hash the project does not
  hold; the client then uploads.
- The in-flight registry lives in the memory of one server instance, like the kept finalize
  replies. A chunk whose upload id starts with the 64-hex hash keeps the upload in flight; an
  upload idle for two minutes, a claim without a chunk for 30 s or a finalize running for
  15 minutes no longer counts, so callers waiting on a dead uploader upload themselves.
  Only the server's hash of the stored NAR names a recorded source: a wrong prefix delays
  other callers, nothing more.
- `GRADIENT_SOURCE_UPLOAD=always` makes the CLI upload without asking (debugging).

## Request Tracing

Every response carries an `x-request-id` header. If the client (or an
upstream reverse proxy) supplies an `x-request-id` on the request, it is
preserved verbatim; otherwise the server mints a UUID v7. Use this id to
correlate client-side traces with server logs - every log line emitted
while the request is in flight (handler, DB, spawned cleanup tasks)
carries the same id.

## Common Response Envelope

Every JSON response is wrapped in a standard envelope:
```json
{ "error": false, "message": <payload> }
```
On errors `"error"` is `true` and `"message"` contains the error description.

## Nix Binary Cache

The integrated Nix binary cache lives outside `/api/v1`. Configure Nix with:
```
substituters = https://gradient.example.com/cache/mycache
trusted-public-keys = gradient.example.com-mycache:...
```
The public key is returned by `GET /api/v1/caches/{cache}/public-key`.

## State Management

Objects whose `managed` field is `true` are controlled by the NixOS module
configuration and cannot be mutated through the API.