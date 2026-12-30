# Deploy MoqCast

**English** · [Simplified Chinese](../zh-CN/deployment/server.md) · [Documentation](../README.md)

Use [local Compose](#local-demo) for a browser test on one machine or [public Compose](#public-deployment) for a host with a DNS name and trusted TLS certificate. Both require Docker Engine and the Compose plugin. To run the Rust services directly, see [Run with Cargo](#run-with-cargo).

## Local demo

Run from the repository root on a trusted development machine. [Local Compose](../../docker-compose.yml) publishes ports on the host's network interfaces and uses well-known development credentials. Restrict inbound traffic.

```sh
docker compose up --build
```

In another terminal, wait for Signaling to return `ok`. The first check can return 503 while Signaling discovers the relay certificate.

```sh
curl -fsS --retry 10 --retry-delay 1 --retry-connrefused http://127.0.0.1:8080/readyz
```

| Address | Purpose |
| --- | --- |
| [Web Demo](http://127.0.0.1:5173) | Follow the [quick start](../../README.md#quick-start) to publish and watch in separate windows. Browsers allow camera access on loopback. |
| [Admin Console](http://127.0.0.1:5174) | Enter `local-dev-admin-secret` to inspect rooms and streams. |
| `127.0.0.1:8080/tcp` | Signaling REST and WebSocket API |
| `127.0.0.1:4443/udp` | Relay WebTransport endpoint |
| `127.0.0.1:4444/tcp` | Relay health, stats and management endpoints |

Inspect relay stats from the host with the development token.

```sh
curl -fsS -H 'x-moqcast-stats-token: local-dev-stats-token' http://127.0.0.1:4444/stats
```

Stop with `docker compose down` from the repository root. Host files in `.local/certs/`, `.local/logs/` and `.local/data/` survive container recreation.

### Local certificate discovery

The relay creates a self-signed identity if its certificate or key is missing. With `relay.certificate_hash_enabled: true` and no explicit hash, Signaling fetches `/v1/media/certificate-hash` from the relay management address using the stats token every two seconds. The Web Demo uses the returned `media_certificate_hash` with WebTransport's `serverCertificateHashes`. The [native CLI](../../apps/cli/README.md#prepare-local-configuration) handles trust separately.

Before the first successful fetch or after six seconds without a fresh fingerprint, readiness and session creation return 503. Check the relay logs, stats URL and token. Existing expired certificates need replacement. After replacing the pair, restart the relay and wait for readiness again.

## Run with Cargo

To run just the two Rust services on the host, stop any Compose services using the same ports. Copy the local templates from the repository root and edit only the copies. Paths inside each YAML file are relative to its directory.

```sh
mkdir -p .local/config .local/certs .local/data .local/logs
cp -n deploy/config/*.local.yaml .local/config/
```

| File in `.local/config/` | Field | Host value |
| --- | --- | --- |
| `moqcast-relay.local.yaml` | `tls.cert_pem` | `../certs/moqcast-relay.cert.pem` |
| Same | `tls.key_pem` | `../certs/moqcast-relay.key.pem` |
| `moqcast-signaling.local.yaml` | `registry_path` | `../data/registry.json` |
| Same | `relay.stats_url` | `http://127.0.0.1:4444/stats` |
| Both | `logging.directory` | `../logs` |

Start Relay first and Signaling in a second terminal.

```sh
cargo run --locked -p moqcast-relay -- -c .local/config/moqcast-relay.local.yaml
```

```sh
cargo run --locked -p moqcast-signaling -- -c .local/config/moqcast-signaling.local.yaml
```

Wait for [Signaling readiness](http://127.0.0.1:8080/readyz) to return `ok`. You can now connect the [CLI](../../apps/cli/README.md) or a [browser application](../../packages/web-sdk/README.md#set-up-the-workspace). If your clients already trust the relay certificate and it matches the endpoint, set `relay.certificate_hash_enabled: false` to disable [fingerprint discovery](#local-certificate-discovery).

## Public deployment

### Prepare the host

Point your domain at a host that accepts **both TCP and UDP on port 443**. [Nginx](../../deploy/nginx.public.conf) redirects HTTP on TCP 80, serves the Web Demo at `/` and Admin Console at `/admin/`, and proxies `/v1/`, WebSocket upgrades and `/healthz` to Signaling over the internal network. UDP 443 maps directly to the relay's UDP 4443. Keep TCP 4444, `/readyz` and `/metrics` private.

Copy only the [Compose file](../../deploy/docker-compose.public.yml), Nginx configuration and [public templates](../../deploy/config) to a directory outside Git. Run the following once from the repository root. Existing copies are preserved.

```sh
umask 077
dest="$HOME/moqcast-deploy"
mkdir -p "$dest/deploy/config" "$dest/deploy/certs"
cp -n deploy/docker-compose.public.yml deploy/nginx.public.conf "$dest/deploy/"
cp -n deploy/config/*.public.yaml "$dest/deploy/config/"
cd "$dest"
```

### Configure access and TLS

The Rust services read their settings from YAML at startup. They do not expand environment variables in these files. Restart the affected services after changing a setting.

1. In `deploy/docker-compose.public.yml`, pin the web, admin, signaling and relay images to the same release version (use the version number without the leading `v`). The supplied images target Linux amd64. Authenticate to GHCR if the packages are private.
2. Edit `deploy/config/moqcast-relay.public.yaml` and `deploy/config/moqcast-signaling.public.yaml`. Replace every placeholder. Set the same random `auth.media_token_secret` in both. Use a different secret for Relay `auth.stats_token` and Signaling `relay.stats_token`, which must match each other.
3. In Signaling, change `relay.media_endpoint` to your public URL, for example `https://moq.example.com/moq`. Keep `relay.certificate_hash_enabled: false` for public CA trust. Install the matching chain and private key as `deploy/certs/fullchain.pem` and `deploy/certs/privkey.pem`. Both Nginx and Relay read them. Arrange renewal separately.
4. **Protect session creation before exposing the service.** The template accepts client-supplied identities. Restrict access to trusted users or configure an [authenticating gateway](#session-creation). The included proxy does not authenticate users. To enable read-only administration, set an independent `auth.admin_secret` and restrict access to `/admin/` and `/v1/admin/`.

### Session creation

With `auth.session_creation_secret: null`, Signaling accepts identities supplied in the request. For authenticated creation, route `POST /v1/session` through a trusted gateway and set a separate creation secret. The gateway must authenticate the caller, authorize the room and role, replace caller-supplied identity headers and supply all five headers below. Block direct access around the gateway.

```http
Authorization: Bearer <session_creation_secret>
x-moqcast-tenant-id: demo
x-moqcast-room-id: live_123
x-moqcast-user-id: web_viewer
x-moqcast-publisher-id: web_publisher
```

The [identity handler](../../services/signaling/src/session/auth.rs) requires all four identity fields for both roles. They override the body. For a subscriber the last header selects the target. For a publisher the server uses the authenticated user as publisher and clears the target. The bundled proxy does not inject these headers. Enabling the secret without a gateway causes ordinary client requests to fail with 401.

### Start and verify

From the directory containing the deployment copy of `deploy/`, run these commands in order. Resolve any errors before continuing.

```sh
docker compose -f deploy/docker-compose.public.yml config -q
docker compose -f deploy/docker-compose.public.yml pull
docker compose -f deploy/docker-compose.public.yml up -d
docker compose -f deploy/docker-compose.public.yml ps
```

Open your HTTPS site and [publish and watch](../../README.md#quick-start) from separate browser windows. A working page alone only tests TCP. Confirm that video reaches the viewer over UDP.

## Monitoring

On the public deployment host, inspect the last 15 minutes of service logs. Replace the example hostname with your domain.

```sh
docker compose -f deploy/docker-compose.public.yml logs --since 15m signaling relay
curl -fsS https://moq.example.com/healthz
```

| Symptom | What to check |
| --- | --- |
| The page loads but media never connects | Verify UDP 443, the hostname in `relay.media_endpoint` and the relay certificate chain. |
| Session creation returns 401 | Check the [gateway credentials and identity headers](#session-creation). |
| Signaling returns 503 | Check `/readyz` directly on the internal Signaling listener. If certificate discovery is enabled, verify the relay address and stats token. |
| The Admin Console reports an unavailable relay | Signaling polls `relay.stats_url` every two seconds. After six seconds without a successful response, relay counters can appear as zero. Check the internal URL and both stats tokens. |

For read-only statistics, open `/admin/` and enter the configured admin token. Keep the relay token on the server. Collect Prometheus metrics from the internal Signaling endpoint at `/metrics`. See the [detailed operations guide](../zh-CN/deployment/server.md) (Chinese) for log retention, registry backups, key rotation and rollback.
