# Kotatsu Sync

Self-hosted sync for the Kotatsu Android reader: accounts, reading history, favourites, and categories. Runs on SQLite by default, with optional MySQL or PostgreSQL storage. The Rust/Axum implementation was extracted from [the sync server experiments](https://github.com/theLastOfCats/kotatsu-syncserver-experiments), which also hosts the [HTTP contract scenarios](https://github.com/theLastOfCats/kotatsu-syncserver-experiments/tree/main/contract-tests).

## Run

```sh
printf 'JWT_SECRET=%s\nBASE_URL=https://sync.example.org\n' "$(openssl rand -hex 32)" > .env
chmod 600 .env
docker run -d --name kotatsu-sync --restart unless-stopped \
  --env-file .env -p 127.0.0.1:8080:8080 \
  -v kotatsu-sync-data:/data ghcr.io/thelastofcats/kotatsu-sync:v1.1.1
curl -fsS http://127.0.0.1:8080/ # Alive
curl -fsS http://127.0.0.1:8080/healthz # ok (also checks the database)
```

GitHub Actions builds `linux/amd64` and `linux/arm64` images. On `master` it publishes `ghcr.io/thelastofcats/kotatsu-sync:latest` (also tagged `master`); a Git tag such as `v1.1.1` publishes the matching image tag. Published images also get a `sha-<commit>` tag and build provenance. To build locally instead, run `docker build -t kotatsu-sync:local .` and use that image in `docker run`.

Put it behind an HTTPS reverse proxy. `BASE_URL` is the public origin used in password-reset links and must be an `http://` or `https://` URL. Keep the signing secret (`JWT_SECRET`, at least 32 bytes) and database volume across releases; back up SQLite with its online backup API (or `sqlite3 .backup`), not by copying just the main file while the server is running. An existing bind-mounted directory must be writable by container UID/GID `65532`. The container image runs a Docker `HEALTHCHECK` against `/healthz`.

For a native build, use Rust 1.100 or newer, a C toolchain, and CMake: `cargo build --locked --release`. Native runs bind `127.0.0.1` by default; the container binds `0.0.0.0`. Set `PORT` to override `8080` and `DATABASE_PATH` to set the SQLite path. `DATABASE_DIALECT=mysql` uses `DATABASE_HOST`, `DATABASE_PORT`, `DATABASE_NAME`, `DATABASE_USER`, and `DATABASE_PASSWORD` instead. `DATABASE_DIALECT=postgres` uses the same connection variables with default port `5432`, or a complete `DATABASE_URL` (`postgres://user:password@host:5432/db`) instead. If `DATABASE_DIALECT` is unset, it is inferred from `DATABASE_URL`; `postgresql` is accepted as an alias for `postgres`. `DATABASE_SSL_MODE` applies to the `DATABASE_*` path only (`require`/`verify-ca`/`verify-full` for Postgres, `required`/`verify-ca`/`verify-identity` for MySQL) and enforces TLS instead of sqlx's opportunistic default, which may fall back to plaintext against a remote host; with `DATABASE_URL`, pin `sslmode`/`ssl-mode` in the URL instead.

### Moving between databases

`kotatsu-sync migrate-db [--replace] <source-url> <target-url>` copies users, catalog, and sync data between SQLite, MySQL, and PostgreSQL and creates the schema in the target. URLs are sqlx-style: `sqlite:///path/to/kotatsu.sqlite` (or a plain file path), `mysql://user:password@host:3306/db`, and `postgres://user:password@host:5432/db`. The target must be empty; pass `--replace` to clear an existing target before copying. The source is left untouched and must already use the current schema version; an older source should be started once with the current server to migrate it before copying. Stop the service before migrating so no writes land after the copy, then point the service at the target and restart.

### Importing from the legacy server

`kotatsu-sync migrate-legacy [--replace] <legacy-mysql-url> <target-url>` imports data from the reference Kotlin/MySQL schema (`users`, `manga`, `tags`, `manga_tags`, `history`, `categories`, `favourites`) into a new database in the current schema. The source must be a `mysql://` URL; the target can be SQLite, MySQL/MariaDB, or PostgreSQL and follows the same empty-target/`--replace` rules as `migrate-db`. Stop the legacy server before the import (or rely on the command's repeatable-read snapshot) and point the service at the target afterwards.

The import preserves Argon2id password hashes, active password-reset hashes/expiry, user IDs, catalog metadata, tags, history, categories, favourites, and sync timestamps (moved into `sync_meta`). User emails are normalized with the same rules as login; if two legacy accounts normalize to the same address the import fails before writing. Legacy non-Argon2id (MD5) password hashes are copied but cannot sign in until the user resets the password; the command prints a warning count. Nicknames are not stored in the new schema. Legacy `NULL` boolean flags become `false`, nullable category `deleted_at` becomes `0`, and `RESTRICTED` manga state is preserved.

`GET /manga` and `GET /manga/{id}` are public by contract and require no authentication: they read the shared catalog containing metadata for every manga ever synced by any account on the instance. `ALLOW_NEW_REGISTER=false` does not restrict these endpoints, and any authenticated account can update a shared catalog entry when it first syncs that manga id. If the catalog must not be public on a personal instance, block `/manga` at the reverse proxy.

`ALLOW_NEW_REGISTER=false` disables new accounts without disabling login. Set `TRUSTED_PROXY_IP` only if the reverse proxy has a fixed, dedicated peer IP and overwrites `X-Forwarded-For` with the connecting client's IP. For Caddy, use `header_up X-Forwarded-For {remote_host}` inside `reverse_proxy`. Without a trusted peer configured, the per-IP auth limits use the direct connection address. The global API limit applies in either case.

### Password recovery

Set `MAIL_PROVIDER=smtp`, `SMTP_HOST`, `SMTP_PORT`, `SMTP_FROM`, and, for authenticated SMTP, `SMTP_USERNAME` and `SMTP_PASSWORD`. Port 587 with a username requires STARTTLS; port 465 uses implicit TLS. The former Go service called the username setting `SMTP_USER`. With `MAIL_PROVIDER=console` (the local default), reset links go to process logs, not an email inbox. Use real SMTP for production.

The original Go server and Kotatsu Sync use different database layouts. For a fresh replacement, use a new database path and keep the Go database untouched. Go-issued session tokens aren't accepted; sign in again after switching servers.

The service is distributed under the [GNU GPL v3](LICENSE).

## Verify released artifacts

[GitHub releases](https://github.com/theLastOfCats/kotatsu-sync/releases) include standalone GNU/Linux binaries (`kotatsu-sync-linux-amd64` and `kotatsu-sync-linux-arm64`) and `SHA256SUMS`. The binaries are extracted from the image digest linked in the release notes and dynamically linked against glibc. After downloading, make the binary executable (for example, `chmod +x kotatsu-sync-linux-amd64`).

Verify release provenance with the GitHub CLI:

```sh
gh attestation verify oci://ghcr.io/thelastofcats/kotatsu-sync:v1.1.1 \
  --repo theLastOfCats/kotatsu-sync --source-ref refs/tags/v1.1.1
gh attestation verify ./kotatsu-sync-linux-amd64 \
  --repo theLastOfCats/kotatsu-sync --signer-workflow theLastOfCats/kotatsu-sync/.github/workflows/image.yml
```

