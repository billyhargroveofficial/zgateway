# zgateway

Lean, single-bot Telegram gateway over a Unix domain socket (`api.sock`) with **cloud-first Bot API** and seamless **direct MTProto fallback**.

Built in Rust (`grammers-client` + single-threaded `tokio` + `hyper` HTTP/1.1 + `reqwest` rustls + bundled `rusqlite`) to compile to a small, static `aarch64-unknown-linux-musl` binary with low memory footprint (~8–12 MB RSS).

## How It Works

`zgateway` exposes a local HTTP/1.1 interface on a `0600` Unix domain socket:

- `GET /status` (optional `?check=1` for read-only MTProto diagnostics)
- `POST /call/{method}` (`application/x-www-form-urlencoded` and `multipart/form-data`, up to 32 MiB)
- `GET /file/{file}` (serves direct MTProto cached media under `media/...` up to 20 MiB; returns HTTP `421` for cloud files)

### Cloud-First + MTProto Fallback

1. A background probe checks `https://api.telegram.org/bot<token>/getMe` every 45 seconds whenever cloud mode is inactive.
2. `getUpdates` deduplicates events across both transports in `<state_dir>/cursor.sqlite` (storing only acknowledged IDs for 48 hours, never chat content) and strictly filters updates to private messages/callbacks from `--allow-from` user IDs.
3. When the official Bot API is healthy, `POST /call/{method}` (other than `getUpdates` and direct-owned `getFile`) drains the request body and responds with HTTP **`421 Misdirected Request`**, signaling the client to use the official Bot API directly.
4. When the cloud API fails, `zgateway` immediately falls back to its persistent MTProto bot connection (`<state_dir>/bot.grammers.session`) for polling, messaging, editing, deleting, chat actions, callback answers, slash commands, and media uploads/downloads.

## Configuration

All settings are configurable via CLI flags or environment variables:

| Flag | Environment Variable | Description |
| --- | --- | --- |
| `--socket <path>` | `ZGATEWAY_SOCKET` | Unix domain socket path (default `./api.sock`) |
| `--state-dir <dir>` | `ZGATEWAY_STATE_DIR` | Directory for `cursor.sqlite`, `bot.grammers.session`, `lock` (default `.`) |
| `--token <token>` | `ZGATEWAY_BOT_TOKEN` | Telegram bot token (`<bot_id>:<secret>`) |
| `--bot-id <i64>` | `ZGATEWAY_BOT_ID` | Optional expected bot ID (parsed from token prefix if omitted) |
| `--identity <username>` | `ZGATEWAY_IDENTITY` | Optional expected bot username (without `@`) |
| `--allow-from <csv>` | `ZGATEWAY_ALLOW_FROM` | Comma-separated allowlist of private user IDs |
| `--api-id <i32>` | `ZGATEWAY_API_ID` / `TELEGRAM_API_ID` | Telegram MTProto `api_id` |
| `--api-hash <str>` | `ZGATEWAY_API_HASH` / `TELEGRAM_API_HASH` | Telegram MTProto `api_hash` |
| `--cc-connect-config <path>` | `ZGATEWAY_CC_CONNECT_CONFIG` | Optional `cc-connect` / `zconnect` `config.toml` loader |
| `--project <name>` | `ZGATEWAY_PROJECT` | Project name inside `--cc-connect-config` |
| `--api-env-file <path>` | `ZGATEWAY_API_ENV_FILE` | Optional env file containing `TELEGRAM_API_ID` & `TELEGRAM_API_HASH` |
| `--check-menu-user <i64>` | `ZGATEWAY_CHECK_MENU_USER` | Optional user ID checked by `/status?check=1` |
| `--check-menu-text <str>` | `ZGATEWAY_CHECK_MENU_TEXT` | Optional expected menu button text for `/status?check=1` |
| `--check-menu-url <str>` | `ZGATEWAY_CHECK_MENU_URL` | Optional expected menu button URL for `/status?check=1` |

### Example Usage

```sh
zgateway \
  --socket /run/zgateway/api.sock \
  --state-dir /var/lib/zgateway \
  --token "123456789:EXAMPLE_BOT_TOKEN" \
  --allow-from "100001,100002" \
  --api-id 12345 \
  --api-hash "0123456789abcdef0123456789abcdef"
```

Or using `cc-connect` / `zconnect` config and an API env file:

```sh
zgateway \
  --socket /run/zgateway/api.sock \
  --state-dir /var/lib/zgateway \
  --cc-connect-config /etc/zconnect/config.toml \
  --project mybot \
  --api-env-file /etc/zgateway/api.env
```

## Building & Cross-Compiling

### Native build & tests

```sh
cargo test
cargo build --release
```

### Static ARM64 Linux (`aarch64-unknown-linux-musl`) via `zig cc`

Prerequisites: `rustup target add aarch64-unknown-linux-musl` and `zig` installed.

```sh
./scripts/build-arm64.sh
```

Output binary: `target/aarch64-unknown-linux-musl/release/zgateway` (100% static musl ELF).

## Deployment

See [`deploy/systemd/zgateway.service`](deploy/systemd/zgateway.service) for a hardened systemd unit template.

## License

MIT — see [`LICENSE`](LICENSE).
