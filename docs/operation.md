# Running PolySnipe

## V1

1. Install dependencies with `pnpm install --frozen-lockfile`.
2. Copy `.env.example` to `.env`. Set `TELEGRAM_BOT_TOKEN` for your bot and a private `SQLITE_PATH`. Set `ADMIN_TELEGRAM_USER_IDS` only for accounts that should see the admin menu.
3. Run `pnpm run build` and `pnpm start`. Use a separate bot token and database for a development instance.

V1 stores subscriptions, checkpoints and alert delivery state in SQLite. Preserve the database across normal restarts. Avoid running two pollers against the same bot and state. Polling and request limits can be set in `.env`. Blank numeric settings use their defaults. A configured `HTTP_RETRIES` is the fallback for `POLYMARKET_RETRIES`. With neither set, V1 uses two general HTTP retries and one Polymarket retry.

Polymarket GETs retry network failures, timeouts, HTTP 408, 429 and 5xx, and malformed JSON. Each attempt acquires its own rate-limit slot. A 429 pauses the shared gate even when that request has exhausted its retry budget. Local backoff is capped at 30 seconds. A valid HTTP `Retry-After` can extend that to 60 seconds.

V1 skips an exhausted activity window after `V1_PAGE_BUDGET_RESYNC_AFTER` consecutive page-budget or watermark-capacity failures for a wallet. The default is 3. Set 0 to disable this behavior. The first validated page supplies the new checkpoint. Recovery resumes after the entire checkpoint second, including any fills with that timestamp on unread pages. The skipped window produces zero new outbox entries. Missing or older first-page checkpoints retain the usual retry behavior.

`PRUNE_BLOCKED_CHAT_AFTER_REJECTS` defaults to 3. V1 removes a chat's subscriptions after consecutive Telegram-confirmed blocks, deactivations, kicks, or `chat not found` rejections. Any other delivery outcome breaks the streak. The same transaction finalizes the rejection, removes the subscriptions, and cancels their pending alerts. Set 0 to keep automatic removal disabled.

## FAST and B

Use `pnpm run test:components` to exercise the receive workers, shared sender and bridge with temporary data. It makes no requests to Telegram or Polymarket.

In continuous worker mode, `ABORT_NOT_CONFIRMED` leaves the peer in `WAIT_ABORT` with its current connection fenced. `ABORT_CONFIRMED` with `late: true` records the worker exit that releases the peer back to its reconnect schedule. An explicit stop is terminal, even if the worker exits later.

A live setup needs a private FAST state directory and subscription database, a pinned bot identity, an authenticated B bridge, and an approved subscription scope. FAST requires `POLYSNIPE_FAST_ENABLE=1`, an absolute `POLYSNIPE_FAST_STATE_DIR` owned by its process user with mode `0700`, `TELEGRAM_BOT_TOKEN`, `EXPECTED_TELEGRAM_USERNAME` and the owner configuration. It verifies the bot identity before opening a market stream. The `ENABLE_CANARY` and `FAST_DISABLED` markers are operator-owned state. FAST REDEEM and recovery default to off.

B requires `POLYSNIPE_B_ENABLE=1` and an absolute `POLYSNIPE_B_STATE_DIR` owned by its process user with mode `0700`. Its config, frozen scope, pinned hosts and key material are private files in that directory. The forced SSH command relays only to a predefined socket under the private FAST directory. Use a restricted account for the bridge.

Treat `UNKNOWN` as unresolved delivery. Check B capture health and free disk space before enabling replay or testing a handoff.

### B replay

Set `POLYSNIPE_B_REPLAY_ENABLE=1` on both FAST and B to negotiate replay. The optional `POLYSNIPE_B_REPLAY_TTL_MS` defaults to `180000` and accepts positive integers up to `300000`. B uses the smaller of its limit and the limit in FAST's signed scope. Only records captured with replay enabled are eligible. A session without the replay capability still accepts live frames using the original protocol.

A verified queue ACK resolves the spool row. An interrupted acknowledgement stays `ACK_UNCERTAIN` and can be reconciled through SEND-ONCE. Telegram `DELIVERY_UNKNOWN` and orphan reservations stay fenced and produce `OWNER_ATTENTION` in B. Rows outside the current scope or replay window receive `OUTSIDE_SCOPE_ON_REPLAY` or `EXPIRED_OFFLINE`. Capture metrics include these outcomes, incomplete captures and terminal rows pruned at the storage limit. Keep the capture database across B restarts.

### Planned FAST handoff

Both builds must support writer ownership. A running older FAST cannot transfer a lock it never acquired. Establish the first lock-aware FAST on a Linux copy with the old instance stopped. In that setup, use `POLYSNIPE_FAST_HANDOFF_SLOT=0` for the first owner, the updated fixed forced command, resilient A, B and negotiated replay. Keep REDEEM and recovery disabled. The state directory must be local and private, with mode `0700`. Keep the same `state.db` and its SQLite sidecars, and preserve `fast-writer.sqlite` and the slot locks across restarts. Never remove a lock file to get around a busy process.

1. Back up the shared state and verify the backup. Run `pnpm run test:all` with Node.js 22.13+ and the pinned pnpm version. Use only synthetic Telegram responses and market frames on the isolated Linux copy. Make sure both builds use the same state directory, bot identity and pinned subscription configuration. Compare the clocks on FAST and B before testing replay.
2. Start the old FAST on slot 0 and the separate B process. Wait for `fast-owner.json` to show `ACTIVE` with `bridge_ok=true`. Run the candidate from its own checkout using `POLYSNIPE_FAST_HANDOFF_SLOT=1 node components/holy-snipe-fast/fast.mjs --standby`. Wait for `READY_FOR_HANDOFF`.
3. Start recorded B traffic before and throughout the switch. Leave one mock send in flight long enough to inspect its `SENDING` row. Verify that the standby has no Telegram polls or sends and that the row remains claimed by the old owner.
4. From the same private state environment, run `node components/holy-snipe-fast/fast-handoff.mjs promote 1`. Verify the drain and release, signed scope and health from B on the new slot, `FAST_HANDOFF_COMMITTED` and retirement of the old process. The local B relay reconnects. Compare B's observed actions and the candidate's staged A frames with reservations and confirmed sends for each recipient. Expect one acknowledgement per delivered action and no new owner polls before the old poller has stopped.
5. Repeat with an invalid standby configuration, and with the candidate stopped after acquisition but before commit. In the first case the active FAST keeps serving. In the second, verify `FAST_HANDOFF_ROLLED_BACK`, the old route selected again and B's captured frames reconciled into the same queue. After a completed handoff, rehearse rollback as a new handoff to the previous compatible build in the other slot. Keep the current database throughout. If an unresponsive process still holds the lock, the other process waits for it to exit. Do not force a second owner.
6. Interrupt the relay for longer than two seconds while B receives events. Verify bounded replay after a fresh signed scope, terminal results for removed or expired events, and no reset or resend of `DELIVERY_UNKNOWN`. Exercise a disconnect during replay and confirm that the next signed session continues from the oldest unresolved row. Inspect gaps, capture failures and exhausted bounds before approving any rollout.

Watch `fast-owner.json`, `fast-standby-0.json` / `fast-standby-1.json`, `health.json` and B's replay and capture counters. The handoff request expires after 35 seconds and the old owner allows up to 12 seconds for its drain. These are stop limits. They do not state how long an actual relay reconnect takes. `QUEUE_ACK` records a queue decision. `DELIVERED` still requires Telegram `ok=true` and a valid `message_id`.

## Polygon input C

C is an opt-in process with an independent SQLite cursor and a private authenticated Unix socket to FAST. It requires resilient mode in FAST. The socket opens only while the active owner can claim sends. FAST reads its current active wallets from `state.db` when C authenticates and publishes another signed snapshot whenever the set changes.

Live C takes its RPC filter from the signed snapshot. It keeps the existing activation record for authentication and the block boundary. Additions and removals require no config edit or restart. When C loses its channel or receives an invalid scope frame, it waits for a newly authenticated snapshot before advancing the cursor. An authenticated empty set advances the cursor without requesting trade logs. Scope changes may restart an uncommitted scan. The persisted cursor and per-recipient `notify_from_ts` still fence historical events.

Check `C_SCOPE_UPDATE` in the C journal for the session's `scope_version`, `wallet_count` and `scope_fingerprint`. The revision starts at 1 with each new nonce. `health.json` reports `scope_ready` and the current version. If a wallet leaves scope while its queue ACK is unresolved, C records `ACK_UNCERTAIN_SCOPE_REMOVED` for reconciliation. FAST's send ledger and reservations are authoritative for Telegram delivery.

### Configuration and pilot

1. Create a fresh state directory at an absolute path outside the Git checkout with mode `0700` under the operator's staging account. Save `scope.json` with mode `0600`. Set `wallets` to the approved public addresses in lowercase. The optional integer settings are `confirmations` (0–64, starting value 2), `window` (1–32 blocks, default 12) and `lag_blocks` (default 32). Shadow uses this wallet list for the entire run. Live uses it in its initial activation identity and synchronizes its runtime scope from FAST.
2. In the private process environment set `POLYSNIPE_C_ENABLE=1`, `POLYSNIPE_C_STATE_DIR` and `POLYSNIPE_C_MODE=shadow`. Set `POLYSNIPE_C_RPC_PRIMARY_HTTPS`, `POLYSNIPE_C_RPC_PRIMARY_WSS`, `POLYSNIPE_C_RPC_SECONDARY_HTTPS` and `POLYSNIPE_C_RPC_SECONDARY_WSS` for two different Polygon providers. Keep keys and authenticated URLs in this environment. The two providers must return the same activation block hash on chain 137.
3. Under that state directory, put the isolated FAST snapshot in `fast-copy/state.db`. Include its private `fast-copy/send-once-canary.json` and `fast-copy/shadow-copy.json` with `isolated: true` and the copied `owner_ids`. Use SQLite backup for a consistent copy. Shadow invokes the real admission and SEND-ONCE logic against this snapshot. It has no Telegram sender or live socket. For synthetic recipients use distinct fixtures and report that scope.
4. Run `node components/snipe-polygon-c/main.mjs activate`, then `node components/snipe-polygon-c/main.mjs run`. The activation record and checkpoint are created once. Sandbox copies for 0, 1 and 2 confirmations can use the same pinned block and separate directories and databases. `POLYSNIPE_C_SHADOW_DURATION_MS` selects a 12–24 hour window with a short final catch-up. The private health and observation files preserve the cursor, timing stages, scope counts and queue decisions. The shadow-only `ctf_controls` setting is enabled by default. Those read-only observations are kept out of the queue.
5. Use the common interval across all copies. Compare canonical actions with complete Data API v2 pages for the same wallets and window. Join matched CTF controls to timestamped passive A/B observations of the same actions. Use `log_seen_ms` as the first observed RPC result. A poll provides a bound on when the log became observable. Check p50/p90/p99/max segment times, final block coverage, reconnects, provider failures and forks. Choose the production confirmation setting after this measurement. Two confirmations are the provisional pilot setting.

C verifies parent hashes from the persisted checkpoint and verifies each candidate against a successful receipt and a currently canonical block before admission. Bounded range scans follow WebSocket block notifications, with periodic polling to catch missed notifications. Provider errors can switch the observer to the other verified provider. An uncertain bridge ACK retains the checkpoint so the range can be retried through SEND-ONCE.

An action qualified at 0 confirmations can already be queued when a fork appears. The checkpoint records such cases as orphaned queue decisions, and an interrupted ACK is counted separately. The same risk applies to a fork deeper than the configured confirmation count. Correlate the private action records with the existing Telegram acknowledgement ledger to count actual deliveries. Leave those messages and reservations alone. A fork outside the retained checkpoint history stops C for operator review.

### Controlled live activation and rollback

1. After the pilot passes, verify the tested commit and back up FAST with SQLite's consistent backup mechanism. Rehearse the normal FAST cutover on an isolated copy and preserve the active writer lock, delivery state and B route. Review the active wallet set that FAST will publish to live C.
2. Under the FAST service user, create a new private C state directory with `POLYSNIPE_C_MODE=live`. Run `activate` with both Polygon providers reachable and record the resulting `activation_block`. C considers only higher blocks. For the local bridge create `polygon-c-private/` under the FAST state directory with mode `0700` and a dedicated random 32-byte `bridge.key` with mode `0600`. Keep the same service UID for the socket and private-state checks. Give the C service write access only to its own directory.
3. Set `FAST_POLYGON_C_ENABLED=1` and `FAST_POLYGON_C_STATE_DIR` in the candidate FAST environment. Set `POLYSNIPE_C_FAST_STATE_DIR` for C. Follow the existing controlled FAST handoff procedure for that candidate. Confirm A/B readiness and that C authenticates on its separate socket. Keep REDEEM and recovery off. Review a new BUY and SELL from the activated scope and verify one Telegram acknowledgement per recipient.
4. To roll back C, create `POLYGON_C_DISABLED` under the FAST state directory and stop the C process. FAST stops accepting C frames. Keep the current FAST database, pending rows, reservations and `DELIVERY_UNKNOWN` records. If the FAST build also needs rollback, use the verified handoff with that same current database. A new C activation uses a new private checkpoint and current block.

### Upgrade an existing live C

Verify both build hashes, back up FAST and C consistently, and check the current activation block, cursor and `confirmations`. For an existing Netcup run with one confirmation, keep that value, the private activation record, socket key and current checkpoint.

1. Stage both entry points in a fresh release directory. Switch only the C process to the new build with the same private state and run command. It can authenticate to the old FAST and use its signed scope while the standby is prepared.
2. Promote the new FAST through the normal handoff. C pauses checkpoint advancement while disconnected and resumes after the new owner signs the current wallet set. Verify A/B readiness, B replay, `scope_ready=true`, the wallet count and a cursor near `head - confirmations`.
3. Verify one ACK per live action and recipient, with no new `DELIVERY_UNKNOWN`. If C needs to be halted, use its disable marker. Keep the current databases for any FAST rollback. Use the existing C run and cursor when resuming this deployment.

## Systemd

Install dependencies with `pnpm install --frozen-lockfile` at the chosen Git revision. Run `pnpm run build` on the V1 host. Use the [templates](../deploy/systemd/) for the services that belong on each host. B can run on its own host and uses its private SSH bridge to FAST.

1. Copy the selected templates. Replace `POLYSNIPE_USER` and `/path/to/PolySnipe`. Set the absolute Node.js 22.13+ path in `ExecStart` if Node is installed elsewhere.
2. Supply each unit's `EnvironmentFile` with the corresponding variables described above. Keep these files private. Provision each service's state directory and preserve its database and bridge state across restarts.
3. Verify the rendered units with `systemd-analyze verify`. Install them into `/etc/systemd/system/`, run `systemctl daemon-reload` and then enable and start the selected units. Check service status and logs with `systemctl status` and `journalctl -u`. The units give each service 25 seconds to shut down.

## Delivery and shutdown

V1 and FAST give SQLite writers up to five seconds to acquire a lock. FAST still limits the age of its final delivery-state verification to two seconds before starting a request.

If FAST stops or rejects a claim before starting the request, it releases the owned claim back to the queue. Inactive subscriptions are cancelled. A bad recovery acknowledgement is stored as `DELIVERY_UNKNOWN` in the delivery queue. V1 likewise keeps a partially acknowledged multi-chunk alert in `UNKNOWN` if a later chunk fails. These states stay out of automatic retries.

FAST pauses queued Telegram sends immediately on a 429 or after three consecutive transient failures. The calculated cooldown ranges from 5 to 60 seconds. Telegram's `retry_after` can direct a longer pause. On expiry one normal queued send probes the transport and still goes through the final delivery-state check.

V1 cancels pending outbox rows in the same transaction that removes their subscription. Existing send attempts can finish, and their results stay in the outbox history. Dispatch preserves FIFO within each chat during backoff. A retryable rejection on the tenth attempt puts the row in `REJECTED` and lets the next queued alert proceed.
