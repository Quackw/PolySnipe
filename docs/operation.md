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
