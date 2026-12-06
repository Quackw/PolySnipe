# Architecture

```mermaid
flowchart LR
    Data["Polymarket Data API v2"] --> V1["V1 polling bot"]
    V1 --> Outbox["V1 SQLite alert queue"]
    Outbox --> TG["Telegram"]
    A["RTDS input A"] --> FAST["FAST queue and send-once gate"]
    B["RTDS input B"] --> Buffer["Private capture store"]
    Buffer -->|Live frames and enabled replay| Bridge["Authenticated B channel"]
    Bridge --> FAST
    Polygon["Polygon ExchangeV3"] --> C["Independent C process"]
    C --> Checkpoint["Private chain checkpoint"]
    C --> CBridge["Authenticated local C channel"]
    CBridge --> FAST
    FAST -. Signed wallet scope .-> CBridge
    FAST --> TG
```

## Components

- V1 lives in [src](../src). The activity client uses the endpoint and cursor format in the [Polymarket Data API v2 migration guide](https://docs.polymarket.com/migrate/data-api-v1-to-v2). Tests cover rate limits, subscriptions, checkpoints and delivery queue recovery.
- [FAST](../components/holy-snipe-fast) handles live RTDS trades. Its [receive workers and delivery gates](../components/snipe-rtds-resilient) limit buffered frames and fence stale delivery claims. The sender releases an owned claim when a check fails before transport. Ambiguous sends keep their SQLite reservation. [Bridge modules](../components/snipe-v3-combined) give both inputs one writer.
- [The B candidate](../components/snipe-b-receiver) saves eligible events on disk before forwarding. During a channel loss it uses the last known wallet scope for capture. This scope can become outdated while offline. It verifies a signed scope update before resuming live forwarding. With replay enabled on both ends, B resubmits eligible outage events and uncertain queue acknowledgments in capture order. The next replay waits behind live traffic. Without negotiation they remain available for reconciliation.
- [The V2 menu runtime](../components/snipe-v2-runtime/src) is included as JavaScript because FAST uses its menu, profile resolver and subscription repository.
- [Polygon C](../components/snipe-polygon-c) supplies Protocol V2 fills to the existing FAST writer over its own private Unix socket. RPC I/O, catch-up, chain checkpoints and fork handling live outside FAST. C authenticates separately from B. FAST reads the current subscriptions and sends a complete signed wallet set on authentication and whenever wallet membership changes. C checks the HMAC, session nonce, revision and addresses before replacing its RPC filter.

Live C waits for a verified scope at startup and after a disconnect. Each scan uses one scope revision. If it changes before a block commits, C retries from its persisted cursor and keeps recorded queue ACKs. Scope changes never rewind committed blocks. FAST still checks each recipient's subscription start, legacy fences and SEND-ONCE reservation within the existing 2-second state budget. Shadow C uses its pinned fixture scope.

The component suite covers bursts, lost channel acknowledgments, queue and state deadlines, duplicate A/B data, and TLS failures. It uses local sockets or simulated network responses. The B capture behavior has been exercised on a local copy. Operational state, historical deliveries and deployment settings are managed separately.


## FAST ownership and handoff

The exclusive writer lock lives in a separate local SQLite file. FAST holds it before it starts mutating the delivery database, polling Telegram or claiming sends. The lock is released by the OS if the process dies. A clean drain records that no claims remain in `SENDING`. A new owner fences interrupted claims after an unclean exit. Neither operation restores an earlier copy of the queue.

A standby reads the same database, compares the active subscriptions and configuration with the current owner, receives live A activity and tests a signed scope on its private B socket. The owner keeps serving B while it finishes pending writes and the active Telegram request, stops polling and drains A's accepted frames. The successor acquires the lock before routing B to its slot. It verifies that the real B reconnects with a healthy journal and that Telegram polling starts before resuming queued sends. The previous process retains its slot until the switch commits, so it can reclaim the queue and route after a failed promotion.

The fixed SSH command can relay to one of two predefined sockets in the private FAST directory. Switching the route closes the previous local bridge session. B's external RTDS subscription stays independent and continues to capture during that gap. A frame that reaches the shared queue may appear in both inputs and again on replay. The existing `action_key + chat_id` reservation decides once for each recipient. The replay window only extends eligibility past B's live connection boundary. The original subscription, historical fences, 2-second state checks and Telegram acknowledgement rules still apply.

The warmed A stages a bounded set of frames in memory during transfer and admits them under the writer lock before enabling sends. A crash before that commit can lose A-only observations in the staging interval. B replay covers the copies it recorded. Missing upstream copies, storage failures, stale or removed subscriptions and ambiguous Telegram confirmations limit the coverage of both inputs.
