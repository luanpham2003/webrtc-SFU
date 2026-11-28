# Dispatch Signaling Protocol

Status: **step 1 (auth + presence) implemented** in `cmd/dispatch-server/`.
Steps 2–3 (groups, floor control) are specified below but not yet implemented.

Transport: WebSocket `ws://<host>:8090/ws`. All messages are single-line JSON
objects with an `event` field. Unknown events get an `error` reply.

## Step 1 — Auth & presence (implemented)

### Client → Server

| Event | Payload | Description |
|---|---|---|
| `login` | `{username, password}` or `{token}` | Authenticate. Returns a fresh JWT. |
| `ping` | — | App-level keepalive; server replies `pong`. |

### Server → Client

| Event | Payload | Description |
|---|---|---|
| `login-ok` | `{token, expires, username, role, name}` | Authenticated; `expires` is a unix timestamp. |
| `login-failed` | `{reason}` | Bad credentials or expired/invalid token. |
| `presence` | `{users: [{username}]}` | Snapshot of online users, sent right after `login-ok`. |
| `presence-online` | `{username, role, name}` | A user's first connection opened. |
| `presence-offline` | `{username}` | A user's last connection closed. |
| `error` | `{reason}` | Malformed request, unknown event, already authenticated, etc. |

Notes:
- Multiple connections per user are allowed; presence is per-identity
  (first connect = online, last disconnect = offline).
- Connections are kept alive with WebSocket ping/pong (30 s ping, 60 s timeout).
- JWTs are HS256, default TTL 15 min, claims: `sub`, `role` (`dispatcher` | `member`),
  `name`, `iat`, `exp`.

## Step 2 — Groups & membership (planned)

| Event | Direction | Payload | Description |
|---|---|---|---|
| `groups.list` | c → s | — | List groups the caller belongs to. |
| `groups.list-ok` | s → c | `{groups: [{id, name, members}]}` | Members include presence. |
| `group.join` | c → s | `{group}` | Attach to a group's event stream. |
| `group.leave` | c → s | `{group}` | Detach. |
| `group.member-joined` | s → group | `{group, member}` | Roster event. |
| `group.member-left` | s → group | `{group, member}` | Roster event. |

## Step 3 — Floor control / PTT (planned, half-duplex)

| Event | Direction | Payload | Description |
|---|---|---|---|
| `floor.request` | c → s | `{group}` | Request to talk. |
| `floor.release` | c → s | `{group}` | Stop talking. |
| `floor.granted` | s → group | `{group, member}` | Exactly one holder per group. Holder starts publishing media. |
| `floor.denied` | s → c | `{group, reason}` | e.g. `busy`, `queued`, `forbidden`. |
| `floor.changed` | s → group | `{group, holder}` | Announces current speaker to listeners. |
| `floor.preempted` | s → group | `{group, holder, by}` | Dispatcher priority override. |
| `floor.timeout` | s → group | `{group, holder}` | Max hold time (e.g. 60 s) elapsed. |

Rules: one speaker per group (half-duplex); only the floor holder may publish
media; dispatcher role may preempt; automatic release on hold timeout.
