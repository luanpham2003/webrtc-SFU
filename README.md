# webrtc-SFU (Pion)

A minimal WebRTC SFU (Selective Forwarding Unit) built with [Pion](https://github.com/pion/webrtc).

Each browser publishes its camera/mic to the server over WebRTC; the server
forwards the RTP packets to every other participant in the room without
decoding or mixing media.

## Run

```bash
go build -o sfu . && ./sfu
# open http://localhost:8080 in two or more browser tabs/windows
# join the same room name, allow camera/mic
```

## Architecture

| File | Purpose |
|---|---|
| `main.go` | HTTP server: static files + `/ws` WebSocket endpoint |
| `sfu.go` | Signaling (JSON over WebSocket), rooms, track forwarding, renegotiation |
| `web/` | Browser client (getUserMedia → publish → video grid) |

### Signaling protocol

JSON messages over `ws://host:8080/ws`:

| Direction | Event | Payload |
|---|---|---|
| client → server | `join` | `{room}` |
| client → server | `offer` | `{sdp}` (initial offer, non-trickle) |
| client → server | `answer` | `{sdp}` (answer to server renegotiation) |
| client → server | `candidate` | `{candidate}` (handled, though ICE is mostly non-trickle) |
| server → client | `joined` | `{id, room}` |
| server → client | `offer` | `{sdp}` (server-initiated renegotiation when a new track appears) |
| server → client | `answer` | `{sdp}` |
| server → client | `candidate` | `{candidate}` |

### How forwarding works

1. Browser joins a room → server creates a `webrtc.PeerConnection` per participant.
2. Client sends its SDP offer → server subscribes it to all existing tracks in
   the room and answers.
3. When a publisher's `OnTrack` fires, the server creates a shared
   `TrackLocalStaticRTP` and runs a fan-out goroutine
   (`track.Read → track.Write`) copying RTP from the publisher to the shared track.
4. The shared track is added to every other participant's PeerConnection,
   which triggers a server-initiated renegotiation (offer → answer).

## Limitations (intentional, for learning)

- No NACK/PLI/keyframe-request plumbing between participants (new joiners may
  see a black picture until the publisher sends a keyframe — press refresh or
  add PLI forwarding via `pion/interceptor` later).
- No simulcast/SVC layer selection.
- STUN only (`stun:stun.l.google.com:19302`); add `pion/turn` for NAT-restricted networks.
- No authentication, no persistence, rooms vanish when empty.

## Dispatch Center (in progress)

A dispatch-center system is being built on top of this repo:

- **`cmd/dispatch-server/`** — signaling server (Phase 1, step 1 done): WebSocket
  auth (username/password → short-lived **JWT**, HS256, 15 min) and **presence**
  (online/offline events). Users live in `users.json` (bcrypt hashes).
- **Client** — planned: Python/Windows PTT client (aiortc), half-duplex audio,
  one speaker per group (floor control), 300 groups × 300 members.

Run it:

```bash
# add users (role: dispatcher | member)
go run ./cmd/dispatch-server -adduser "dispatch1:pass:dispatcher:Dispatcher One"
go run ./cmd/dispatch-server -adduser "unit1:pass:member:Patrol Unit 1"

# start the signaling server (port 8090; JWT secret via -secret or $DISPATCH_JWT_SECRET)
go run ./cmd/dispatch-server -secret dev-secret-dispatch
```

Protocol (step 1): see `docs/dispatch-protocol.md`.

## Next steps

- Dispatch: group model + membership (Phase 1 step 2)
- Dispatch: floor control (Phase 1 step 3) + Python PTT client (Phase 2)
- Forward PLI/NACK between publisher and subscribers
- Simulcast (`rid`) support
- TURN server (`pion/turn`)
- Replace the JSON protocol with protobuf if you scale signaling
