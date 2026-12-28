# whiteboard-collab

A real-time collaborative whiteboard. Several people draw on one shared canvas and
every stroke appears on everyone else's screen as it is being drawn — not on mouse-up.

Built with **FastAPI + native WebSockets + Pydantic V2** on the server, and a
dependency-free canvas client. No build step, no database, no message broker.

```
┌──────────┐  stroke_start / stroke_points / stroke_end   ┌─────────────────┐
│ browser  │ ───────────────────────────────────────────► │  FastAPI        │
│ canvas   │ ◄─────────────────────────────────────────── │  RoomManager    │
└──────────┘    relayed frames + presence + history       │  (in-process)   │
                                                          └─────────────────┘
```

## Quick start

```bash
python3 -m venv .venv && source .venv/bin/activate
```

```bash
pip install -r requirements.txt
```

```bash
uvicorn app.main:app --reload
```

Open <http://127.0.0.1:8000> in two browser windows and draw. Append `?room=design`
to put people on a separate board; **Copy link** copies the current board's URL.

## Features

**Core**
- Live multi-user drawing — strokes stream point-by-point, so you watch others draw
- 8 preset colours, plus a full colour picker
- Adjustable brush size (1–64 px) with a live preview dot
- Eraser (`E`) and pen (`P`); **Clear** wipes the board for everyone
- Late joiners replay the full board; presence avatars show who is connected
- Automatic reconnect with exponential backoff and an honest connection pill

**Design details that matter**
- Coordinates are normalised to 0–1, so clients with different window sizes agree
- Canvas renders at `devicePixelRatio`, so strokes are crisp on HiDPI screens
- `getCoalescedEvents()` recovers the full pointer path at high refresh rates
- Outbound points are batched per animation frame instead of one frame per event
- Sub-pixel jitter is dropped before sending

## Architecture

| File | Responsibility |
|---|---|
| `app/protocol.py` | The wire contract: a Pydantic V2 discriminated union validating every inbound frame |
| `app/rooms.py` | `Connection` (bounded send queue) · `Room` (stroke buffer, members) · `RoomManager` (fan-out) |
| `app/main.py` | HTTP routes and the `/ws/{room}` endpoint |
| `app/config.py` | Environment-driven settings |
| `app/static/` | The client: `index.html`, `styles.css`, `app.js` |
| `tests/` | Protocol validation, room-state units, and two-client WebSocket tests |

### Why FastAPI rather than Django + Channels

Board state here is **ephemeral, high-churn and per-room** — the opposite of the durable
relational state Django is built around. Channels would add a settings module, consumers
and a Redis channel layer (its in-memory layer is dev-only) before relaying the first
stroke, and would still leave stroke history to be written by hand, since groups don't
store it. Django earns its weight when you need accounts, permissions, saved documents
or an admin; this board needs none.

FastAPI gives native per-socket coroutines and — the deciding factor — Pydantic V2, which
turns "validate every frame from an untrusted client" into one discriminated union
instead of hand-written checks inside a consumer.

### Concurrency and backpressure

Each connection owns an `asyncio.Queue` drained by its own writer task, with the reader
and writer supervised by an `asyncio.TaskGroup`. A client that stops reading fills its
queue and is disconnected, rather than stalling the broadcast for everyone else.

### Validation

Every inbound frame is parsed by `ClientMessageAdapter`. Unknown message types, unknown
fields, malformed colours, out-of-range widths, non-finite coordinates and oversized
point batches are all rejected before touching room state; the client is told why via an
`error` frame and the connection stays open. Out-of-range *coordinates* are clamped
instead — a pointer dragged past the canvas edge is normal behaviour, not an attack.

Resource bounds: 128 points per message, 4096 points per stroke, 2048 strokes per room
(oldest evicted), 64 connections per room, 200 rooms per process.

## Message protocol

All frames are JSON with a `type` discriminator. Points are `{"x": 0..1, "y": 0..1}`.

**Client → server**

| Type | Fields |
|---|---|
| `stroke_start` | `stroke_id`, `color` (`#rgb`/`#rrggbb`), `width` (1–64), `tool` (`pen`\|`eraser`), `point` |
| `stroke_points` | `stroke_id`, `points` (1–128) |
| `stroke_end` | `stroke_id` |
| `clear` | — |
| `ping` | — |

**Server → client**

| Type | Fields |
|---|---|
| `welcome` | `user_id`, `room`, `users[]`, `strokes[]` (full history), `limits` |
| `user_joined` / `user_left` | `user` / `user_id` |
| `stroke_start` / `stroke_points` / `stroke_end` | the client frame plus `user_id` |
| `cleared` | `user_id` |
| `pong` | — |
| `error` | `code`, `detail` |

`stroke_id` is unique per sender, not globally; the server keys strokes by
`user_id:stroke_id`, so two people drawing at once can never collide.

## HTTP endpoints

| Route | Purpose |
|---|---|
| `GET /` | The whiteboard client |
| `GET /healthz` | Liveness probe + live room count |
| `GET /api/rooms/{room}` | Participant and stroke counts for an active room |
| `GET /api/limits` | Server-enforced protocol bounds |
| `GET /docs` | OpenAPI documentation |

## Configuration

| Variable | Default | Meaning |
|---|---|---|
| `WHITEBOARD_ALLOWED_ORIGINS` | *(empty — allow any)* | Comma-separated origins permitted to open a socket. **Set this in production** to prevent cross-site WebSocket hijacking. |
| `WHITEBOARD_MAX_CONNECTIONS_PER_ROOM` | `64` | Participants per board |
| `WHITEBOARD_MAX_ROOMS` | `200` | Simultaneously live boards |

## Tests

```bash
pip install -r requirements-dev.txt && pytest
```

46 tests cover protocol validation, room-state limits and eviction, live relay between
two clients, history replay for late joiners, presence, and error handling.

## Known limits

- **Single process.** State lives in memory, so two uvicorn workers mean two unrelated
  boards. Fan-out is deliberately confined to `RoomManager`, which is where a Redis
  pub/sub backend would slot in.
- **Not persistent.** A room disappears when its last participant leaves.
- **No undo/redo** and no auth — strokes are append-only and anyone with the link can draw.
- Erasing composites with `destination-out`, so it erases pixels rather than removing
  stroke objects; a late joiner replays strokes in order and sees the same result.
