# whiteboard-collab

A real-time collaborative whiteboard. Several people draw on one shared canvas and
every stroke appears on everyone else's screen as it is being drawn — not on mouse-up.

Boards are durable: finished strokes are written to SQLite, so a board survives
everyone leaving and survives a server restart. With Redis configured, several
worker processes share one board.

Built with **FastAPI + native WebSockets + Pydantic V2** on the server, and a
dependency-free canvas client. No build step, no message broker.

```
┌──────────┐  stroke_start / stroke_points / stroke_end   ┌─────────────────┐     ┌──────────┐
│ browser  │ ───────────────────────────────────────────► │  worker 1       │ ──► │  SQLite  │
│ canvas   │ ◄─────────────────────────────────────────── │  RoomManager    │ ◄── │ (strokes)│
└──────────┘    relayed frames + presence + history       └────────┬────────┘     └────▲─────┘
                                                                   │ Redis pub/sub     │
┌──────────┐                                              ┌────────▼────────┐          │
│ browser  │ ◄──────────────────────────────────────────► │  worker 2       │ ─────────┘
└──────────┘                                              └─────────────────┘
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

Those four lines are the whole setup: no database to create, no Redis, no build
step. `redis` is not in `requirements.txt` on purpose — it is needed only for the
multi-worker mode below, and the app does not import it otherwise.

## Features

**Core**
- Live multi-user drawing — strokes stream point-by-point, so you watch others draw
- 8 preset colours, plus a full colour picker
- Adjustable brush size (1–64 px) with a live preview dot
- Eraser (`E`) and pen (`P`); **Clear** wipes the board for everyone
- **Undo and redo your own strokes** (`Ctrl/Cmd+Z`, `Ctrl/Cmd+Shift+Z`) — and only
  your own: one participant can never undo another's work
- Late joiners replay the full board; presence avatars show who is connected
- Automatic reconnect with exponential backoff and an honest connection pill
- **Durable boards** — strokes are stored, so a board outlives both an empty room
  and a server restart
- **Scales past one process** — with Redis, workers share boards, presence and history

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
| `app/rooms.py` | `Connection` (bounded send queue) · `Room` (stroke buffer, members) · `RoomManager` (fan-out, write-through) |
| `app/store.py` | `StrokeStore` protocol with SQLite and null implementations |
| `app/bus.py` | `MessageBus` protocol with Redis pub/sub and local implementations |
| `app/main.py` | HTTP routes and the `/ws/{room}` endpoint |
| `app/config.py` | Environment-driven settings |
| `app/static/` | The client: `index.html`, `styles.css`, `app.js` |
| `tests/` | Protocol validation, room-state and store units, bus units, two-client WebSocket tests, restart/persistence tests, and two-worker fan-out tests |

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

### Persistence

A stroke is written through to SQLite **once it is finished** — one row per
completed stroke, rather than one per pointer batch. A stroke left open when its
author disconnects is closed and stored too; only a stroke in flight when the
*process* dies is lost.

A room is read from the store the first time somebody joins it and dropped from
memory when the last participant leaves; the strokes stay on disk. `Clear` deletes
them.

Each stroke carries a board-wide `seq` assigned at `stroke_start`, so replay
order matches **draw** order even when one stroke is finished before another that
began earlier. That ordering matters: the eraser composites with
`destination-out`, so a replay in the wrong order would erase the wrong pixels.
`seq` is excluded from serialisation — clients replay in array order and never
see it.

SQLite runs in WAL mode with `synchronous=NORMAL`, and all access goes through
`aiosqlite`, so disk I/O never blocks the event loop. Boards untouched for
`WHITEBOARD_RETENTION_DAYS` are purged at startup. Set `WHITEBOARD_PERSISTENCE=0`
for the original ephemeral behaviour.

### Running more than one worker

By default a worker holds its boards in its own memory, so two workers mean two
unrelated boards. Point them at Redis and they share one — this is the one mode
that needs a package beyond `requirements.txt`, and a running Redis:

```bash
pip install redis
```

```bash
WHITEBOARD_REDIS_URL=redis://localhost:6379/0 uvicorn app.main:app --workers 4
```

Set the URL without installing the package and startup stops with a message
saying so, rather than an import error.

Every relayed frame is published to a per-room channel, so a worker receives
traffic only for the boards it hosts. Receiving workers apply the frame to their
own room state and relay the bytes on, which means a worker can serve the full
board to a late joiner even for strokes drawn entirely on another worker.
Participants live in a Redis hash, so `welcome` lists everybody rather than one
worker's share; entries belonging to a worker that died are evicted when its
heartbeat key expires.

Two details worth knowing:

* **Departure is detached and shielded.** A closing socket is cancelled as it
  unwinds, which aborts any `await` in its teardown — including the publish that
  tells other workers somebody left. Departure cleanup runs as a tracked
  background task with its own context, and the handler waits on it through
  `asyncio.shield`, so cancellation neither aborts the work nor escapes from a
  socket that has already gone. Outstanding tasks are drained at shutdown.
* **`busy_timeout` is set before `journal_mode=WAL`.** Switching to WAL takes a
  brief exclusive lock, so two workers starting at the same instant would
  otherwise race and one would fail with `database is locked`.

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
| `undo` / `redo` | — (no stroke id: see below) |
| `ping` | — |

**Server → client**

| Type | Fields |
|---|---|
| `welcome` | `user_id`, `room`, `users[]`, `strokes[]` (full history), `limits` |
| `user_joined` / `user_left` | `user` / `user_id` |
| `stroke_start` / `stroke_points` / `stroke_end` | the client frame plus `user_id` |
| `cleared` | `user_id` |
| `undone` / `redone` | `user_id`, `stroke_id` |
| `pong` | — |
| `error` | `code`, `detail` |

`stroke_id` is unique per sender, not globally; the server keys strokes by
`user_id:stroke_id`, so two people drawing at once can never collide.

### Undo and redo

`undo` and `redo` deliberately carry no stroke id. The server resolves the stroke from
the sending connection — for `undo`, that author's newest finished stroke; for `redo`,
the oldest of the ones they undid, since undo works backwards. Scope is therefore a
property of the protocol rather than a check that could be forgotten: there is no way
to name someone else's stroke.

Unlike drawing frames, the answer goes to the sender as well, because it needs to know
which stroke moved. An undone stroke is deleted from the store but kept in memory so it
can come back; drawing again discards it for good, the way an editor forgets its redo
stack once you make a fresh edit. A stroke still being drawn is never undone.

## HTTP endpoints

| Route | Purpose |
|---|---|
| `GET /` | The whiteboard client |
| `GET /healthz` | Liveness probe + live room count |
| `GET /api/rooms/{room}` | Participant and stroke counts; `active` distinguishes a live board from a merely stored one |
| `GET /api/limits` | Server-enforced protocol bounds |
| `GET /docs` | OpenAPI documentation |

## Configuration

| Variable | Default | Meaning |
|---|---|---|
| `WHITEBOARD_ALLOWED_ORIGINS` | *(empty — allow any)* | Comma-separated origins permitted to open a socket. **Set this in production** to prevent cross-site WebSocket hijacking. |
| `WHITEBOARD_MAX_CONNECTIONS_PER_ROOM` | `64` | Participants per board |
| `WHITEBOARD_MAX_ROOMS` | `200` | Simultaneously live boards |
| `WHITEBOARD_PERSISTENCE` | `1` | Set to `0` for ephemeral boards (no database) |
| `WHITEBOARD_DB_PATH` | `whiteboard.db` | SQLite file holding finished strokes |
| `WHITEBOARD_RETENTION_DAYS` | `30` | Boards untouched this long are purged at startup; `0` disables purging |
| `WHITEBOARD_REDIS_URL` | *(empty — single process)* | Redis connection for sharing boards between workers; needs `pip install redis` |

## Tests

```bash
pip install -r requirements-dev.txt && pytest
```

97 tests cover protocol validation, room-state limits and eviction, store round-trips
and retention, bus publish/presence/eviction, live relay between two clients, history
replay for late joiners, presence, error handling, boards surviving a restart, undo and
redo staying with their author, and two workers sharing a board over Redis.

The fan-out tests start a throwaway `redis-server`; they skip themselves if the binary
is not installed.

## Known limits

- **A stroke in flight is lost** if the process dies mid-draw; only finished strokes
  are written.
- **No auth** — anyone with the link can draw.
- **Undo belongs to a connection, not a person.** Reconnecting gives you a fresh
  identity, so you cannot undo strokes you drew before the drop.
- **A worker that adopts a board mid-stroke** missed that stroke's `stroke_start`, so it
  renders the tail of it in a default colour until the stroke is redrawn from history.
- **Concurrent strokes on different workers can tie on `seq`.** Each worker allocates
  draw order locally and reconciles upward from the bus; two strokes begun in the same
  instant on different workers may share a number, and their relative order is then
  arbitrary but stable.
- **SQLite across workers works on one host**, where WAL and `busy_timeout` handle the
  contention. Spread workers over several machines and it needs a client/server database.
- Erasing composites with `destination-out`, so it erases pixels rather than removing
  stroke objects; a late joiner replays strokes in order and sees the same result.
