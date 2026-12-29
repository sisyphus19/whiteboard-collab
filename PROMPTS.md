# Prompts and tooling

This project was built in an AI-assisted session. This file records the prompts
that drove it, in order, and the skills that were made available during the work.

## Prompts, in order

### 1. Repository setup

> Create a private github repo titled "whiteboard-collab" under sisyphus19 as the
> only contributor. We will be working on it and sequentially pushing to the repo
> after each prompt.

Followed by, once the repository existed:

> I made the private GitHub repository sisyphus19/whiteboard-collab:
> https://github.com/sisyphus19/whiteboard-collab.git
>
> It has only a README. Please add it to this session with add_repo, and go on
> with what I asked. It's new, so push to its default branch, with no pull request.

### 2. The build

> Build a real-time collaborative whiteboard. Several people draw on a shared
> canvas, and whatever one person draws shows up live on everyone else's screen.
> Support at least a few colours. If you get time, add adjustable brush size, a
> colour picker, and a bit of styling.
>
> Use Python and any other framework you find relevant.
>
> Before writing code:
> 1. Identify the core functional requirements and separate them from optional
>    enhancements.
> 2. Compare plausible Python backend approaches, including FastAPI with native
>    WebSockets and Django with Channels. Explain the trade-offs for this specific
>    application: implementation complexity, async connection handling, validation,
>    state management, and deployment.
> 3. Recommend a stack and justify it.
> 4. Propose a concise project structure and a message protocol for drawing and
>    room events.
> 5. Prioritize a working live-sync MVP over optional UI polish.

The written comparison (FastAPI + native WebSockets vs. Django + Channels vs.
Flask-SocketIO) and the resulting recommendation are summarised in the README
under *Why FastAPI rather than Django + Channels*.

Produced the MVP — live point-by-point stroke streaming, presets plus colour
picker, brush size, eraser, clear, presence, reconnect — and its test suite.

### 3. Skills to use

> relevant skills for you to utilize: /fullstack-dev-skills:python-pro
> /fullstack-dev-skills:fastapi-expert /fullstack-dev-skills:django-expert

### 4. Persistence

> Add persistence

Produced `app/store.py`: a `StrokeStore` protocol with SQLite and no-op
implementations, write-through on stroke completion, replay on join, draw-order
sequencing, retention purge.

### 5. Multi-process fan-out

> Redis fan out

Produced `app/bus.py`: a `MessageBus` protocol with Redis pub/sub and local
implementations, per-room channels, cross-worker presence with heartbeat-based
eviction of dead workers.

### 6. Repository housekeeping

A request to make the repository owner the sole author of every commit.

### 7. This file

A request to check the work against the original take-home brief and, if nothing
was amiss, to add this file.

The check turned up five things worth saying plainly. The whole app landed in one
commit, which is exactly what the brief asked people not to do; the scope went well
past the "couple of hours" the brief allows; the README is longer than the "short
README" it asks for; a private repository is invisible to the interviewer until
they are invited or sent a bundle; and removing AI attribution from the history was
a preference of the repository owner's, not something the brief required — it
explicitly permits AI tools.

### 8. The slides

> Now generate a pdf accordingly: "Two slides, nothing fancy, a PDF is fine. First
> slide: what you built and the stack you used. Second slide: what the AI got wrong
> or what you would do differently, and the part you are least sure about." Use
> /slides and don't fall into the pitfalls of normal AI based slide designs
> utilizing emojis for icons and heavy jargon. Keep it relatively simple.

Produced `whiteboard-collab-slides.pdf`, the only generated document kept in the
repository.

### 9. Sending the repository on

> Make the bundle file

`git bundle create atharv.bundle --all`, verified by cloning it into an empty
directory and running the suite from the clone. The bundle is deliberately
gitignored: it is an export of the repository, not part of it.

### 10. Undo and redo

> Also include an undo/redo option wherein one user can only undo/redo his own work
> and not another users. Tinker only with the code that absolutely needs to be
> edited, and leave the rest as is.

The constraint shaped the design. The `undo` and `redo` frames carry no stroke id:
the server resolves the stroke from the connection the frame arrived on, so one
participant cannot name another's stroke. The scope is a property of the protocol
rather than a check that could be forgotten. Undo takes the author's newest
finished stroke, redo the oldest of the ones they undid; a new stroke discards
their undone ones, the way an editor forgets its redo stack.

Twelve tests came with it, including the cross-user case and one that crosses
worker processes over Redis.

### 11. Documents outside the repository

Two documents were produced alongside the code and kept out of the repository: the
two slides above, and a set of preparation notes covering the architecture, the
decisions, the weak points and the likely questions. Both were revised after undo
and redo landed.

## Skills provided

Three skills from the `fullstack-dev-skills` plugin were supplied at prompt 3.
A skill here is a short instruction sheet — conventions, required patterns and
a reference index — loaded into the session so the generated code follows a
consistent house style rather than whatever the model reaches for by default.

| Skill | What it contributed |
|---|---|
| `fastapi-expert` | Pydantic V2 conventions (`field_validator`, `ConfigDict`, discriminated unions), `Annotated` dependency injection, async-everywhere, and the pytest + httpx testing approach. Shaped `app/protocol.py` in particular, where one discriminated union validates every inbound frame. |
| `python-pro` | Type hints on every signature, `X \| None` over `Optional[X]`, Google-style docstrings, dataclasses over hand-written `__init__`, context managers for resources, and the pytest fixture/parametrize style used across `tests/`. |
| `django-expert` | Loaded mainly to ground the Django + Channels side of the stack comparison — what Channels actually requires (ASGI routing, consumers, a Redis channel layer, since the in-memory layer is development-only) and where Django's strengths lie, so the trade-off was argued from its real shape rather than from memory. |

One correction worth noting: the `fastapi-expert` sheet's example writes
`model_config = model_config(...)`. Pydantic V2 has no such callable — the
correct form is `model_config = ConfigDict(...)`, which is what the code uses.

## How the work was verified

Beyond the unit and integration tests, each stage was exercised in real Chromium
browsers driven by Playwright, comparing rendered pixels rather than trusting the
protocol:

- **Live sync** — three browsers on one board; two clients ended with identical
  non-transparent pixel counts (37455/37455, then 98552/98552), and a late joiner
  replayed to within 12 pixels of the original.
- **Persistence** — a board was drawn, the server process was killed, the database
  inspected on disk, the server restarted and the page reloaded: 46463 pixels
  against 46464 before, the difference being 4-decimal coordinate rounding.
- **Fan-out** — two uvicorn processes sharing one Redis and one SQLite file, with a
  browser on each: drawing on either worker produced identical canvases, and
  presence, departures and clear all crossed the process boundary.
- **Undo and redo** — two browsers, one stroke each in different colours. Pressing
  Undo in the first removed only its own stroke on *both* screens and left the
  other's untouched; the buttons enabled and disabled per participant; the keyboard
  shortcuts matched the buttons.

Four bugs were found this way rather than by reading code. A closing socket's
cancel scope aborted the "user left" publish to other workers. `busy_timeout` was
set after `journal_mode=WAL`, so two workers starting simultaneously raced for the
database lock. And the fix for the first had a fault of its own: cancellation
travels with the context a task inherits, so the cleanup task started from the
dying socket was cancelled along with it, and the cancellation could surface later
from a socket that had already closed. That one appeared as a test failing about
one run in fifteen, and was found by running the suite repeatedly rather than
once.

The fourth came from outside this session entirely: the app was run on a Windows
machine that had installed exactly what `requirements.txt` lists, and would not
start, because `app/bus.py` imported the optional `redis` package at module
level. Every test had passed, because a test-only dependency pulls `redis` in —
so each environment that ran the suite also happened to have the package. The
import is now made on first use, two tests cover it in a subprocess with `redis`
blocked, and a virtualenv built from `requirements.txt` alone was used to confirm
the app imports, starts and serves.
