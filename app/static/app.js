/*
 * whiteboard-collab client.
 *
 * Coordinates travel normalised to the unit square, so clients with different
 * window sizes agree on geometry. Local strokes are drawn immediately and sent
 * in per-frame batches; remote strokes are drawn incrementally as they arrive.
 */
(() => {
  "use strict";

  const PRESET_COLORS = [
    "#111827", // ink
    "#dc2626", // red
    "#ea580c", // orange
    "#ca8a04", // amber
    "#16a34a", // green
    "#0ea5e9", // sky
    "#4f46e5", // indigo
    "#db2777", // pink
  ];

  const MAX_POINTS_PER_MESSAGE = 128;
  const RECONNECT_BASE_MS = 500;
  const RECONNECT_MAX_MS = 10000;
  const PING_INTERVAL_MS = 25000;

  // ---------------------------------------------------------------- elements
  const canvas = document.getElementById("board");
  const ctx = canvas.getContext("2d");
  const statusEl = document.getElementById("status");
  const peersEl = document.getElementById("peers");
  const swatchesEl = document.getElementById("swatches");
  const pickerEl = document.getElementById("color-picker");
  const sizeEl = document.getElementById("size");
  const sizePreviewEl = document.getElementById("size-preview");
  const penBtn = document.getElementById("pen");
  const eraserBtn = document.getElementById("eraser");
  const undoBtn = document.getElementById("undo");
  const redoBtn = document.getElementById("redo");
  const clearBtn = document.getElementById("clear");
  const shareBtn = document.getElementById("share");
  const hintEl = document.getElementById("hint");

  // ------------------------------------------------------------------- state
  const room = (new URLSearchParams(location.search).get("room") || "main")
    .replace(/[^A-Za-z0-9_-]/g, "")
    .slice(0, 32) || "main";

  const state = {
    ws: null,
    userId: null,
    connected: false,
    reconnectAttempts: 0,
    reconnectTimer: null,
    pingTimer: null,
    strokes: new Map(), // "userId:strokeId" -> {color,width,tool,points:[{x,y}]}
    users: new Map(),   // userId -> {user_id,name,color}
    tool: "pen",
    color: PRESET_COLORS[0],
    width: Number(sizeEl.value),
    active: null,       // in-progress local stroke
    outbox: [],         // points awaiting flush
    flushQueued: false,
  };

  const strokeKey = (userId, strokeId) => `${userId}:${strokeId}`;

  // ------------------------------------------------------------------ canvas
  let cssWidth = 0;
  let cssHeight = 0;

  function resizeCanvas() {
    const rect = canvas.getBoundingClientRect();
    const dpr = window.devicePixelRatio || 1;
    cssWidth = rect.width;
    cssHeight = rect.height;
    canvas.width = Math.max(1, Math.round(rect.width * dpr));
    canvas.height = Math.max(1, Math.round(rect.height * dpr));
    ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
    redrawAll();
  }

  /** Scale a normalised point to CSS pixels. */
  const px = (point) => ({ x: point.x * cssWidth, y: point.y * cssHeight });

  function applyStrokeStyle(stroke) {
    ctx.lineCap = "round";
    ctx.lineJoin = "round";
    ctx.lineWidth = stroke.width;
    if (stroke.tool === "eraser") {
      ctx.globalCompositeOperation = "destination-out";
      ctx.strokeStyle = "rgba(0,0,0,1)";
    } else {
      ctx.globalCompositeOperation = "source-over";
      ctx.strokeStyle = stroke.color;
    }
  }

  /** Draw a stroke's points from `fromIndex - 1` onward. */
  function drawSegment(stroke, fromIndex) {
    const pts = stroke.points;
    if (pts.length === 0) return;
    applyStrokeStyle(stroke);

    if (pts.length === 1) {
      // A tap: render a dot so single clicks leave a mark.
      const p = px(pts[0]);
      ctx.beginPath();
      ctx.arc(p.x, p.y, Math.max(stroke.width / 2, 0.5), 0, Math.PI * 2);
      ctx.fillStyle = stroke.tool === "eraser" ? "rgba(0,0,0,1)" : stroke.color;
      ctx.fill();
      ctx.globalCompositeOperation = "source-over";
      return;
    }

    const start = Math.max(1, fromIndex);
    ctx.beginPath();
    const first = px(pts[start - 1]);
    ctx.moveTo(first.x, first.y);
    for (let i = start; i < pts.length; i += 1) {
      const p = px(pts[i]);
      ctx.lineTo(p.x, p.y);
    }
    ctx.stroke();
    ctx.globalCompositeOperation = "source-over";
  }

  function redrawAll() {
    ctx.save();
    ctx.setTransform(1, 0, 0, 1, 0, 0);
    ctx.clearRect(0, 0, canvas.width, canvas.height);
    ctx.restore();
    for (const stroke of state.strokes.values()) {
      if (!stroke.undone) drawSegment(stroke, 1);
    }
  }

  // --------------------------------------------------------------- transport
  function send(message) {
    if (state.ws && state.ws.readyState === WebSocket.OPEN) {
      state.ws.send(JSON.stringify(message));
      return true;
    }
    return false;
  }

  function flushOutbox() {
    state.flushQueued = false;
    if (!state.active || state.outbox.length === 0) return;
    const points = state.outbox;
    state.outbox = [];
    for (let i = 0; i < points.length; i += MAX_POINTS_PER_MESSAGE) {
      send({
        type: "stroke_points",
        stroke_id: state.active.strokeId,
        points: points.slice(i, i + MAX_POINTS_PER_MESSAGE),
      });
    }
  }

  function queueFlush() {
    if (state.flushQueued) return;
    state.flushQueued = true;
    requestAnimationFrame(flushOutbox);
  }

  function setStatus(label, stateName) {
    statusEl.textContent = label;
    statusEl.dataset.state = stateName;
  }

  function renderPeers() {
    peersEl.replaceChildren();
    const users = [...state.users.values()];
    for (const user of users.slice(0, 8)) {
      const el = document.createElement("span");
      el.className = "peer" + (user.user_id === state.userId ? " is-me" : "");
      el.style.background = user.color;
      el.textContent = (user.name || "?").charAt(0);
      el.title = user.user_id === state.userId ? `${user.name} (you)` : user.name;
      peersEl.append(el);
    }
    if (users.length > 8) {
      const more = document.createElement("span");
      more.className = "peer";
      more.style.background = "#9ca3af";
      more.textContent = `+${users.length - 8}`;
      more.title = `${users.length} people on this board`;
      peersEl.append(more);
    }
  }

  function connect() {
    clearTimeout(state.reconnectTimer);
    const scheme = location.protocol === "https:" ? "wss" : "ws";
    const ws = new WebSocket(`${scheme}://${location.host}/ws/${room}`);
    state.ws = ws;
    setStatus("connecting…", "connecting");

    ws.addEventListener("open", () => {
      state.connected = true;
      state.reconnectAttempts = 0;
      setStatus("live", "live");
      clearInterval(state.pingTimer);
      state.pingTimer = setInterval(() => send({ type: "ping" }), PING_INTERVAL_MS);
    });

    ws.addEventListener("message", (event) => {
      let msg;
      try {
        msg = JSON.parse(event.data);
      } catch {
        return;
      }
      handleMessage(msg);
    });

    ws.addEventListener("close", () => {
      state.connected = false;
      clearInterval(state.pingTimer);
      canvas.style.cursor = "not-allowed";
      state.active = null;
      updateHistoryButtons();
      const delay = Math.min(
        RECONNECT_MAX_MS,
        RECONNECT_BASE_MS * 2 ** state.reconnectAttempts,
      );
      state.reconnectAttempts += 1;
      setStatus(`reconnecting in ${Math.round(delay / 1000)}s…`, "offline");
      state.reconnectTimer = setTimeout(connect, delay);
    });

    ws.addEventListener("error", () => ws.close());
  }

  function handleMessage(msg) {
    switch (msg.type) {
      case "welcome": {
        // The server's state is authoritative on every (re)connect.
        state.userId = msg.user_id;
        state.users = new Map(msg.users.map((u) => [u.user_id, u]));
        state.strokes = new Map(
          msg.strokes.map((s) => [
            strokeKey(s.user_id, s.stroke_id),
            { color: s.color, width: s.width, tool: s.tool, points: s.points },
          ]),
        );
        canvas.style.cursor = "crosshair";
        renderPeers();
        redrawAll();
        updateHistoryButtons();
        break;
      }
      case "user_joined":
        state.users.set(msg.user.user_id, msg.user);
        renderPeers();
        break;
      case "user_left":
        state.users.delete(msg.user_id);
        renderPeers();
        break;
      case "stroke_start": {
        dropUndone(msg.user_id);
        state.strokes.set(strokeKey(msg.user_id, msg.stroke_id), {
          color: msg.color,
          width: msg.width,
          tool: msg.tool,
          points: [msg.point],
        });
        drawSegment(state.strokes.get(strokeKey(msg.user_id, msg.stroke_id)), 1);
        break;
      }
      case "stroke_points": {
        const stroke = state.strokes.get(strokeKey(msg.user_id, msg.stroke_id));
        if (!stroke) return;
        const from = stroke.points.length;
        stroke.points.push(...msg.points);
        drawSegment(stroke, from);
        break;
      }
      case "stroke_end":
        break;
      case "undone": {
        const stroke = state.strokes.get(strokeKey(msg.user_id, msg.stroke_id));
        if (!stroke) return;
        stroke.undone = true;
        redrawAll();
        updateHistoryButtons();
        break;
      }
      case "redone": {
        const stroke = state.strokes.get(strokeKey(msg.user_id, msg.stroke_id));
        if (!stroke) return;
        stroke.undone = false;
        redrawAll();
        updateHistoryButtons();
        break;
      }
      case "cleared":
        state.strokes.clear();
        redrawAll();
        updateHistoryButtons();
        break;
      case "error":
        console.warn("server rejected a frame:", msg.code, msg.detail);
        break;
      default:
        break;
    }
  }

  // ----------------------------------------------------------------- drawing
  function pointerToNormalised(event) {
    const rect = canvas.getBoundingClientRect();
    return {
      x: Math.min(1, Math.max(0, (event.clientX - rect.left) / rect.width)),
      y: Math.min(1, Math.max(0, (event.clientY - rect.top) / rect.height)),
    };
  }

  function beginStroke(event) {
    if (!state.connected) return;
    if (event.button !== undefined && event.button !== 0) return;

    hintEl.classList.add("is-hidden");
    canvas.setPointerCapture(event.pointerId);

    const strokeId = (crypto.randomUUID?.() || String(Date.now()) + Math.random().toString(36).slice(2));
    const point = pointerToNormalised(event);
    const stroke = {
      color: state.color,
      width: state.width,
      tool: state.tool,
      points: [point],
    };

    state.active = { strokeId, stroke };
    dropUndone(state.userId);
    state.strokes.set(strokeKey(state.userId, strokeId), stroke);
    drawSegment(stroke, 1);
    updateHistoryButtons();

    send({
      type: "stroke_start",
      stroke_id: strokeId,
      color: state.color,
      width: state.width,
      tool: state.tool,
      point,
    });
  }

  function extendStroke(event) {
    if (!state.active) return;

    // Coalesced events recover the full pointer path at high refresh rates.
    const raw = event.getCoalescedEvents ? event.getCoalescedEvents() : [];
    const events = raw.length > 0 ? raw : [event];
    const stroke = state.active.stroke;
    const from = stroke.points.length;

    for (const e of events) {
      const point = pointerToNormalised(e);
      const last = stroke.points[stroke.points.length - 1];
      // Drop sub-pixel jitter: it costs bandwidth and changes nothing visible.
      if (last && Math.abs(last.x - point.x) * cssWidth < 0.6 && Math.abs(last.y - point.y) * cssHeight < 0.6) {
        continue;
      }
      stroke.points.push(point);
      state.outbox.push(point);
    }

    if (stroke.points.length > from) {
      drawSegment(stroke, from);
      queueFlush();
    }
  }

  function endStroke(event) {
    if (!state.active) return;
    const { strokeId } = state.active;
    flushOutbox();
    send({ type: "stroke_end", stroke_id: strokeId });
    state.active = null;
    if (event && event.pointerId !== undefined && canvas.hasPointerCapture?.(event.pointerId)) {
      canvas.releasePointerCapture(event.pointerId);
    }
  }

  canvas.addEventListener("pointerdown", beginStroke);
  canvas.addEventListener("pointermove", extendStroke);
  canvas.addEventListener("pointerup", endStroke);
  canvas.addEventListener("pointercancel", endStroke);
  canvas.addEventListener("pointerleave", (event) => {
    // Pointer capture keeps the stroke alive outside the canvas; only finish
    // when capture was never taken (e.g. a mouse leaving mid-drag).
    if (state.active && !canvas.hasPointerCapture?.(event.pointerId)) endStroke(event);
  });

  // ------------------------------------------------------------------- tools
  function buildSwatches() {
    for (const color of PRESET_COLORS) {
      const button = document.createElement("button");
      button.type = "button";
      button.className = "swatch";
      button.style.background = color;
      button.setAttribute("role", "radio");
      button.setAttribute("aria-label", `Colour ${color}`);
      button.setAttribute("aria-checked", String(color === state.color));
      button.addEventListener("click", () => selectColor(color));
      swatchesEl.append(button);
    }
  }

  function selectColor(color) {
    state.color = color;
    setTool("pen");
    for (const el of swatchesEl.children) {
      el.setAttribute("aria-checked", String(el.style.background === hexToRgb(color)));
    }
    pickerEl.value = color;
    updateSizePreview();
  }

  /** The DOM reports inline colours as `rgb(...)`, so compare in that form. */
  function hexToRgb(hex) {
    const full = hex.length === 4
      ? `#${hex[1]}${hex[1]}${hex[2]}${hex[2]}${hex[3]}${hex[3]}`
      : hex;
    const n = parseInt(full.slice(1), 16);
    return `rgb(${(n >> 16) & 255}, ${(n >> 8) & 255}, ${n & 255})`;
  }

  function setTool(tool) {
    state.tool = tool;
    penBtn.classList.toggle("is-active", tool === "pen");
    eraserBtn.classList.toggle("is-active", tool === "eraser");
    penBtn.setAttribute("aria-pressed", String(tool === "pen"));
    eraserBtn.setAttribute("aria-pressed", String(tool === "eraser"));
    canvas.style.cursor = state.connected ? (tool === "eraser" ? "cell" : "crosshair") : "not-allowed";
    updateSizePreview();
  }

  /** Discard an author's undone strokes, as the server does on a new stroke. */
  function dropUndone(userId) {
    for (const [key, stroke] of state.strokes) {
      if (stroke.undone && key.startsWith(`${userId}:`)) state.strokes.delete(key);
    }
  }

  /** Enable undo and redo only when this user has something of their own. */
  function updateHistoryButtons() {
    let undoable = 0;
    let redoable = 0;
    for (const [key, stroke] of state.strokes) {
      if (!key.startsWith(`${state.userId}:`)) continue;
      if (stroke.undone) redoable += 1;
      else undoable += 1;
    }
    undoBtn.disabled = !state.connected || undoable === 0;
    redoBtn.disabled = !state.connected || redoable === 0;
  }

  function updateSizePreview() {
    const scale = 0.18 + (state.width / 64) * 0.82;
    sizePreviewEl.style.transform = `scale(${scale.toFixed(3)})`;
    sizePreviewEl.style.background = state.tool === "eraser" ? "#9ca3af" : state.color;
  }

  sizeEl.addEventListener("input", () => {
    state.width = Number(sizeEl.value);
    updateSizePreview();
  });

  pickerEl.addEventListener("input", () => selectColor(pickerEl.value));
  penBtn.addEventListener("click", () => setTool("pen"));
  eraserBtn.addEventListener("click", () => setTool("eraser"));

  undoBtn.addEventListener("click", () => send({ type: "undo" }));
  redoBtn.addEventListener("click", () => send({ type: "redo" }));

  clearBtn.addEventListener("click", () => {
    if (!state.connected) return;
    if (state.strokes.size > 0 && !confirm("Clear the board for everyone?")) return;
    send({ type: "clear" });
    state.strokes.clear();
    redrawAll();
  });

  shareBtn.addEventListener("click", async () => {
    const url = `${location.origin}${location.pathname}?room=${encodeURIComponent(room)}`;
    try {
      await navigator.clipboard.writeText(url);
      shareBtn.textContent = "Copied";
    } catch {
      shareBtn.textContent = url;
    }
    setTimeout(() => { shareBtn.textContent = "Copy link"; }, 1600);
  });

  window.addEventListener("keydown", (event) => {
    if (event.target instanceof HTMLInputElement) return;
    if (event.ctrlKey || event.metaKey) {
      const key = event.key.toLowerCase();
      if (key === "z") {
        event.preventDefault();
        send({ type: event.shiftKey ? "redo" : "undo" });
      } else if (key === "y") {
        event.preventDefault();
        send({ type: "redo" });
      }
      return;
    }
    if (event.key === "p" || event.key === "P") setTool("pen");
    if (event.key === "e" || event.key === "E") setTool("eraser");
  });

  // -------------------------------------------------------------------- boot
  const observer = new ResizeObserver(() => resizeCanvas());
  observer.observe(canvas);

  buildSwatches();
  setTool("pen");
  resizeCanvas();
  updateSizePreview();
  connect();
  document.title = room === "main" ? "whiteboard-collab" : `${room} · whiteboard-collab`;
})();
