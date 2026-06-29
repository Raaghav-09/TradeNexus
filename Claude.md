# TradeNexus — Project Master Context

## What This Is
Real-time order matching engine + miniature stock exchange. Three process tiers:
- **`/engine`** — C++ single-threaded matcher. Reads commands from stdin, emits events to stdout. Zero networking.
- **`/api`** — Node.js 20 + Express + socket.io + pg. Folds engine events into an L2 projection, fans out WS deltas, persists trades async.
- **`/web`** — React 18 + Vite dashboard. Order entry, depth chart, trade feed.
- **`/protocol`** — JSON Schemas (Draft 7) + golden transcripts. Source of truth for all message shapes.
- **`/tools`** — `gen` (synthetic order generator), `check-seq` (gap detector), `replay` (deterministic replay).

**Single symbol v1.** Messages carry `"symbol"` field to make multi-symbol a sharding change later.

---

## Non-Negotiable Decisions (validated in architecture review — do not revisit)

### Numeric representation
- Price = `int64` ticks. Field name: `price_ticks`. Config constant: `TICK_SIZE = 0.01`.
- Quantity = `int64` lots. Field name: `qty`. Config constant: `LOT_SIZE = 1`.
- **No float arithmetic on price or qty anywhere outside the React view layer.**
- DB: store both `BIGINT price_ticks` (authoritative) and `NUMERIC(18,8) price` (`price_ticks * tick_size`, for reporting).
- `node-postgres` returns `NUMERIC` as a **JavaScript string** — never cast to `Number` in Node; convert only at display time in React.

### IPC framing (stdin/stdout)
- **NDJSON:** one complete JSON object per line, `\n` terminated.
- Choice rationale: decoupling, testability, language-agnosticism — **not** latency. Binary seam (SBE + shared-memory ring) is the documented upgrade path.
- Node must maintain a **residual buffer** across `data` events and split on `\n`. Never `JSON.parse` a raw chunk.
- Engine **flushes stdout after every event line.** Never buffer output.
- OS pipe buffer is ~64 KB. If Node drains slowly, engine blocks. Solution: bounded output queue + writer thread. **Matcher thread never writes to stdout directly.**
- Malformed input line → emit `REJECT` with `reason: "MALFORMED"`, continue. Engine must never crash on bad input.

### C++ engine: data structures
```cpp
using Level   = std::list<Order>;
using BidSide = std::map<int64_t, Level, std::greater<int64_t>>; // descending
using AskSide = std::map<int64_t, Level>;                         // ascending

struct OrderBook {
    BidSide bids;
    AskSide asks;
    std::unordered_map<std::string, Level::iterator> id_index; // O(1) cancel
};
```
- **`std::list` not `std::deque`.** `list` iterators survive insertion/erasure of other nodes. `deque::pop_front` invalidates all iterators — an id→iterator index dies on first fill.
- **Erase the map node when a Level's list becomes empty.** Failing to do so silently degrades traversal performance and pollutes L2 snapshots.

### C++ engine: threading model
- **Matcher is single-threaded and owns OrderBook with no lock.**
- Thread layout: `reader thread → lock-free SPSC ring → matcher thread → bounded output queue → writer thread`.
- **No `std::mutex` on OrderBook ever.** Matching is inherently sequential; a global lock adds overhead with zero concurrency gain (stdin is already serialized).
- Clock: injected via a `ClockProvider` interface (enables deterministic test replay). Never call `std::chrono::system_clock::now()` directly in matching logic.
- Sequence number: global `uint64_t`, incremented and stamped **at emit**, never pre-assigned.

### Matcher interface (Strategy Pattern)
```cpp
class IMatcher {
public:
    virtual void match(Order& incoming, OrderBook& book,
                       std::vector<Event>& out_events) = 0;
};
class FifoMatcher    : public IMatcher {};  // Phase 1 — build first
class ProRataMatcher : public IMatcher {};  // Phase 2 — build last
```
Selected at startup: `./engine --matcher=fifo|prorata`. Default: `fifo`.

---

## Full Message Contract

### Commands (Node → Engine stdin)
```jsonc
// NEW order
{
  "type": "NEW", "id": "<uuid>", "symbol": "AAPL",
  "side": "BUY" | "SELL",
  "order_type": "LIMIT" | "MARKET",
  "tif": "GTC" | "IOC" | "FOK",
  "price_ticks": 10050,   // required for LIMIT; null/absent for MARKET
  "qty": 100,
  "timestamp_ns": 1717000000000000000
}

// CANCEL
{ "type": "CANCEL", "id": "<uuid>", "symbol": "AAPL" }
```

### Events (Engine → Node stdout) — ALL carry `seq` and `timestamp_ns`
```jsonc
{ "type": "ACK",        "seq": 1, "id": "...", "symbol": "AAPL", "timestamp_ns": N }
{ "type": "REJECT",     "seq": 2, "id": "...", "symbol": "AAPL", "timestamp_ns": N,
                         "reason": "NO_LIQUIDITY" | "INVALID_PRICE" | "UNFILLABLE_FOK" | "MALFORMED" }
{ "type": "TRADE",      "seq": 3, "maker_id": "...", "taker_id": "...", "symbol": "AAPL",
                         "price_ticks": 10050, "qty": 50, "timestamp_ns": N }
{ "type": "CANCEL_ACK", "seq": 4, "id": "...", "symbol": "AAPL", "timestamp_ns": N }
{ "type": "EXPIRED",    "seq": 5, "id": "...", "symbol": "AAPL", "timestamp_ns": N }
{ "type": "BOOK_DELTA", "seq": 6, "symbol": "AAPL",
                         "side": "BID" | "ASK", "price_ticks": 10050, "qty": 200, "timestamp_ns": N }
// qty=0 in BOOK_DELTA means price level removed
```
Every command produces at least one event (ACK | REJECT | CANCEL_ACK | EXPIRED). Every TRADE also produces one or more BOOK_DELTAs.

---

## Execution Rules

| Order Type | Behaviour |
|---|---|
| LIMIT GTC | Cross if resting top crosses incoming price; remainder rests. Partial fills allowed. |
| LIMIT IOC | Cross immediately; **kill remainder** — never rest. |
| LIMIT FOK | **Two-pass**: dry-run compute `fillable_qty` without modifying book; if `fillable_qty >= order.qty` commit all trades; else emit single REJECT, zero trades. No rollback logic — the dry-run prevents touching the book. |
| MARKET | Sweep opposite side across levels until filled or liquidity exhausted. **Remainder killed** (market ≡ IOC). Reject if opposite side is empty (`NO_LIQUIDITY`). Apply price collar (configurable max excursion in ticks). |

**Pro-rata remainder rule:** proportional allocation floors to lot size. Residual lots distributed by **time priority** (earliest resting order gets the residual). Σ(allocations) must equal `taker.qty` exactly.

**Engine invariants — must never be violated:**
1. `best_bid_ticks < best_ask_ticks` after every operation (no crossed book).
2. No trade-through: taker gets `best_ask` or better (buy), `best_bid` or better (sell).
3. Qty conservation: `Σ submitted = Σ filled + Σ resting + Σ cancelled + Σ expired`.
4. Sequence numbers contiguous from 1..N, assigned at emit.

---

## Snapshot ↔ Delta Sync Protocol (do not skip — this prevents ghost levels)

**Engine/Node side:**
- Every BOOK_DELTA carries a monotonic `seq`.
- `GET /book` returns `{ bids, asks, seq: N }` where N is the seq of the last applied BOOK_DELTA.
- **Snapshot must be built synchronously** — no `await` mid-serialize or the snapshot is torn.

**Client handshake (React):**
1. Connect socket → **buffer** all incoming deltas (do not apply yet).
2. `GET /book` → receive `{ bids, asks, seq: S }`.
3. Apply buffered deltas where `delta.seq > S` in order. Discard `delta.seq <= S`.
4. On any gap (`incoming.seq !== lastApplied + 1`) → discard all local state, return to step 1.
5. On socket reconnect → return to step 1.

---

## Node.js Patterns

```js
// Spawn and supervise engine
const engine = spawn('./engine/build/engine', ['--matcher=fifo']);
// Chunk-safe NDJSON parser
let residual = '';
engine.stdout.on('data', chunk => {
  residual += chunk;
  const lines = residual.split('\n');
  residual = lines.pop();           // keep incomplete last fragment
  for (const line of lines) if (line) handleEvent(JSON.parse(line));
});

// L2 projection (CQRS read model)
function applyDelta(delta) {
  const side = delta.side === 'BID' ? book.bids : book.asks;
  if (delta.qty === 0) delete side[delta.price_ticks];
  else side[delta.price_ticks] = delta.qty;
  lastSeq = delta.seq;
}

// Snapshot endpoint — no async in serialize
app.get('/book', (req, res) => {
  res.json({ bids: { ...book.bids }, asks: { ...book.asks }, seq: lastSeq });
});

// POST /order — validate then pipe
app.post('/order', (req, res) => {
  const valid = ajv.validate(newOrderSchema, req.body);
  if (!valid) return res.status(400).json({ errors: ajv.errors });
  engine.stdin.write(JSON.stringify(req.body) + '\n');
  res.status(202).json({ id: req.body.id });
});

// DB writer — decoupled, bounded queue, idempotent
const tradeQueue = [];          // bounded — shed at MAX_QUEUE_DEPTH with alert
async function flushTrades() {
  if (!tradeQueue.length) return;
  const batch = tradeQueue.splice(0, BATCH_SIZE);
  // INSERT ... ON CONFLICT (seq) DO NOTHING
}
setInterval(flushTrades, FLUSH_INTERVAL_MS);
```

---

## PostgreSQL Schema

```sql
CREATE TABLE trades (
    seq          BIGINT PRIMARY KEY,
    symbol       TEXT NOT NULL,
    maker_id     UUID NOT NULL,
    taker_id     UUID NOT NULL,
    price_ticks  BIGINT NOT NULL,
    price        NUMERIC(18,8) NOT NULL,   -- price_ticks * tick_size; for reporting only
    qty          BIGINT NOT NULL,
    executed_at  TIMESTAMPTZ NOT NULL
);

CREATE TABLE order_events (
    seq         BIGINT PRIMARY KEY,
    symbol      TEXT NOT NULL,
    event_type  TEXT NOT NULL,
    payload     JSONB NOT NULL,
    created_at  TIMESTAMPTZ NOT NULL
);

CREATE INDEX trades_symbol_ts ON trades (symbol, executed_at DESC);
```

---

## React Patterns

- **Delta application:** buffer until snapshot; apply strictly by ascending `seq`. Never apply out of order.
- **Rendering:** batch all deltas received since last frame into a single `setState` via `requestAnimationFrame`. Never `setState` per individual message.
- **Trade feed:** `react-window` virtualized list. Prepend new trades. Cap list length at N entries.
- **Reconnect:** `GET /book` → discard stale state → apply buffered deltas from `seq > snapshot.seq`.
- **Price display:** `(price_ticks * TICK_SIZE).toFixed(2)` — only at the render boundary, never stored as float in state.

---

## API Endpoints

```
GET  /book             → { seq: N, bids: {price_ticks: qty, ...}, asks: {...} }
POST /order            → 202 { id } | 400 { errors: [...] }
GET  /trades?limit=N   → trades[] from Postgres, most recent first
GET  /health           → { engine: "up"|"down", db: "up"|"down", seq: N }
```

---

## Phase Gates

| Phase | What ships | Checkpoint (must pass before next phase) |
|-------|-----------|------------------------------------------|
| **0 — Contracts** | JSON Schemas, golden transcript, `protocol.md` | `npx ajv validate -s protocol/schemas/*.json -d protocol/fixtures/*.json` all pass |
| **1 — FIFO core** | `Order`, `OrderBook`, `FifoMatcher`, limit orders, partial fills, cancel. File-based I/O only (no live loop). Catch2 tests. | `./engine < tests/fifo_in.jsonl \| diff -u tests/fifo_expected.jsonl -` (byte-exact). Unit tests: time priority, no trade-through, conservation, seq contiguous. |
| **2 — Order types** | Market orders + collar, IOC, FOK (two-pass), GTC default, ProRataMatcher | FOK unfillable → 0 TRADE events. IOC → no remainder resting. Pro-rata: Σ allocs == taker.qty, rounding case passes. |
| **3 — Live loop** | Production main loop: reader thread → SPSC ring → matcher → bounded queue → writer. Graceful shutdown on SIGTERM. | `tools/gen --count=100000 \| ./engine \| tools/check-seq` → no gaps. Malformed line → REJECT, engine stays up. kill-TERM → flushes and exits 0. |
| **4 — Node** | Spawn engine, chunk-safe NDJSON parser, L2 projection, seq tracking, socket.io delta broadcast, `GET /book`, `POST /order`, child supervision. | `GET /book` == independently re-folded delta log. Gap drill: drop one delta to client → detects gap → resyncs → book matches GET /book exactly. |
| **5 — Postgres** | Schema + migrations, pg.Pool, batch writer, idempotency. | K trades → exactly K rows. Replay same log → still K rows. Inject DB latency → WS delta cadence and POST /order latency unchanged. |
| **6 — React** | Order form, depth chart (rAF-batched, seq-aware), virtualized trade feed, connection/seq status. | Playwright: crossing order in UI → appears in book + feed. Reconnect → book matches GET /book. 60fps under burst, DOM node count bounded. |
| **7 — Hardening** | Replay tool, metrics (p50/p99 matching, queue depths, WS fanout, DB lag), supervised restart-with-replay, chaos scripts, load test. | Same input log twice → diff of sequenced output is empty. kill-9 engine → respawn + replay → rebuilt book == pre-crash projection. Load target: state explicit orders/sec and p99 latency. |

---

## Build Toolchain

| Component | Tools |
|---|---|
| Engine | C++17, CMake 3.20+, Catch2, nlohmann/json (header-only, vendored) |
| API | Node.js 20 LTS, TypeScript, Express 4, socket.io 4, pg 8, ajv 8 |
| Web | React 18, Vite, TypeScript, react-window, recharts or plain SVG |
| DB | PostgreSQL 16 |
| CI | GitHub Actions: schema validate → engine tests → Node integration → Playwright e2e |

---

## Pitfall Reference (memorize before touching engine code)

| # | Bug | Fix |
|---|-----|-----|
| 1 | `deque::pop_front` invalidates all iterators — id-index breaks on first fill | `std::list` + `unordered_map<id, list::iterator>` |
| 2 | Float price → phantom crosses and missed fills (`0.1 + 0.2 != 0.3`) | `int64_t` ticks throughout |
| 3 | `pg` returns NUMERIC as JS string, `Number(s)` loses precision | Keep as string in Node; convert only in React |
| 4 | `await` mid-snapshot serialize → client receives torn book | Synchronous atomic serialize for GET /book |
| 5 | JSON object splits across pipe `data` events | Residual-buffer NDJSON parser |
| 6 | OS pipe buffer (~64 KB) full → matcher blocks on stdout | Bounded output queue + writer thread; matcher never touches stdout |
| 7 | Empty price level not erased → map traversal degrades | Erase map node immediately when list empties |
| 8 | FOK matched then rolled back → complex + racy | Two-pass dry-run; never touch book on unfillable FOK |
| 9 | Market order into empty opposite side hangs or rests | Reject with `NO_LIQUIDITY` immediately |
| 10 | Pro-rata floor rounding → residual qty created or lost | Largest-time-priority order absorbs residual; assert sum == taker.qty |
| 11 | Snapshot seq not recorded → delta/snapshot race | Tag every snapshot with its `seq`; client discards `delta.seq <= snapshot.seq` |
| 12 | `std::mutex` on OrderBook held during stdout write | Writer thread owns stdout; matcher enqueues, never writes |

---

## Current State
Greenfield. Empty git repo. No code written. Start with Phase 0.
