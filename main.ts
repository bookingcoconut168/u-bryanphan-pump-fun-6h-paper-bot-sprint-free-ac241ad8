// Pump.fun 6H paper bot — deterministic early-momentum rotation bot, v6.
//
// Protocol: agent-fun/replay/v2 over stdin/stdout JSON lines.
// The hello handshake arrives first and delivers capital, caps, fees and the
// 2-slot latency; then each event batch arrives for one slot and we answer it
// with the orders decided on that slot (they fill 2 slots later, so every
// decision prices off the reserves we have just seen, with a slippage budget).
// No clock, no environment, no Math.random anywhere: every decision is a pure
// function of the event stream, so two runs produce byte-identical action logs.
//
// Version history on the dev window (net PnL, round trips):
//   v1 -3.12 SOL, 510 trips: buying the first +15% spike loses — the spike
//     is the creator and early snipers pumping a coin they are about to dump.
//   v2 -0.45 SOL, 75 trips: second-leg filter + 3 SOL reserves fixed most
//     of the bleed, but +20%/-10% exits need a 33% win rate (got 31%), and
//     75 trips over 24h scales to ~19 over the 6h final window — too close
//     to the 20-mint guardrail.
//   v3 -0.51 SOL, 104 trips: asymmetric +40%/-8% exits did not help —
//     winners fade before +40% and the trailing/age exits decide outcomes.
//   v4 -1.06 SOL, 448 trips: entering on reserve growth (>= 2 SOL, +10%)
//     looked +3.6% gross/trade in offline touch analysis, but the 2-slot
//     fill latency eats the edge in the real harness.
//   v5 -1.29 SOL, 447 trips: capping buy slippage at 3% made it worse —
//     rejected buys just retry and fill later at bad prices.
// v7 (this version): v6's entry filters, relaxed one notch (12 trades,
// 5 buyers, 0.4 SOL buy volume, +20% gain, 2.5 SOL reserves, 45..1200
// slots) — v6's 77 trips over the 24h dev window scale to ~19 over the 6h
// final window, too close to the 20-mint guardrail. v7 trades a little dev
// PnL for the trip count the final window needs to clear that bar.
// v4's fill-price entry (the entry price is the actual buy FILL's
// quote/token, not the decision-time price — fills land 2 slots later,
// usually higher during a pump) and rejected-buy retry, with the
// best touch-analysis exits (+15% / -12% / 300-slot hold, TP-first 39%
// vs SL-first 50% at that setting) and a tight trail that banks brief
// spikes (once up >= 12%, exit on a fall to 88% of the peak). The shorter
// 300-slot hold also frees position slots faster than v2's 600, lifting
// trade count above v2's 75 so the 6h final window should clear 20 mints.
// Fees are ~2.7% of a 0.10 SOL round trip.
//
// Strategy:
//   * Watch every newly created mint. A mint earns a buy only when:
//     - it is 60..900 slots old (past the sniper seconds, still early),
//     - >= 15 trades, >= 6 distinct buyers, >= 0.5 SOL of buy volume at
//       least 3x sell volume, no single buyer over half the buy volume,
//     - price up >= 25% from creation AND still up >= 5% from its price
//       at trade 10 (sustained momentum, not a spike-and-fade),
//     - real reserves >= 3 SOL (so the 100 bps per-order reserve cap still
//       allows a >= 0.01 SOL round trip with room to spare).
//   * Buy a fixed 0.10 SOL, at most 5 open positions, one trade per mint,
//     so the bot rotates across many mints and clears the 20-distinct-mint
//     guardrail instead of camping on one coin.
//   * Exit on take-profit (+15%), stop-loss (-12%), a 12% fall from the
//     peak once the trade was up >= 12%, or after 300 slots (~2 min).

const LAMPORTS_PER_SOL = 1_000_000_000n;
const BUY_LAMPORTS = 100_000_000n; // 0.10 SOL per entry
const MIN_BUY_LAMPORTS = 10_000_000n; // 0.01 SOL: smallest counted round trip
const MAX_OPEN_POSITIONS = 5;
const MAX_ORDERS_PER_BATCH = 16;

const ENTRY_MIN_TRADES = 12;
const ENTRY_MIN_BUYERS = 5;
const ENTRY_MIN_BUY_VOL = 400_000_000n; // 0.4 SOL of buys
const ENTRY_MIN_GAIN = 1.2; // price vs creation price
const ENTRY_MIN_AGE_SLOTS = 45;
const ENTRY_MAX_AGE_SLOTS = 1200;
const ENTRY_MIN_REAL_RESERVES = 2_500_000_000n; // 2.5 SOL
const ENTRY_SECOND_LEG = 1.03; // price now vs price at trade 10

const TAKE_PROFIT = 1.15;
const STOP_LOSS = 0.88;
const TRAIL_TRIGGER = 1.12; // peak gain that arms the trailing exit
const TRAIL_DROP = 0.88; // sell when price falls to 88% of the peak
const MAX_HOLD_SLOTS = 300;
const MAX_SLIPPAGE_BPS = 1000; // 10%: fills land 2 slots after the decision
const MAX_ENTRIES_PER_BATCH = 3;

type U64 = string;

interface Hello {
  type: 'hello';
  protocol: string;
  seed: U64;
  capital: { lamports: U64 };
  caps: {
    max_open_positions: number;
    max_order_bps_of_real_reserve: number;
    max_orders_per_batch: number;
    shorts: boolean;
    leverage: boolean;
  };
  latency_slots: number;
  fees: {
    protocol_bps_fallback: number;
    creator_bps_fallback: number;
    base_fee_lamports: U64;
    priority_fee_lamports: U64;
    failed_tx_bps: number;
  };
}

interface ChainEvent {
  event: 'TradeEvent' | 'CreateEvent' | 'CompleteEvent';
  mint: string;
  slot: number;
  is_buy?: boolean;
  user?: string;
  sol_amount?: U64;
  virtual_sol_reserves?: U64;
  virtual_token_reserves?: U64;
  virtual_quote_reserves?: U64;
  real_quote_reserves?: U64;
}

interface Fill {
  client_id: string;
  mint: string;
  side: 'buy' | 'sell';
  status: 'filled' | 'rejected' | 'failed';
  token_amount: U64;
  quote_lamports: U64;
}

interface Mark {
  mint: string;
  slot: number;
  virtual_token_reserves: U64;
  virtual_quote_reserves: U64;
  real_token_reserves: U64;
  real_quote_reserves: U64;
}

interface Position {
  mint: string;
  token_amount: U64;
  cost_lamports: U64;
}

interface Batch {
  type: 'batch';
  seq: number;
  slot: number;
  events: ChainEvent[];
  marks: Mark[];
  fills: Fill[];
  account: { cash_lamports: U64; positions: Position[] };
}

interface Done {
  type: 'done';
  seq: number;
  reason: string;
  account: { cash_lamports: U64; positions: Position[] };
}

interface Order {
  side: 'buy' | 'sell';
  client_id: string;
  mint: string;
  quote_lamports?: string;
  token_amount?: string;
  max_slippage_bps: number;
}

interface MintState {
  mint: string;
  createdSlot: number | null;
  createPrice: number; // SOL per token at creation (virtual reserves ratio)
  lastPrice: number;
  peakPrice: number;
  priceAtTrade10: number; // price when the 10th trade landed (0 until then)
  realQuoteReserves: bigint;
  trades: number;
  buyVol: bigint;
  sellVol: bigint;
  buyers: Set<string>;
  buyerVol: Map<string, bigint>;
  maxBuyerVol: bigint;
  complete: boolean;
  entered: boolean; // a buy was sent (or position held) — one trade per mint
  exited: boolean;
  entryPrice: number; // actual fill price (quote/token), 0 until the buy fills
  entrySlot: number;
}

function priceOf(vQuote: bigint, vToken: bigint): number {
  if (vToken === 0n) return 0;
  return Number(vQuote) / Number(vToken);
}

function newMintState(mint: string): MintState {
  return {
    mint,
    createdSlot: null,
    createPrice: 0,
    lastPrice: 0,
    peakPrice: 0,
    priceAtTrade10: 0,
    realQuoteReserves: 0n,
    trades: 0,
    buyVol: 0n,
    sellVol: 0n,
    buyers: new Set<string>(),
    buyerVol: new Map<string, bigint>(),
    maxBuyerVol: 0n,
    complete: false,
    entered: false,
    exited: false,
    entryPrice: 0,
    entrySlot: 0,
  };
}

async function main(): Promise<void> {
  let hello: Hello | null = null;
  let cash = 0n;
  let txFee = 0n;
  let nextClient = 1;
  const mints = new Map<string, MintState>();
  const positions = new Map<string, { tokens: bigint; cost: bigint }>();
  const pendingBuys = new Map<string, { mint: string; size: bigint }>();
  const pendingSells = new Map<string, string>(); // client_id -> mint
  const pendingBuyMints = new Set<string>();
  const pendingSellMints = new Set<string>();

  // Read stdin as a byte stream and split it into lines ourselves: no readline
  // dependency, no buffering surprises, and the loop stays fully deterministic.
  let buf = '';
  const lines: string[] = [];
  let resolveLine: (() => void) | null = null;
  let stdinEnded = false;
  process.stdin.setEncoding('utf8');
  process.stdin.on('data', (chunk: string) => {
    buf += chunk;
    let idx = buf.indexOf('\n');
    while (idx !== -1) {
      lines.push(buf.slice(0, idx));
      buf = buf.slice(idx + 1);
      idx = buf.indexOf('\n');
    }
    if (resolveLine !== null) {
      const r = resolveLine;
      resolveLine = null;
      r();
    }
  });
  process.stdin.on('end', () => {
    stdinEnded = true;
    if (resolveLine !== null) {
      const r = resolveLine;
      resolveLine = null;
      r();
    }
  });

  async function nextLine(): Promise<string | null> {
    for (;;) {
      const line = lines.shift();
      if (line !== undefined) return line;
      if (stdinEnded) return buf.length > 0 ? buf : null;
      await new Promise<void>((resolve) => {
        resolveLine = resolve;
      });
    }
  }

  function sendReply(seq: number, orders: Order[]): void {
    process.stdout.write(`${JSON.stringify({ type: 'reply', seq, orders })}\n`);
  }

  for (;;) {
    const raw = await nextLine();
    if (raw === null) break;
    const line = raw.trim();
    if (line === '') continue;
    const msg = JSON.parse(line) as Hello | Batch | Done;

    if (msg.type === 'hello') {
      hello = msg;
      cash = BigInt(msg.capital.lamports);
      txFee = BigInt(msg.fees.base_fee_lamports) + BigInt(msg.fees.priority_fee_lamports);
      continue;
    }

    if (msg.type === 'done') {
      console.error(
        `done: cash=${msg.account.cash_lamports} positions=${msg.account.positions.length}`,
      );
      break;
    }

    // ---- batch: fold fills, account, marks, then events, in that order ----
    const batch = msg as Batch;
    if (hello === null) throw new Error('batch before hello');

    for (const fill of batch.fills) {
      if (fill.side === 'buy') {
        pendingBuys.delete(fill.client_id);
        pendingBuyMints.delete(fill.mint);
        const st = mints.get(fill.mint);
        if (st !== undefined) {
          if (fill.status === 'filled') {
            // True entry price from the fill itself: the buy landed 2 slots
            // after the decision, usually at a higher price during a pump.
            const quote = BigInt(fill.quote_lamports);
            const tokens = BigInt(fill.token_amount);
            if (tokens > 0n) {
              st.entryPrice = Number(quote) / Number(tokens);
              st.peakPrice = st.entryPrice;
            }
          } else {
            // Rejected or failed: no position, free the mint for a retry.
            st.entered = false;
            st.entryPrice = 0;
            st.entrySlot = 0;
          }
        }
      } else {
        pendingSells.delete(fill.client_id);
        pendingSellMints.delete(fill.mint);
        if (fill.status === 'filled') {
          const st = mints.get(fill.mint);
          if (st !== undefined) st.exited = true;
        }
      }
    }

    cash = BigInt(batch.account.cash_lamports);
    positions.clear();
    for (const p of batch.account.positions) {
      const tokens = BigInt(p.token_amount);
      if (tokens > 0n) {
        positions.set(p.mint, { tokens, cost: BigInt(p.cost_lamports) });
      }
    }

    // Marks refresh the latest reserves of mints we hold or have orders on.
    for (const m of batch.marks) {
      const st = mints.get(m.mint);
      if (st === undefined) continue;
      const p = priceOf(BigInt(m.virtual_quote_reserves), BigInt(m.virtual_token_reserves));
      if (p > 0) {
        st.lastPrice = p;
        if (st.entryPrice > 0 && p > st.peakPrice) st.peakPrice = p;
      }
      st.realQuoteReserves = BigInt(m.real_quote_reserves);
    }

    for (const e of batch.events) {
      if (e.event === 'CreateEvent') {
        const vq = BigInt(e.virtual_quote_reserves ?? e.virtual_sol_reserves ?? '0');
        const vt = BigInt(e.virtual_token_reserves ?? '0');
        const st = newMintState(e.mint);
        st.createdSlot = e.slot;
        st.createPrice = priceOf(vq, vt);
        st.lastPrice = st.createPrice;
        st.peakPrice = st.createPrice;
        mints.set(e.mint, st);
      } else if (e.event === 'TradeEvent') {
        let st = mints.get(e.mint);
        if (st === undefined) {
          st = newMintState(e.mint);
          mints.set(e.mint, st);
        }
        const vq = BigInt(e.virtual_quote_reserves ?? e.virtual_sol_reserves ?? '0');
        const vt = BigInt(e.virtual_token_reserves ?? '0');
        const p = priceOf(vq, vt);
        if (p > 0) {
          if (st.createPrice === 0) {
            st.createPrice = p;
            st.peakPrice = p;
          }
          st.lastPrice = p;
          if (st.entryPrice > 0 && p > st.peakPrice) st.peakPrice = p;
        }
        if (e.real_quote_reserves !== undefined) {
          st.realQuoteReserves = BigInt(e.real_quote_reserves);
        }
        st.trades += 1;
        if (st.trades === 10 && p > 0) st.priceAtTrade10 = p;
        const vol = BigInt(e.sol_amount ?? '0');
        if (e.is_buy === true) {
          st.buyVol += vol;
          if (e.user !== undefined) {
            if (st.buyers.size < 64) st.buyers.add(e.user);
            const prev = st.buyerVol.get(e.user) ?? 0n;
            const total = prev + vol;
            st.buyerVol.set(e.user, total);
            if (total > st.maxBuyerVol) st.maxBuyerVol = total;
          }
        } else {
          st.sellVol += vol;
        }
      } else {
        const st = mints.get(e.mint);
        if (st !== undefined) st.complete = true;
      }
    }

    // ---- exits first: take profit, stop loss, trailing drop, max hold ----
    const orders: Order[] = [];
    const mkId = (): string => `o${nextClient++}`;
    for (const [mint, pos] of positions) {
      if (pendingSellMints.has(mint)) continue;
      const st = mints.get(mint);
      if (st === undefined || st.entryPrice <= 0) continue;
      const price = st.lastPrice;
      if (price <= 0) continue;
      const ratio = price / st.entryPrice;
      const peakRatio = st.peakPrice / st.entryPrice;
      const age = batch.slot - st.entrySlot;
      const shouldExit =
        ratio >= TAKE_PROFIT ||
        ratio <= STOP_LOSS ||
        (peakRatio >= TRAIL_TRIGGER && ratio <= TRAIL_DROP * peakRatio) ||
        age >= MAX_HOLD_SLOTS;
      if (shouldExit) {
        const id = mkId();
        pendingSells.set(id, mint);
        pendingSellMints.add(mint);
        orders.push({
          side: 'sell',
          client_id: id,
          mint,
          token_amount: pos.tokens.toString(),
          max_slippage_bps: MAX_SLIPPAGE_BPS,
        });
      }
    }

    // ---- entries: scan watched mints in first-seen order, oldest signal first ----
    const openCount = positions.size + pendingBuyMints.size;
    let slotsLeft = MAX_OPEN_POSITIONS - openCount;
    let entriesThisBatch = 0;
    if (slotsLeft > 0) {
      // Cash free after the tx fees and quote already committed to pending orders.
      let freeCash = cash - txFee * BigInt(pendingBuys.size + pendingSells.size);
      for (const pb of pendingBuys.values()) freeCash -= pb.size;
      for (const st of mints.values()) {
        if (slotsLeft <= 0 || entriesThisBatch >= MAX_ENTRIES_PER_BATCH) break;
        if (orders.length >= MAX_ORDERS_PER_BATCH) break;
        if (st.entered || st.exited || st.complete) continue;
        if (st.createdSlot === null) continue;
        const age = batch.slot - st.createdSlot;
        if (age < ENTRY_MIN_AGE_SLOTS || age > ENTRY_MAX_AGE_SLOTS) continue;
        if (st.trades < ENTRY_MIN_TRADES) continue;
        if (st.buyers.size < ENTRY_MIN_BUYERS) continue;
        if (st.buyVol < ENTRY_MIN_BUY_VOL) continue;
        if (st.buyVol < 3n * st.sellVol) continue;
        if (st.maxBuyerVol * 2n > st.buyVol) continue; // one buyer must not dominate
        if (st.createPrice <= 0 || st.lastPrice < ENTRY_MIN_GAIN * st.createPrice) continue;
        if (st.priceAtTrade10 <= 0 || st.lastPrice < ENTRY_SECOND_LEG * st.priceAtTrade10) continue;
        if (st.realQuoteReserves < ENTRY_MIN_REAL_RESERVES) continue;
        // Reserve cap: buys on this mint in one reply may spend at most
        // 100 bps of its real SOL reserve.
        const cap =
          (st.realQuoteReserves * BigInt(hello.caps.max_order_bps_of_real_reserve)) / 10_000n;
        const size = BUY_LAMPORTS < cap ? BUY_LAMPORTS : cap;
        if (size < MIN_BUY_LAMPORTS) continue;
        if (freeCash < size + txFee) continue;
        const id = mkId();
        pendingBuys.set(id, { mint: st.mint, size });
        pendingBuyMints.add(st.mint);
        st.entered = true;
        st.entrySlot = batch.slot;
        // entryPrice stays 0 until the buy fill arrives with the true price.
        freeCash -= size + txFee;
        slotsLeft -= 1;
        entriesThisBatch += 1;
        orders.push({
          side: 'buy',
          client_id: id,
          mint: st.mint,
          quote_lamports: size.toString(),
          max_slippage_bps: MAX_SLIPPAGE_BPS,
        });
      }
    }

    sendReply(batch.seq, orders);
  }
}

main().catch((err: unknown) => {
  console.error(err instanceof Error ? err.stack ?? err.message : String(err));
  process.exit(1);
});
