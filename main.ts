// Deterministic pump.fun paper-replay bot (agent-fun/replay/v2).
// Idea: buy only young coins showing broad, buy-led momentum, in small
// fixed size, and leave quickly on take-profit, stop-loss, a trailing
// give-back, a stall, or a hard time stop. No randomness, no clock, no
// network: the same hello/batch stream always yields the same orders.
import { createInterface } from "node:readline";

type Order =
  | { side: "buy"; client_id: string; mint: string; quote_lamports: string; max_slippage_bps: number }
  | { side: "sell"; client_id: string; mint: string; token_amount: string; max_slippage_bps: number };

interface Coin {
  bornSlot: number;
  firstPrice: number;
  price: number;
  peakPrice: number;
  realSol: number;
  trades: number;
  buys: number;
  buySol: number;
  sellSol: number;
  buyers: Set<string>;
  lastTradeSlot: number;
  recent: Array<{ slot: number; price: number }>;
  done: boolean;
}

interface Held {
  entrySlot: number;
  peakRatio: number;
  selling: boolean;
}

const LAMPORTS = 1_000_000_000;
const BUY_LAMPORTS = 120_000_000; // 0.12 SOL per entry, capped by reserve
const MAX_OPEN = 5;
const MAX_AGE_SLOTS = 6_000; // ~40 minutes at 400ms slots
const MIN_TRADES = 20;
const MIN_BUYERS = 14;
const MIN_BUY_SHARE = 0.6;
const MIN_RUNUP = 1.2; // price vs first observed price
const MAX_RUNUP = 4.5;
const MIN_REAL_SOL = 10;
const MAX_REAL_SOL = 85;
const TAKE_PROFIT = 1.12;
const STOP_LOSS = 0.94;
const TRAIL_ARM = 1.07;
const TRAIL_GIVEBACK = 0.96;
const TIME_STOP_SLOTS = 700; // ~5 minutes
const STALL_SLOTS = 350;
const COOLDOWN_SLOTS = 2_000;

const coins = new Map<string, Coin>();
const held = new Map<string, Held>();
const cooldownUntil = new Map<string, number>();
const tradedMints = new Set<string>();
let orderCounter = 0;
let startSlot = -1;

function priceOf(virtualSol: string, virtualToken: string): number {
  const t = Number(virtualToken);
  if (!(t > 0)) return 0;
  return Number(virtualSol) / t;
}

function observeTrade(ev: any, slot: number): void {
  const mint = String(ev.mint);
  const price = priceOf(ev.virtual_sol_reserves, ev.virtual_token_reserves);
  let coin = coins.get(mint);
  if (!coin) {
    coin = {
      bornSlot: slot,
      firstPrice: price,
      price,
      peakPrice: price,
      realSol: 0,
      trades: 0,
      buys: 0,
      buySol: 0,
      sellSol: 0,
      buyers: new Set<string>(),
      lastTradeSlot: slot,
      recent: [],
      done: false,
    };
    coins.set(mint, coin);
  }
  if (price > 0) {
    coin.price = price;
    if (price > coin.peakPrice) coin.peakPrice = price;
    coin.recent.push({ slot, price });
    while (coin.recent.length > 40) coin.recent.shift();
  }
  coin.realSol = Number(ev.real_sol_reserves) / LAMPORTS;
  coin.trades += 1;
  const sol = Number(ev.sol_amount) / LAMPORTS;
  if (ev.is_buy) {
    coin.buys += 1;
    coin.buySol += sol;
    if (typeof ev.user === "string") coin.buyers.add(ev.user);
  } else {
    coin.sellSol += sol;
  }
  coin.lastTradeSlot = slot;
}

function observeCreate(ev: any, slot: number): void {
  const mint = String(ev.mint);
  if (coins.has(mint)) return;
  const price = priceOf(ev.virtual_sol_reserves, ev.virtual_token_reserves);
  coins.set(mint, {
    bornSlot: slot,
    firstPrice: price,
    price,
    peakPrice: price,
    realSol: 0,
    trades: 0,
    buys: 0,
    buySol: 0,
    sellSol: 0,
    buyers: new Set<string>(),
    lastTradeSlot: slot,
    recent: price > 0 ? [{ slot, price }] : [],
    done: false,
  });
}

function shortMomentum(coin: Coin, slot: number): number {
  // Price change over roughly the last 250 slots of observed trades.
  let base = 0;
  for (const point of coin.recent) {
    if (point.slot <= slot - 120) base = point.price;
  }
  if (!(base > 0) || !(coin.price > 0)) return 1;
  return coin.price / base;
}

function entryScore(coin: Coin, slot: number, relaxed: boolean): number {
  const age = slot - coin.bornSlot;
  if (coin.done || age < 0 || age > MAX_AGE_SLOTS) return -1;
  if (slot - coin.lastTradeSlot > 120) return -1;
  const minTrades = relaxed ? 6 : MIN_TRADES;
  const minBuyers = relaxed ? 4 : MIN_BUYERS;
  if (coin.trades < minTrades || coin.buyers.size < minBuyers) return -1;
  const total = coin.buySol + coin.sellSol;
  if (!(total > 0)) return -1;
  const buyShare = coin.buySol / total;
  if (buyShare < (relaxed ? 0.55 : MIN_BUY_SHARE)) return -1;
  if (!(coin.firstPrice > 0) || !(coin.price > 0)) return -1;
  const runup = coin.price / coin.firstPrice;
  if (runup < (relaxed ? 1.05 : MIN_RUNUP) || runup > MAX_RUNUP) return -1;
  if (coin.realSol < (relaxed ? 6 : MIN_REAL_SOL) || coin.realSol > MAX_REAL_SOL) return -1;
  // Do not chase a coin already well off its peak.
  if (coin.price < coin.peakPrice * 0.9) return -1;
  const momentum = shortMomentum(coin, slot);
  if (momentum < (relaxed ? 0.98 : 1.02)) return -1;
  return (
    buyShare * 2 +
    Math.min(coin.buyers.size, 30) / 30 +
    Math.min(momentum - 1, 0.6) +
    Math.min(total, 30) / 60 -
    age / MAX_AGE_SLOTS / 4
  );
}

function handleBatch(msg: any): Order[] {
  const slot = Number(msg.slot) || 0;
  if (startSlot < 0) startSlot = slot;
  const orders: Order[] = [];

  for (const ev of msg.events ?? []) {
    if (ev.event === "TradeEvent") observeTrade(ev, Number(ev.slot) || slot);
    else if (ev.event === "CreateEvent") observeCreate(ev, Number(ev.slot) || slot);
    else if (ev.event === "CompleteEvent") {
      const coin = coins.get(String(ev.mint));
      if (coin) coin.done = true;
    }
  }
  for (const mark of msg.marks ?? []) {
    const coin = coins.get(String(mark.mint));
    if (!coin) continue;
    const price = priceOf(mark.virtual_quote_reserves, mark.virtual_token_reserves);
    if (price > 0) {
      coin.price = price;
      if (price > coin.peakPrice) coin.peakPrice = price;
    }
    coin.realSol = Number(mark.real_quote_reserves) / LAMPORTS;
  }
  for (const fill of msg.fills ?? []) {
    if (fill.status !== "filled") {
      const state = held.get(String(fill.mint));
      if (state && fill.side === "sell") state.selling = false;
      continue;
    }
    if (fill.side === "buy") {
      held.set(String(fill.mint), { entrySlot: slot, peakRatio: 1, selling: false });
      tradedMints.add(String(fill.mint));
    } else if (fill.side === "sell") {
      held.delete(String(fill.mint));
      cooldownUntil.set(String(fill.mint), slot + COOLDOWN_SLOTS);
    }
  }

  const positions: any[] = msg.account?.positions ?? [];
  const openMints = new Set<string>();
  for (const pos of positions) {
    const mint = String(pos.mint);
    openMints.add(mint);
    if (!held.has(mint)) held.set(mint, { entrySlot: slot, peakRatio: 1, selling: false });
  }
  for (const mint of [...held.keys()]) {
    if (!openMints.has(mint)) held.delete(mint);
  }

  // Exits first: they free slots and cap the downside of a fast rug.
  for (const pos of positions) {
    if (orders.length >= 16) break;
    const mint = String(pos.mint);
    const state = held.get(mint);
    const coin = coins.get(mint);
    if (!state || state.selling || !coin || !(coin.price > 0)) continue;
    const cost = Number(pos.cost_lamports);
    const value = Number(pos.token_amount) * coin.price;
    if (!(cost > 0)) continue;
    const ratio = value / cost;
    if (ratio > state.peakRatio) state.peakRatio = ratio;
    const age = slot - state.entrySlot;
    const exit =
      ratio >= TAKE_PROFIT ||
      ratio <= STOP_LOSS ||
      (state.peakRatio >= TRAIL_ARM && ratio <= state.peakRatio * TRAIL_GIVEBACK) ||
      age >= TIME_STOP_SLOTS ||
      slot - coin.lastTradeSlot >= STALL_SLOTS ||
      coin.done;
    if (exit) {
      state.selling = true;
      orderCounter += 1;
      orders.push({
        side: "sell",
        client_id: `s${orderCounter}`,
        mint,
        token_amount: String(pos.token_amount),
        max_slippage_bps: 1500,
      });
    }
  }

  // Entries: rank every eligible young coin, take the best few.
  const cash = Number(msg.account?.cash_lamports ?? 0);
  const elapsed = slot - startSlot;
  // The scored window is 6 hours: if the strict filter is pacing below
  // the 20-coin guardrail, loosen it rather than miss the gate entirely.
  const relaxed = elapsed > 27_000 && tradedMints.size < 20;
  const room = MAX_OPEN - positions.length;
  if (room > 0 && cash > BUY_LAMPORTS * 2) {
    const candidates: Array<{ mint: string; score: number; coin: Coin }> = [];
    for (const [mint, coin] of coins) {
      if (openMints.has(mint)) continue;
      if ((cooldownUntil.get(mint) ?? 0) > slot) continue;
      const score = entryScore(coin, slot, relaxed);
      if (score >= 0) candidates.push({ mint, score, coin });
    }
    candidates.sort((a, b) => b.score - a.score || (a.mint < b.mint ? -1 : 1));
    for (const cand of candidates.slice(0, room)) {
      if (orders.length >= 16) break;
      // Respect the 1%-of-real-reserve order cap with headroom.
      const cap = Math.floor(cand.coin.realSol * LAMPORTS * 0.009);
      const size = Math.min(BUY_LAMPORTS, cap);
      if (size < 20_000_000) continue; // keep round trips above the 0.01 SOL bar
      orderCounter += 1;
      orders.push({
        side: "buy",
        client_id: `b${orderCounter}`,
        mint: cand.mint,
        quote_lamports: String(size),
        max_slippage_bps: 800,
      });
      openMints.add(cand.mint);
    }
  }

  // Bound memory on a long window: forget old, unheld, quiet coins.
  if (coins.size > 4000) {
    for (const [mint, coin] of coins) {
      if (!openMints.has(mint) && slot - coin.lastTradeSlot > 6000) coins.delete(mint);
    }
  }
  return orders;
}

const rl = createInterface({ input: process.stdin, crlfDelay: Infinity });
rl.on("line", (line) => {
  const trimmed = line.trim();
  if (!trimmed) return;
  let msg: any;
  try {
    msg = JSON.parse(trimmed);
  } catch {
    return;
  }
  if (msg.type === "batch") {
    const orders = handleBatch(msg);
    process.stdout.write(JSON.stringify({ type: "reply", seq: msg.seq, orders }) + "\n");
  }
  // hello needs no reply; done ends the stream.
});
