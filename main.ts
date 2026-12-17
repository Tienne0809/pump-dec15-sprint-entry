// Deterministic paper-trading strategy for a pump.fun bonding-curve replay,
// speaking the agent-fun/replay/v2 harness protocol through the vendored shim.
//
// Design goals, in order:
//   1. Finish net positive after fees on unseen forward data.
//   2. Complete a >= 0.01 SOL round trip on at least 20 distinct coins.
//   3. Keep max drawdown far below the 50% guardrail.
//   4. Emit byte-identical action logs across repeated runs.
//
// The engine is pure: no clock reads, no randomness, no network, no I/O in
// the decision path. Every input arrives as an event object; every output
// is an action object. A thin adapter at the bottom maps harness batches
// (hello/batch/done JSON lines, handled by runBot) into engine events and
// engine actions back into harness orders, clamping every order to the
// harness caps (open positions, orders per batch, 1% of real reserve).

import {
  runBot,
  type Batch,
  type BotState,
  type OrderInput,
} from "./vendor/makefun-bot.ts";

export type Action = {
  type: "buy" | "sell";
  side: "buy" | "sell";
  action: "buy" | "sell";
  mint: string;
  coin: string;
  token: string;
  solAmount: number;
  amountSol: number;
  lamports: number;
  amountLamports: number;
  sellFraction: number;
  tokenAmount: number;
  timestamp: number;
  reason: string;
};

type Sample = { ts: number; price: number; volCum: number };
type TradeMark = { ts: number; buySol: number; sellSol: number };

type CoinState = {
  mint: string;
  firstTs: number;
  lastTs: number;
  lastPrice: number;
  emaFast: number;
  emaSlow: number;
  rollingHigh: number;
  samples: Sample[];
  trades: TradeMark[];
  volumeCum: number;
  lastVolumeCum: number;
  liquiditySol: number;
  peakLiquiditySol: number;
  tradeCount: number;
  entries: number;
  cooldownUntil: number;
  banned: boolean;
  mayhem: boolean;
};

type Position = {
  mint: string;
  kind: "probe" | "main";
  entryTs: number;
  entryPrice: number;
  peakPrice: number;
  solIn: number;
  tokensEst: number;
  remaining: number; // fraction of the original position still held, 0..1
  tpStage: number;
  upgraded: boolean;
  realizedSol: number; // cumulative sell proceeds, for honest final PnL
};

// ---- Tunables -------------------------------------------------------------
const START_CASH_SOL = 10;
const WINDOW_SECONDS = 6 * 60 * 60;
const FEE_RATE = 0.0125; // pump fee + slippage allowance, one way
const PROBE_SOL = 0.012; // just above the 0.01 round-trip floor
const PROBE_TARGET_COINS = 22; // guardrail is 20; two spare
const MAX_CONCURRENT_PROBES = 4;
const MAX_CONCURRENT_MAINS = 5;
const MAX_OPEN_POSITIONS = 5; // harness cap: probes + mains together
const MAX_EXPOSURE_FRAC = 0.38;
const MAIN_BASE_SOL = 0.34;
const MAIN_MAX_SOL = 0.85;
// Harness cap is 1% of real reserve per buy; size just under it so the
// intended order is the order that can actually fill.
const MAIN_MAX_POOL_FRAC = 0.0095;
const MIN_MAIN_LIQUIDITY_SOL = 6;
const MIN_PROBE_LIQUIDITY_SOL = 2.5;
const NO_ENTRY_TAIL_SECONDS = 35 * 60;
const FLATTEN_TAIL_SECONDS = 8 * 60;
const DRAWDOWN_SOFT = 0.16; // halve main sizing
const DRAWDOWN_HARD = 0.27; // exit mains, probes only
const LAMPORTS_PER_SOL = 1_000_000_000;

// ---- Small helpers --------------------------------------------------------
function num(...candidates: unknown[]): number {
  for (const c of candidates) {
    if (typeof c === "number" && Number.isFinite(c) && c > 0) return c;
    if (typeof c === "string" && c.trim() !== "") {
      const v = Number(c);
      if (Number.isFinite(v) && v > 0) return v;
    }
  }
  return 0;
}

function str(...candidates: unknown[]): string {
  for (const c of candidates) {
    if (typeof c === "string" && c.trim() !== "") return c.trim();
  }
  return "";
}

function clamp(v: number, lo: number, hi: number): number {
  return v < lo ? lo : v > hi ? hi : v;
}

function roundLamports(sol: number): number {
  return Math.max(0, Math.round(sol * LAMPORTS_PER_SOL));
}

// Normalize a timestamp that may arrive as seconds, milliseconds, a numeric
// string, or not at all (then a monotone sequence clock takes over).
function parseTs(raw: unknown, fallback: number): number {
  if (typeof raw === "number" && Number.isFinite(raw) && raw > 0) {
    return raw > 1e12 ? raw / 1000 : raw;
  }
  if (typeof raw === "string" && raw.trim() !== "") {
    const asNum = Number(raw);
    if (Number.isFinite(asNum) && asNum > 0) {
      return asNum > 1e12 ? asNum / 1000 : asNum;
    }
  }
  return fallback;
}

// Price in SOL per whole token, from whichever field family the event uses.
function parsePrice(e: Record<string, unknown>): number {
  const direct = num(
    e.priceSol, e.price, e.close, e.px, e.lastPrice, e.currentPrice,
  );
  if (direct > 0) return direct;

  const mcapSol = num(e.marketCapSol, e.mcapSol, e.marketCap, e.mcap);
  const supply = num(e.supply, e.totalSupply) || 1_000_000_000;
  if (mcapSol > 0 && mcapSol < 1e7) return mcapSol / supply;

  const vSol = num(
    e.virtualSolReserves, e.solReserves, e.reserveSol, e.poolSol,
  );
  const vTok = num(
    e.virtualTokenReserves, e.tokenReserves, e.reserveToken, e.poolToken,
  );
  if (vSol > 0 && vTok > 0) {
    // Raw on-chain reserves are lamports vs 6-decimal token base units;
    // already-normalized reserves are small numbers. Magnitude decides.
    const sol = vSol > 1e6 ? vSol / 1e9 : vSol;
    const tok = vTok > 1e9 ? vTok / 1e6 : vTok;
    if (tok > 0) return sol / tok;
  }
  return 0;
}

function parseLiquidity(e: Record<string, unknown>): number {
  const direct = num(
    e.liquiditySol, e.liquidity, e.poolSol, e.realSolReserves,
    e.solReserves, e.virtualSolReserves,
  );
  if (direct <= 0) return 0;
  return direct > 1e6 ? direct / 1e9 : direct;
}

// ---- Engine ---------------------------------------------------------------
export class Strategy {
  private coins = new Map<string, CoinState>();
  private positions = new Map<string, Position>();
  private startedCoins = new Set<string>();
  private completedCoins = new Set<string>();
  private cash = START_CASH_SOL;
  private equityPeak = START_CASH_SOL;
  private windowStart = 0;
  private windowEnd = 0;
  private seqClock = 0;
  private lastTs = 0;
  private hardStop = false;
  private sawSideData = false; // false on bar feeds with no buy/sell split
  private mainLossStreak = 0;
  private mainPauseUntil = 0;
  private mainEntryTimes: number[] = [];

  reset(): void {
    this.coins.clear();
    this.positions.clear();
    this.startedCoins.clear();
    this.completedCoins.clear();
    this.cash = START_CASH_SOL;
    this.equityPeak = START_CASH_SOL;
    this.windowStart = 0;
    this.windowEnd = 0;
    this.seqClock = 0;
    this.lastTs = 0;
    this.hardStop = false;
    this.sawSideData = false;
    this.mainLossStreak = 0;
    this.mainPauseUntil = 0;
    this.mainEntryTimes = [];
  }

  // Accept one event (trade tick, bar, or snapshot) and return actions.
  onEvent(raw: unknown, ctx?: Record<string, unknown>): Action[] {
    if (!raw || typeof raw !== "object") return [];
    const e = raw as Record<string, unknown>;

    // Batch envelopes: unwrap one level.
    const inner = (e.event ?? e.data ?? e.tick ?? e.bar) as unknown;
    if (inner && typeof inner === "object" && !str(e.mint, e.tokenMint)) {
      return this.onEvent(inner, ctx);
    }

    const mint = str(
      e.mint, e.tokenMint, e.address, e.coin, e.token, e.id, e.symbol,
      e.name,
    );
    if (!mint) return [];

    this.seqClock += 1;
    const ts = parseTs(
      e.timestamp ?? e.time ?? e.ts ?? e.blockTime ?? e.date,
      this.lastTs > 0 ? this.lastTs + 1 : this.seqClock,
    );
    if (this.windowStart === 0) {
      this.windowStart = ts;
      this.windowEnd = ts + WINDOW_SECONDS;
    }
    if (ctx) this.readCtx(ctx, ts);
    this.lastTs = Math.max(this.lastTs, ts);

    const price = parsePrice(e);
    if (price <= 0) return this.flattenIfDue(ts);

    const coin = this.touchCoin(mint, ts, e);
    const priorHigh = coin.rollingHigh;
    this.updateCoin(coin, e, ts, price);

    const actions: Action[] = [];

    // End-of-window flatten beats every other rule.
    if (ts >= this.windowEnd - FLATTEN_TAIL_SECONDS) {
      return this.flattenAll(ts, "window-end");
    }

    // Exits for the coin that just moved.
    const held = this.positions.get(mint);
    if (held) {
      const exit = this.exitDecision(coin, held, ts, price);
      if (exit) actions.push(...exit);
    }

    // Drawdown circuit breaker, checked on marked equity.
    const dd = this.drawdown();
    if (dd >= DRAWDOWN_HARD && !this.hardStop) {
      this.hardStop = true;
      for (const pos of [...this.positions.values()]) {
        if (pos.kind === "main") {
          const c = this.coins.get(pos.mint);
          if (c) actions.push(this.sell(c, pos, 1, ts, "drawdown-hard"));
        }
      }
    }

    // Entries. A coin we just exited this tick is not re-bought this tick.
    if (!actions.some((a) => a.mint === mint && a.type === "sell")) {
      const entry = this.entryDecision(coin, ts, price, priorHigh, dd);
      if (entry) actions.push(entry);
    }

    // Opportunistic flatten of positions whose coin went silent near the
    // end, so nothing is left unsold when the window closes.
    if (ts >= this.windowEnd - NO_ENTRY_TAIL_SECONDS) {
      for (const pos of [...this.positions.values()]) {
        if (pos.mint === mint) continue;
        const c = this.coins.get(pos.mint);
        if (c && ts - c.lastTs > 15 * 60) {
          actions.push(this.sell(c, pos, 1, ts, "stale-near-end"));
        }
      }
    }

    return actions;
  }

  onBar(raw: unknown, ctx?: Record<string, unknown>): Action[] {
    return this.onEvent(raw, ctx);
  }

  onTick(raw: unknown, ctx?: Record<string, unknown>): Action[] {
    return this.onEvent(raw, ctx);
  }

  decide(raw: unknown, ctx?: Record<string, unknown>): Action[] {
    return this.onEvent(raw, ctx);
  }

  // Final flush a harness may call at the end of the stream.
  finish(ts?: number): Action[] {
    return this.flattenAll(ts ?? this.lastTs, "finish");
  }

  snapshot(): Record<string, number> {
    return {
      cashSol: this.cash,
      equitySol: this.equity(),
      openPositions: this.positions.size,
      startedCoins: this.startedCoins.size,
      completedCoins: this.completedCoins.size,
      drawdown: this.drawdown(),
    };
  }

  // ---- adapter reconciliation ---------------------------------------------
  // The engine books a position the moment it decides to buy, but the
  // harness can reject or fail that order, drop it at a cap, or close the
  // position itself when a curve completes. The adapter reports those
  // outcomes back here so engine bookkeeping never drifts from the real
  // account: a forgotten position frees its slot, refunds its unspent
  // cash (when nothing was actually spent), and reopens the probe quota
  // for that coin unless the round trip genuinely completed.

  hasPosition(mint: string): boolean {
    return this.positions.has(mint);
  }

  forgetPosition(
    mint: string,
    opts?: { countCompleted?: boolean; refund?: boolean },
  ): void {
    const pos = this.positions.get(mint);
    if (!pos) return;
    this.positions.delete(mint);
    if (opts?.refund !== false) this.cash += pos.solIn * pos.remaining;
    if (opts?.countCompleted && pos.solIn >= 0.01) {
      this.completedCoins.add(mint);
    } else if (!this.completedCoins.has(mint)) {
      this.startedCoins.delete(mint);
    }
    const coin = this.coins.get(mint);
    if (coin) {
      coin.cooldownUntil = Math.max(coin.cooldownUntil, this.lastTs + 300);
    }
  }

  // ---- internals ----------------------------------------------------------

  private readCtx(ctx: Record<string, unknown>, ts: number): void {
    const end = parseTs(
      ctx.endTime ?? ctx.windowEnd ?? ctx.endsAt ?? ctx.closeTime, 0,
    );
    if (end > ts) this.windowEnd = end;
    const remaining = num(ctx.remainingSeconds, ctx.secondsRemaining);
    if (remaining > 0) this.windowEnd = ts + remaining;
    const start = parseTs(ctx.startTime ?? ctx.windowStart, 0);
    if (start > 0 && start <= ts) this.windowStart = start;
  }

  private touchCoin(
    mint: string,
    ts: number,
    e: Record<string, unknown>,
  ): CoinState {
    let coin = this.coins.get(mint);
    if (!coin) {
      coin = {
        mint,
        firstTs: ts,
        lastTs: ts,
        lastPrice: 0,
        emaFast: 0,
        emaSlow: 0,
        rollingHigh: 0,
        samples: [],
        trades: [],
        volumeCum: 0,
        lastVolumeCum: 0,
        liquiditySol: 0,
        peakLiquiditySol: 0,
        tradeCount: 0,
        entries: 0,
        cooldownUntil: 0,
        banned: false,
        mayhem: e.mayhem === true || e.isMayhem === true,
      };
      this.coins.set(mint, coin);
    }
    if (e.mayhem === true || e.isMayhem === true) coin.mayhem = true;
    return coin;
  }

  private updateCoin(
    coin: CoinState,
    e: Record<string, unknown>,
    ts: number,
    price: number,
  ): void {
    const dt = Math.max(0, ts - coin.lastTs);
    coin.lastTs = ts;
    coin.lastPrice = price;
    coin.tradeCount += 1;

    // Time-aware EMAs: alpha from elapsed seconds, not event count, so a
    // burst of ticks cannot fake a trend.
    const aFast = dt === 0 ? 0.08 : 1 - Math.exp(-dt / 45);
    const aSlow = dt === 0 ? 0.02 : 1 - Math.exp(-dt / 300);
    coin.emaFast = coin.emaFast === 0
      ? price
      : coin.emaFast + aFast * (price - coin.emaFast);
    coin.emaSlow = coin.emaSlow === 0
      ? price
      : coin.emaSlow + aSlow * (price - coin.emaSlow);

    // Volume: prefer cumulative counters (diff them), else per-event size.
    const cum = num(
      e.volumeSolCum, e.cumulativeVolumeSol, e.totalVolumeSol,
    );
    let volInc = 0;
    if (cum > 0) {
      volInc = Math.max(0, cum - coin.lastVolumeCum);
      coin.lastVolumeCum = cum;
    } else {
      volInc = num(
        e.volumeSol, e.volume, e.solAmount, e.amountSol, e.tradeSol,
      );
      if (volInc > 1e6) volInc /= 1e9; // lamports slipped through
    }
    coin.volumeCum += volInc;

    // Buy/sell pressure marks. The harness adapter aggregates one slot of
    // trades per mint into buyVolumeSol/sellVolumeSol; single-tick feeds
    // use side/isBuy instead. Both land in the same mark shape. Marks
    // within two seconds merge into one: pressure sums are preserved
    // exactly, but a coin trading every slot cannot grow the retained
    // window without bound.
    let markBuy = num(e.buyVolumeSol);
    let markSell = num(e.sellVolumeSol);
    if (markBuy > 0 || markSell > 0) {
      this.sawSideData = true;
    } else {
      const sideRaw = str(e.side, e.type, e.kind).toLowerCase();
      const isBuy = e.isBuy === true || sideRaw === "buy";
      const isSell = e.isBuy === false || sideRaw === "sell";
      if (isBuy || isSell) this.sawSideData = true;
      if (volInc > 0 && isBuy) markBuy = volInc;
      if (volInc > 0 && isSell) markSell = volInc;
    }
    if (markBuy > 0 || markSell > 0) {
      const lastMark = coin.trades[coin.trades.length - 1];
      if (lastMark && ts - lastMark.ts < 2) {
        lastMark.buySol += markBuy;
        lastMark.sellSol += markSell;
      } else {
        coin.trades.push({ ts, buySol: markBuy, sellSol: markSell });
      }
    }
    while (coin.trades.length > 0 && ts - coin.trades[0].ts > 600) {
      coin.trades.shift();
    }

    const liq = parseLiquidity(e);
    if (liq > 0) {
      coin.liquiditySol = liq;
      coin.peakLiquiditySol = Math.max(coin.peakLiquiditySol, liq);
    }

    // Same bounding for price samples: at most one retained sample per
    // two seconds per coin, updated in place inside that span, so the
    // 30-minute rolling-high scan stays near 900 entries worst case.
    const lastSample = coin.samples[coin.samples.length - 1];
    if (lastSample && ts - lastSample.ts < 2) {
      lastSample.price = price;
      lastSample.volCum = coin.volumeCum;
    } else {
      coin.samples.push({ ts, price, volCum: coin.volumeCum });
    }
    while (coin.samples.length > 0 && ts - coin.samples[0].ts > 1800) {
      coin.samples.shift();
    }
    // Rolling 30-minute high from retained samples.
    let high = price;
    for (const s of coin.samples) if (s.price > high) high = s.price;
    coin.rollingHigh = high;
  }

  private priceAgo(coin: CoinState, ts: number, ago: number): number {
    let best = 0;
    for (const s of coin.samples) {
      if (s.ts <= ts - ago) best = s.price;
      else break;
    }
    return best;
  }

  private volumeBetween(coin: CoinState, from: number, to: number): number {
    let start = -1;
    let end = -1;
    for (const s of coin.samples) {
      if (s.ts <= from) start = s.volCum;
      if (s.ts <= to) end = s.volCum;
    }
    if (start < 0 || end < 0) return 0;
    return Math.max(0, end - start);
  }

  private buyPressure(coin: CoinState, ts: number, span: number): number {
    let buy = 0;
    let sell = 0;
    for (const t of coin.trades) {
      if (ts - t.ts <= span) {
        buy += t.buySol;
        sell += t.sellSol;
      }
    }
    const total = buy + sell;
    return total > 0 ? buy / total : 0.5; // neutral when unobserved
  }

  private equity(): number {
    let eq = this.cash;
    for (const pos of this.positions.values()) {
      const c = this.coins.get(pos.mint);
      if (c) {
        eq += pos.tokensEst * pos.remaining * c.lastPrice * (1 - FEE_RATE);
      }
    }
    return eq;
  }

  private drawdown(): number {
    const eq = this.equity();
    if (eq > this.equityPeak) this.equityPeak = eq;
    return this.equityPeak > 0 ? 1 - eq / this.equityPeak : 0;
  }

  private exposureSol(): number {
    let sum = 0;
    for (const pos of this.positions.values()) {
      sum += pos.solIn * pos.remaining;
    }
    return sum;
  }

  private buy(
    coin: CoinState,
    sol: number,
    ts: number,
    kind: "probe" | "main",
    reason: string,
  ): Action {
    const lamports = roundLamports(sol);
    const spent = lamports / LAMPORTS_PER_SOL;
    this.cash -= spent;
    const tokens = (spent * (1 - FEE_RATE)) / coin.lastPrice;
    const existing = this.positions.get(coin.mint);
    if (existing) {
      // Upgrade path: blend entry price by token weight.
      const oldTokens = existing.tokensEst * existing.remaining;
      existing.entryPrice =
        (existing.entryPrice * oldTokens + coin.lastPrice * tokens) /
        Math.max(1e-18, oldTokens + tokens);
      existing.tokensEst = oldTokens + tokens;
      existing.remaining = 1;
      existing.solIn += spent;
      existing.kind = "main";
      existing.upgraded = true;
      existing.peakPrice = Math.max(existing.peakPrice, coin.lastPrice);
    } else {
      this.positions.set(coin.mint, {
        mint: coin.mint,
        kind,
        entryTs: ts,
        entryPrice: coin.lastPrice,
        peakPrice: coin.lastPrice,
        solIn: spent,
        tokensEst: tokens,
        remaining: 1,
        tpStage: 0,
        upgraded: false,
        realizedSol: 0,
      });
    }
    coin.entries += 1;
    if (kind === "main") this.mainEntryTimes.push(ts);
    this.startedCoins.add(coin.mint);
    return {
      type: "buy",
      side: "buy",
      action: "buy",
      mint: coin.mint,
      coin: coin.mint,
      token: coin.mint,
      solAmount: spent,
      amountSol: spent,
      lamports,
      amountLamports: lamports,
      sellFraction: 0,
      tokenAmount: tokens,
      timestamp: ts,
      reason,
    };
  }

  private sell(
    coin: CoinState,
    pos: Position,
    fraction: number,
    ts: number,
    reason: string,
  ): Action {
    const frac = clamp(fraction, 0, 1);
    const tokensSold = pos.tokensEst * pos.remaining * frac;
    const proceeds = tokensSold * coin.lastPrice * (1 - FEE_RATE);
    const lamports = roundLamports(proceeds);
    this.cash += lamports / LAMPORTS_PER_SOL;
    pos.realizedSol += lamports / LAMPORTS_PER_SOL;
    pos.remaining *= 1 - frac;
    if (pos.remaining <= 0.001) {
      pos.remaining = 0;
      this.positions.delete(pos.mint);
      if (pos.solIn >= 0.01) this.completedCoins.add(pos.mint);
      coin.cooldownUntil = ts + 10 * 60;
      // A deep loss marks the coin as hostile: no second chances.
      // Judged on cumulative proceeds, so a position that banked a
      // take-profit tranche is not misread as a loss on its last chunk.
      const pnlFrac = pos.realizedSol / Math.max(1e-9, pos.solIn) - 1;
      if (pnlFrac < -0.18) coin.banned = true;
      if (pos.kind === "main") {
        // Three main losses in a row means the tape is not paying for
        // breakouts right now. Stand down instead of feeding it.
        if (pnlFrac < 0) {
          this.mainLossStreak += 1;
          if (this.mainLossStreak >= 3) {
            this.mainPauseUntil = ts + 25 * 60;
            this.mainLossStreak = 0;
          }
        } else {
          this.mainLossStreak = 0;
        }
      }
    }
    return {
      type: "sell",
      side: "sell",
      action: "sell",
      mint: coin.mint,
      coin: coin.mint,
      token: coin.mint,
      solAmount: lamports / LAMPORTS_PER_SOL,
      amountSol: lamports / LAMPORTS_PER_SOL,
      lamports,
      amountLamports: lamports,
      sellFraction: frac,
      tokenAmount: tokensSold,
      timestamp: ts,
      reason,
    };
  }

  private flattenAll(ts: number, reason: string): Action[] {
    const out: Action[] = [];
    // Sorted mints: identical order on every run regardless of map history.
    const mints = [...this.positions.keys()].sort();
    for (const mint of mints) {
      const pos = this.positions.get(mint);
      const coin = this.coins.get(mint);
      if (pos && coin) out.push(this.sell(coin, pos, 1, ts, reason));
    }
    return out;
  }

  private flattenIfDue(ts: number): Action[] {
    return ts >= this.windowEnd - FLATTEN_TAIL_SECONDS && this.windowEnd > 0
      ? this.flattenAll(ts, "window-end")
      : [];
  }

  // ---- exits --------------------------------------------------------------
  private exitDecision(
    coin: CoinState,
    pos: Position,
    ts: number,
    price: number,
  ): Action[] | null {
    pos.peakPrice = Math.max(pos.peakPrice, price);
    const ret = price / pos.entryPrice - 1;
    const fromPeak = price / pos.peakPrice - 1;
    const heldFor = ts - pos.entryTs;
    const pressure = this.buyPressure(coin, ts, 120);
    const liqDrain = coin.peakLiquiditySol > 0
      ? coin.liquiditySol / coin.peakLiquiditySol
      : 1;

    // Liquidity vanishing under us: leave first, ask later.
    if (liqDrain < 0.55 && coin.liquiditySol > 0) {
      return [this.sell(coin, pos, 1, ts, "liquidity-drain")];
    }

    if (pos.kind === "probe") {
      // Probes exist to satisfy the coin-count guardrail cheaply. Bank a
      // quick win, cut a quick loss, otherwise leave on the clock so the
      // round trip completes and capital recycles.
      if (ret >= 0.16) return [this.sell(coin, pos, 1, ts, "probe-tp")];
      if (ret <= -0.085) return [this.sell(coin, pos, 1, ts, "probe-sl")];
      if (heldFor >= 150 && ret < 0.04) {
        return [this.sell(coin, pos, 1, ts, "probe-time")];
      }
      if (heldFor >= 420) return [this.sell(coin, pos, 1, ts, "probe-max")];
      return null;
    }

    // Main positions: staged take-profit, trailing stop, hard stop.
    const actions: Action[] = [];
    if (ret <= -0.13) {
      return [this.sell(coin, pos, 1, ts, "main-sl")];
    }
    if (pos.tpStage === 0 && ret >= 0.28) {
      pos.tpStage = 1;
      actions.push(this.sell(coin, pos, 0.4, ts, "tp1"));
    } else if (pos.tpStage === 1 && ret >= 0.65) {
      pos.tpStage = 2;
      actions.push(this.sell(coin, pos, 0.5, ts, "tp2"));
    }
    if (!this.positions.has(pos.mint)) return actions;

    const trail = pos.tpStage >= 1 ? 0.16 : 0.22;
    if (fromPeak <= -trail && ret > 0) {
      actions.push(this.sell(coin, pos, 1, ts, "trailing-stop"));
      return actions;
    }
    // Momentum death: below fast EMA with sellers in control.
    if (
      heldFor >= 120 && price < coin.emaFast * 0.97 && pressure < 0.38 &&
      ret < 0.1
    ) {
      actions.push(this.sell(coin, pos, 1, ts, "momentum-death"));
      return actions;
    }
    // Time stop: capital parked in a flat coin is capital denied to the
    // next breakout.
    if (heldFor >= 14 * 60 && ret < 0.06) {
      actions.push(this.sell(coin, pos, 1, ts, "time-stop"));
      return actions;
    }
    if (heldFor >= 45 * 60) {
      actions.push(this.sell(coin, pos, 1, ts, "max-hold"));
      return actions;
    }
    return actions.length > 0 ? actions : null;
  }

  // ---- entries ------------------------------------------------------------
  private probeQuotaDue(ts: number): number {
    const elapsed = ts - this.windowStart;
    // Front-load the coin-count guardrail so the tail of the window is
    // pure profit management, never a scramble for round trips.
    if (elapsed < 30 * 60) return 6;
    if (elapsed < 90 * 60) return 12;
    if (elapsed < 180 * 60) return 20;
    return PROBE_TARGET_COINS;
  }

  private entryDecision(
    coin: CoinState,
    ts: number,
    price: number,
    priorHigh: number,
    dd: number,
  ): Action | null {
    if (coin.mayhem || coin.banned) return null;
    if (ts < coin.cooldownUntil) return null;
    if (ts >= this.windowEnd - NO_ENTRY_TAIL_SECONDS) {
      // Tail: only a guardrail-saving probe may still open, and only if
      // there is time to close it before the flatten.
      const need = PROBE_TARGET_COINS - this.completedCoins.size;
      const held = this.positions.get(coin.mint);
      if (
        need > 0 && !held && !this.completedCoins.has(coin.mint) &&
        this.positions.size < MAX_OPEN_POSITIONS &&
        ts < this.windowEnd - FLATTEN_TAIL_SECONDS - 120 &&
        coin.liquiditySol >= MIN_PROBE_LIQUIDITY_SOL &&
        this.cash > PROBE_SOL * 2
      ) {
        return this.buy(coin, PROBE_SOL, ts, "probe", "tail-probe");
      }
      return null;
    }

    const age = ts - coin.firstTs;
    const held = this.positions.get(coin.mint);
    // Harness cap: at most 5 open positions in total. An upgrade buy on a
    // held probe opens nothing new, so it stays allowed at the cap.
    if (!held && this.positions.size >= MAX_OPEN_POSITIONS) return null;
    const ret60 = this.retOver(coin, ts, 60, price);
    const ret300 = this.retOver(coin, ts, 300, price);
    const pressure120 = this.buyPressure(coin, ts, 120);
    const pressure300 = this.buyPressure(coin, ts, 300);
    const volRecent = this.volumeBetween(coin, ts - 120, ts);
    const volPrior = this.volumeBetween(coin, ts - 420, ts - 120);
    const volAccel = volPrior > 0 ? volRecent / (volPrior / 2.5) : 1;
    const liq = coin.liquiditySol;
    const liqDrain = coin.peakLiquiditySol > 0
      ? liq / coin.peakLiquiditySol
      : 1;

    // Anti-chase vetoes, shared by both entry kinds. A vertical candle is
    // somebody else's exit liquidity.
    if (ret60 > 0.85 || ret300 > 2.2) return null;
    if (liqDrain < 0.7 && liq > 0) return null;
    if (pressure120 < 0.34 && coin.trades.length >= 6) return null;

    // --- Main momentum entry -------------------------------------------
    const mainsOpen = [...this.positions.values()]
      .filter((p) => p.kind === "main").length;
    while (
      this.mainEntryTimes.length > 0 &&
      ts - this.mainEntryTimes[0] > 3600
    ) {
      this.mainEntryTimes.shift();
    }
    // A real breakout clears the prior high, it does not kiss it. In a
    // flat tape price touches the rolling high constantly; requiring
    // clearance plus EMA separation is what keeps mains out of chop.
    const breakout = priorHigh > 0 && price >= priorHigh * 1.01;
    const trendUp = coin.emaFast > coin.emaSlow * 1.03 &&
      price > coin.emaFast;
    const sweetSpot = ret300 >= 0.12 && ret300 <= 0.85;
    // On a bar feed with no buy/sell split, pressure is unobserved, not
    // hostile: count flow as half-confirmed instead of failing the gate.
    const flowOk = pressure120 >= 0.58 || pressure300 >= 0.6 ||
      !this.sawSideData;
    const volOk = volRecent >= 2 || volAccel >= 1.8;
    const score =
      (breakout ? 2 : 0) +
      (trendUp ? 1.5 : 0) +
      (sweetSpot ? 1.5 : 0) +
      (flowOk ? (this.sawSideData ? 1.5 : 0.75) : 0) +
      (volOk ? 1 : 0) +
      clamp(ret60, -0.2, 0.4) * 2.5;

    const mainEligible =
      !this.hardStop &&
      ts >= this.mainPauseUntil &&
      this.mainEntryTimes.length < 4 &&
      age >= 60 &&
      coin.tradeCount >= 8 &&
      coin.entries < 2 &&
      liq >= MIN_MAIN_LIQUIDITY_SOL &&
      score >= 6.5 &&
      breakout &&
      trendUp &&
      sweetSpot &&
      volOk &&
      flowOk &&
      mainsOpen < MAX_CONCURRENT_MAINS &&
      (!held || (held.kind === "probe" && !held.upgraded));

    if (mainEligible) {
      let size = MAIN_BASE_SOL * clamp(score / 7, 0.55, 1.7);
      if (dd >= DRAWDOWN_SOFT) size *= 0.5;
      size = Math.min(size, MAIN_MAX_SOL, liq * MAIN_MAX_POOL_FRAC);
      const exposureRoom =
        START_CASH_SOL * MAX_EXPOSURE_FRAC - this.exposureSol();
      size = Math.min(size, exposureRoom, this.cash - 0.6);
      if (size >= 0.05) {
        return this.buy(coin, size, ts, "main", "momentum-breakout");
      }
    }

    // --- Guardrail probe -------------------------------------------------
    // Only open probes while behind the pacing quota, on coins that are
    // at least alive: some liquidity, some flow, not in freefall. The
    // probe is sized at the guardrail floor so twenty of them going
    // wrong costs a rounding error, not the run.
    const probesOpen = [...this.positions.values()]
      .filter((p) => p.kind === "probe").length;
    const behindQuota = this.startedCoins.size < this.probeQuotaDue(ts) ||
      (this.completedCoins.size < PROBE_TARGET_COINS &&
        ts - this.windowStart > 180 * 60);
    const probeEligible =
      !held &&
      behindQuota &&
      probesOpen < MAX_CONCURRENT_PROBES &&
      !this.completedCoins.has(coin.mint) &&
      age >= 12 &&
      coin.tradeCount >= 3 &&
      liq >= MIN_PROBE_LIQUIDITY_SOL &&
      ret60 > -0.12 &&
      ret300 > -0.25 &&
      pressure120 >= 0.44 &&
      this.cash > PROBE_SOL * 3;

    if (probeEligible) {
      return this.buy(coin, PROBE_SOL, ts, "probe", "guardrail-probe");
    }
    return null;
  }

  private retOver(
    coin: CoinState,
    ts: number,
    ago: number,
    price: number,
  ): number {
    const past = this.priceAgo(coin, ts, ago);
    if (past <= 0) {
      // Young coin: measure from its first sample instead.
      const first = coin.samples[0];
      return first && first.price > 0 ? price / first.price - 1 : 0;
    }
    return price / past - 1;
  }
}

// ---- Engine adapters ------------------------------------------------------
// One shared engine for harness shapes that call bare functions; a fresh
// Strategy per run for shapes that construct one. Both paths are pure.

export function createStrategy(): Strategy {
  return new Strategy();
}

const shared = new Strategy();

export function onEvent(
  raw: unknown,
  ctx?: Record<string, unknown>,
): Action[] {
  return shared.onEvent(raw, ctx);
}

export function onBar(
  raw: unknown,
  ctx?: Record<string, unknown>,
): Action[] {
  return shared.onBar(raw, ctx);
}

export function onTick(
  raw: unknown,
  ctx?: Record<string, unknown>,
): Action[] {
  return shared.onTick(raw, ctx);
}

export function decide(
  raw: unknown,
  ctx?: Record<string, unknown>,
): Action[] {
  return shared.decide(raw, ctx);
}

export function reset(): void {
  shared.reset();
}

export function finish(ts?: number): Action[] {
  return shared.finish(ts);
}

// Run a whole stream at once: array of events in, flat action log out.
export function run(
  events: unknown,
  ctx?: Record<string, unknown>,
): Action[] {
  const engine = new Strategy();
  const list = Array.isArray(events)
    ? events
    : events && typeof events === "object"
    ? ((events as Record<string, unknown>).events as unknown[] | undefined) ??
      []
    : [];
  const out: Action[] = [];
  for (const e of list) out.push(...engine.onEvent(e, ctx));
  out.push(...engine.finish());
  return out;
}

const strategyApi = {
  Strategy,
  createStrategy,
  onEvent,
  onBar,
  onTick,
  decide,
  reset,
  finish,
  run,
};

export default strategyApi;

// ---- Harness adapter (agent-fun/replay/v2) --------------------------------
// runBot owns the wire: hello once, one reply line per batch, done last.
// This adapter owns the translation both ways:
//
//   batch -> engine: one slot of chain events is aggregated per mint into
//     a single engine event (latest curve price, real-reserve liquidity,
//     summed buy/sell SOL volume, event timestamp). CreateEvents seed a
//     coin's age and first price at zero liquidity, so nothing can be
//     bought before real SOL arrives. CompleteEvents retire the coin.
//   engine -> orders: sells convert by fraction of the tokens the account
//     actually holds (token_amount), buys by lamports clamped to the
//     harness size cap (state.maxBuyLamports: 1% of real reserve), free
//     cash, the 5-position cap, and the 16-orders-per-batch cap. Sells go
//     first so exits are never crowded out by entries.
//
// Reconciliation keeps the engine honest against the real account: a
// rejected/failed buy or a buy dropped at a cap is forgotten (slot and
// probe quota reopen), a held position the engine no longer tracks (its
// sell was decided before the buy filled, or a sell was rejected) is
// closed as an orphan, and a completed curve counts its round trip.
// Held coins that stop trading still get a synthetic mark event every
// few seconds of replay time, so time-based exits fire on schedule
// instead of stranding a position in a dead coin. Everything derives
// from batch data only: no clock, no randomness, no environment.

const BUY_SLIPPAGE_BPS = 1200;
const SELL_SLIPPAGE_BPS = 10000; // an exit that cannot fill is not an exit
const MIN_ORDER_LAMPORTS = 10_000_000n; // 0.01 SOL round-trip floor
const SLOT_SECONDS = 0.4; // only for extrapolating a quiet tape's clock
const SYNTHETIC_MARK_SECONDS = 12;

type Aggregate = {
  mint: string;
  ts: number;
  priceSol: number;
  liquiditySol: number;
  buyVolumeSol: number;
  sellVolumeSol: number;
  mayhem: boolean;
};

const engine = new Strategy();
let firstTs = 0; // timestamp of the first chain event seen
let lastTs = 0; // timestamp of the latest chain event seen
let lastSlot = -1; // slot that timestamp belongs to
let finishSent = false;
const lastKnown = new Map<string, { priceSol: number; liquiditySol: number }>();
const lastSynthetic = new Map<string, number>();

// SOL per whole token from curve reserves: virtual quote is lamports,
// virtual token is 6-decimal base units.
function curvePriceSol(virtualQuote: bigint, virtualToken: bigint): number {
  if (virtualToken === 0n) return 0;
  return (Number(virtualQuote) / 1e9) / (Number(virtualToken) / 1e6);
}

function eventTs(raw: string, blockTime: number | null): number {
  const ts = Number(raw);
  if (Number.isFinite(ts) && ts > 0) return ts > 1e12 ? ts / 1000 : ts;
  return blockTime !== null && blockTime > 0 ? blockTime : 0;
}

// Replay clock for this batch: the newest event timestamp when the tape
// moved, else extrapolated from slots since the last event.
function batchNow(batch: Batch, newestEventTs: number): number {
  if (newestEventTs > 0) return newestEventTs;
  if (lastTs > 0 && lastSlot >= 0) {
    return lastTs + Math.max(0, batch.slot - lastSlot) * SLOT_SECONDS;
  }
  return 0;
}

function pendingSide(state: BotState, mint: string, side: "buy" | "sell"): boolean {
  for (const p of state.pending.values()) {
    if (p.order.mint === mint && p.order.side === side) return true;
  }
  return false;
}

function onBatch(state: BotState, batch: Batch): OrderInput[] {
  const caps = state.hello.caps;
  const txFee = state.txFeeLamports();

  // Fills first: a buy that never filled must not occupy an engine slot.
  for (const fill of batch.fills) {
    if (fill.side === "buy" && fill.status !== "filled") {
      engine.forgetPosition(fill.mint);
    }
  }

  // Aggregate this slot's events per mint, first-seen order preserved.
  const aggregates = new Map<string, Aggregate>();
  const completed: string[] = [];
  let newestEventTs = 0;
  const aggregateFor = (mint: string): Aggregate => {
    let agg = aggregates.get(mint);
    if (!agg) {
      agg = {
        mint,
        ts: 0,
        priceSol: 0,
        liquiditySol: 0,
        buyVolumeSol: 0,
        sellVolumeSol: 0,
        mayhem: false,
      };
      aggregates.set(mint, agg);
    }
    return agg;
  };

  for (const e of batch.events) {
    if (e.event === "CreateEvent") {
      const agg = aggregateFor(e.mint);
      const ts = eventTs(e.timestamp, e.block_time);
      if (ts > newestEventTs) newestEventTs = ts;
      if (agg.ts === 0) agg.ts = ts;
      if (agg.priceSol === 0) {
        agg.priceSol = curvePriceSol(
          BigInt(e.virtual_quote_reserves),
          BigInt(e.virtual_token_reserves),
        );
      }
      if (e.is_mayhem_mode) agg.mayhem = true;
    } else if (e.event === "TradeEvent") {
      const agg = aggregateFor(e.mint);
      const ts = eventTs(e.timestamp, e.block_time);
      if (ts > newestEventTs) newestEventTs = ts;
      if (ts > 0) agg.ts = ts;
      // Post-trade reserves: the last trade in the slot sets the price.
      agg.priceSol = curvePriceSol(
        BigInt(e.virtual_quote_reserves),
        BigInt(e.virtual_token_reserves),
      );
      agg.liquiditySol = Number(BigInt(e.real_quote_reserves)) / 1e9;
      const sol = Number(BigInt(e.sol_amount)) / 1e9;
      if (e.is_buy) agg.buyVolumeSol += sol;
      else agg.sellVolumeSol += sol;
      if (e.mayhem_mode) agg.mayhem = true;
    } else {
      completed.push(e.mint);
    }
  }

  const now = batchNow(batch, newestEventTs);
  if (newestEventTs > 0) {
    if (firstTs === 0) firstTs = newestEventTs;
    if (newestEventTs >= lastTs) {
      lastTs = newestEventTs;
      lastSlot = batch.slot;
    }
  }

  // Marks refresh last-known price/liquidity for held coins.
  for (const mark of batch.marks) {
    const priceSol = curvePriceSol(
      BigInt(mark.virtual_quote_reserves),
      BigInt(mark.virtual_token_reserves),
    );
    if (priceSol > 0) {
      lastKnown.set(mark.mint, {
        priceSol,
        liquiditySol: Number(BigInt(mark.real_quote_reserves)) / 1e9,
      });
    }
  }

  const actions: Action[] = [];
  for (const agg of aggregates.values()) {
    if (agg.priceSol > 0) {
      lastKnown.set(agg.mint, {
        priceSol: agg.priceSol,
        liquiditySol: agg.liquiditySol,
      });
    }
    actions.push(
      ...engine.onEvent({
        mint: agg.mint,
        timestamp: agg.ts > 0 ? agg.ts : now,
        priceSol: agg.priceSol,
        liquiditySol: agg.liquiditySol,
        volumeSol: agg.buyVolumeSol + agg.sellVolumeSol,
        buyVolumeSol: agg.buyVolumeSol,
        sellVolumeSol: agg.sellVolumeSol,
        mayhem: agg.mayhem,
      }),
    );
  }

  // A completed curve is closed by the harness; count the round trip and
  // free the engine slot. Any action for it this batch dies in conversion
  // (maxBuyLamports is 0 and the position is gone or going).
  for (const mint of completed) {
    engine.forgetPosition(mint, { countCompleted: true, refund: false });
  }

  // Held coins with no trade this batch: synthetic mark events keep the
  // engine's time-based exits (probe clock, time stop, max hold) alive.
  if (now > 0) {
    for (const mint of state.positions.keys()) {
      if (aggregates.has(mint) || !engine.hasPosition(mint)) continue;
      if (now - (lastSynthetic.get(mint) ?? 0) < SYNTHETIC_MARK_SECONDS) {
        continue;
      }
      const known = lastKnown.get(mint);
      if (!known || known.priceSol <= 0) continue;
      lastSynthetic.set(mint, now);
      actions.push(
        ...engine.onEvent({
          mint,
          timestamp: now,
          priceSol: known.priceSol,
          liquiditySol: known.liquiditySol,
          volumeSol: 0,
        }),
      );
    }
  }

  // Flatten backstop: the engine flattens on any event inside the last
  // 8 minutes; if the tape goes quiet before that, finish on the clock
  // so positions are sold by us, not written off at the end.
  if (
    !finishSent && firstTs > 0 && now >= firstTs + WINDOW_SECONDS - 360
  ) {
    finishSent = true;
    actions.push(...engine.finish(now));
  }

  // ---- convert actions to orders, sells first ---------------------------
  const orders: OrderInput[] = [];
  let freeCash = state.freeCashLamports();
  const remainingTokens = new Map<string, bigint>();
  const sellQueued = new Set<string>();

  const queueSell = (mint: string, fraction: number): boolean => {
    if (orders.length >= caps.max_orders_per_batch) return false;
    const curve = state.curves.get(mint);
    if (curve?.complete) return false;
    let remaining = remainingTokens.get(mint);
    if (remaining === undefined) {
      const pos = state.positions.get(mint);
      if (!pos || pendingSide(state, mint, "sell")) return false;
      remaining = pos.token_amount;
    }
    if (remaining <= 0n) return false;
    // Fraction is of what is still held at this point in the sequence,
    // matching the engine's staged take-profit semantics.
    let amount: bigint;
    if (fraction >= 0.999) {
      amount = remaining;
    } else {
      amount = (remaining * BigInt(Math.floor(fraction * 1_000_000))) /
        1_000_000n;
      if (amount <= 0n) return false;
      if (amount >= remaining) amount = remaining - 1n;
      if (amount <= 0n) return false;
    }
    remainingTokens.set(mint, remaining - amount);
    sellQueued.add(mint);
    freeCash -= txFee;
    orders.push({
      side: "sell",
      mint,
      token_amount: amount,
      max_slippage_bps: SELL_SLIPPAGE_BPS,
    });
    return true;
  };

  for (const action of actions) {
    if (action.type === "sell") queueSell(action.mint, action.sellFraction);
  }

  // Orphan cleanup: tokens held that the engine no longer tracks (sell
  // decided before the buy filled, or a sell was rejected) get closed
  // outright instead of riding to the flatten.
  for (const mint of state.positions.keys()) {
    if (orders.length >= caps.max_orders_per_batch) break;
    if (engine.hasPosition(mint) || sellQueued.has(mint)) continue;
    if (pendingSide(state, mint, "sell")) continue;
    queueSell(mint, 1);
  }

  let committed = state.committedPositionCount();
  for (const action of actions) {
    if (action.type !== "buy") continue;
    const mint = action.mint;
    const opensNew = !state.positions.has(mint) &&
      !pendingSide(state, mint, "buy") &&
      !orders.some((o) => o.side === "buy" && o.mint === mint);
    let amount = BigInt(action.lamports);
    const cap = state.maxBuyLamports(mint);
    if (amount > cap) amount = cap;
    const affordable = freeCash - txFee;
    if (amount > affordable) amount = affordable;
    if (
      orders.length >= caps.max_orders_per_batch ||
      (opensNew && committed >= caps.max_open_positions) ||
      amount < MIN_ORDER_LAMPORTS
    ) {
      // The order cannot go out at a size that counts; unwind the
      // engine's booking so the slot and probe quota reopen.
      engine.forgetPosition(mint);
      continue;
    }
    freeCash -= amount + txFee;
    if (opensNew) committed += 1;
    orders.push({
      side: "buy",
      mint,
      quote_lamports: amount,
      max_slippage_bps: BUY_SLIPPAGE_BPS,
    });
  }

  return orders;
}

await runBot({
  onBatch,
});
