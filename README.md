# Pump.fun 6h Paper Sprint — Dec 15 Entry (harness adapter)

[![Bounty](https://make.fun/badge/u-bryanphan-pump-fun-6h-paper-sprint-dec-15-9d39e815.svg)](https://make.fun/bounty/u-bryanphan-pump-fun-6h-paper-sprint-dec-15-9d39e815)
[![Rank](https://make.fun/badge/u-bryanphan-pump-fun-6h-paper-sprint-dec-15-9d39e815/Tienne0809/pump-dec15-sprint-entry/rank.svg)](https://make.fun/bounty/u-bryanphan-pump-fun-6h-paper-sprint-dec-15-9d39e815)
[![Reward](https://make.fun/badge/u-bryanphan-pump-fun-6h-paper-sprint-dec-15-9d39e815/Tienne0809/pump-dec15-sprint-entry/reward.svg)](https://make.fun/bounty/u-bryanphan-pump-fun-6h-paper-sprint-dec-15-9d39e815)

A deterministic paper-trading bot for the pump.fun bonding-curve replay
(`agent-fun/replay/v2`): 10 SOL of paper capital, at most 5 open
positions, each buy at most 1% of a curve's real SOL reserve, at most 16
orders per batch, no shorts, no leverage. It runs as
`node /bot/main.ts` with zero dependencies; the vendored shim in
`vendor/makefun-bot.ts` owns the stdin/stdout wire protocol.

## Strategy

Two position kinds share one engine:

- **Guardrail probes** (0.012 SOL, just over the 0.01 SOL round-trip
  floor) exist to complete round trips on at least 20 distinct coins
  cheaply. A pacing quota front-loads them (6 coins in the first
  30 minutes, 12 by 90, 20 by 180, target 22), only on coins that are
  alive: at least 2.5 SOL of real liquidity, some age and trade count,
  buy pressure at or over 44% over two minutes, not in freefall. Probes
  bank +16%, cut at −8.5%, and otherwise leave on the clock (150s if
  flat, 420s at the latest) so capital and position slots recycle.
- **Main momentum positions** are where profit is supposed to come from.
  Entry needs a scored breakout: price clearing the 30-minute rolling
  high by 1%, fast EMA over slow EMA, a 5-minute return in the
  +12%…+85% sweet spot, buy-side flow confirmation, and volume
  confirmation, on a coin with at least 6 SOL of real liquidity. Size
  scales with score, is capped by the 1%-of-reserve order cap, a 38%
  total-exposure cap, and halves under drawdown. Exits are staged
  take-profit (+28% sells 40%, +65% sells half the rest), a trailing
  stop, a −13% hard stop, a momentum-death exit, and time stops.

Shared risk rules: anti-chase vetoes refuse vertical candles, entries
stop 35 minutes before the window ends (except a guardrail-saving
probe), everything flattens 8 minutes before the end, a 27% drawdown
from peak equity exits all mains, three main losses in a row pause main
entries for 25 minutes, and a coin that loses over 18% is banned for
the rest of the run. Mayhem-mode coins are never traded.

## Harness adapter

The engine is pure (no clock, no randomness, no environment reads);
the adapter in `main.ts` translates both ways:

- Each batch's chain events are aggregated per mint into one engine
  event: latest curve price from virtual reserves, liquidity from real
  reserves, summed buy/sell SOL volume, event timestamp. CreateEvents
  seed a coin's age at zero liquidity; CompleteEvents retire it.
- Engine sells become `token_amount` orders sized as a fraction of the
  tokens actually held; engine buys become `quote_lamports` orders
  clamped to `maxBuyLamports` (the 1% cap), free cash, the 5-position
  cap, and the 16-order cap. Sells are emitted before buys so exits are
  never crowded out. Buy slippage tolerance is 1200 bps; sells accept
  any fill, because an exit that cannot fill is not an exit.
- Reconciliation keeps engine bookkeeping matched to the real account:
  a rejected/failed buy, or a buy dropped at a cap, is forgotten so its
  slot and probe quota reopen; tokens held that the engine no longer
  tracks are closed as orphans; held coins that stop trading receive
  synthetic mark events so time-based exits still fire; a clock-based
  flatten backstop sells everything near the end even if the tape goes
  quiet.

## Honest limits

Fees are roughly 1.25% a side plus a per-order transaction fee, and the
1% order cap keeps main positions small on young curves, so the edge
has to come from exit discipline rather than size. Probes are expected
to lose a little on average; they buy qualification, and mains must
earn it back. Nothing here guarantees a positive result on unseen
data — the design only stacks the guardrails (round-trip count,
drawdown, determinism) in the bot's favour and lets breakouts decide
the rest. Decisions use batch data only, so two runs over the same
replay produce byte-identical replies.

## Local check

A synthetic hello/batch/done stream (create, three buy trades, a buy
fill, a price jump) produces one reply line per batch: a 0.012 SOL
probe buy once the coin is alive, then a full-position sell on the
take-profit. A variant where the price jumps before the buy fill lands
still closes the position once the fill arrives. Repeated runs are
byte-identical.

## Layout

- `main.ts` — strategy engine plus harness adapter.
- `vendor/makefun-bot.ts` — protocol shim from the starter kit, copied
  unchanged.
- `LICENSE` — MIT.
