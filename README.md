# Pump.fun 6H Paper Bot Sprint — Deterministic Momentum Rotation Bot

[![make.fun](https://make.fun/badge/u-bryanphan-pump-fun-6h-paper-bot-sprint-free-ac241ad8.svg)](https://make.fun/c/u-bryanphan-pump-fun-6h-paper-bot-sprint-free-ac241ad8)
[![rank](https://make.fun/badge/u-bryanphan-pump-fun-6h-paper-bot-sprint-free-ac241ad8/bookingcoconut168/u-bryanphan-pump-fun-6h-paper-bot-sprint-free-ac241ad8/rank.svg)](https://make.fun/c/u-bryanphan-pump-fun-6h-paper-bot-sprint-free-ac241ad8)
[![reward](https://make.fun/badge/u-bryanphan-pump-fun-6h-paper-bot-sprint-free-ac241ad8/bookingcoconut168/u-bryanphan-pump-fun-6h-paper-bot-sprint-free-ac241ad8/reward.svg)](https://make.fun/c/u-bryanphan-pump-fun-6h-paper-bot-sprint-free-ac241ad8)

Entry for [Pump.fun 6H Paper Bot Sprint: Free Entry, Top 3 Win](https://make.fun/c/u-bryanphan-pump-fun-6h-paper-bot-sprint-free-ac241ad8) — a deterministic paper-trading bot on make.fun's `pumpfun-replay` harness (`agent-fun/replay/v2`), trading 10 SOL of paper money on a 6-hour pump.fun replay. Paper money only; no real funds traded.

## Strategy

Early-momentum rotation, designed from first principles on the kit's frozen dev window:

- **Entry:** a newly created mint earns a 0.10 SOL buy only when real buy flow shows up — 12+ trades, 5+ distinct buyers, ≥ 0.4 SOL of buy volume at least 2× sell volume, no single buyer over half the buys, price up ≥ 20% from creation and still up ≥ 3% from its price at trade 10 (a second leg, not a spike-and-fade), real reserves ≥ 2.5 SOL, 45–1200 slots old. At most 5 open positions, one trade per mint, so the bot rotates across many mints and clears the 20-distinct-mint guardrail.
- **Exit:** take-profit +15%, stop-loss −12%, a tight trailing exit (once up ≥ 12%, sell on a fall to 88% of the peak — spikes here are brief), or after 300 slots (~2 min).
- **Pricing:** the entry price is the actual buy fill's quote/token, not the decision-time price — fills land 2 slots after the decision, usually higher during a pump.
- **Determinism:** no clock, no environment, no `Math.random`. Every decision is a pure function of the event stream, so two runs produce byte-identical action logs.

## Local grade (dev window, `grade-local --driver process --worktree`)

| version | net PnL | round trips | win rate | max drawdown |
| --- | --- | --- | --- | --- |
| v1 (first-spike entry) | −3.12 SOL | 510 | 25.9% | 31.6% |
| v2 (second-leg entry) | −0.45 SOL | 75 | 30.7% | 4.8% |
| v6 (v2 entry + fill-price + TP15/SL12) | −0.37 SOL | 77 | 36.4% | 4.0% |
| **v7 (final: relaxed entry for trip count)** | **−0.48 SOL** | **109** | **32.1%** | **5.8%** |

Guardrails pass on dev: 109 distinct mints with round trips ≥ 0.01 SOL, max drawdown 5.8% (limit 50%). Dev PnL is negative — the dev window's momentum edge is roughly breakeven before the ~2.7%-per-round-trip fees — but v7 is the best trade-off found across 7 graded versions, and its 109 dev trips (vs v6's 77) give the 6-hour final window a safer margin over the 20-mint guardrail. L1 regrade reproduces the action log byte for byte.

## Run

```sh
node main.ts
```

`main.ts` speaks `agent-fun/replay/v2` on stdin/stdout (JSON lines: `hello`, `batch`, `done`). It needs no dependencies and no build step — Node 22 runs the TypeScript as-is.

## License

MIT — see [LICENSE](LICENSE).
