// Pump.fun 6H paper trading bot (agent-fun/replay/v2).
//
// Early-entry flow follower with disciplined exits:
//   - enter a fresh curve only while its price is still within 1.25x of the
//     creation price, at least 5 trades in, with 2+ distinct buyers and
//     positive net inflow over the last 40 slots, and no single buyer
//     dominating the buy flow (largest share <= 50%);
//   - one fixed 0.01 SOL buy per coin (the 1%-of-real-reserve cap must allow
//     it), with a tight 400 bps slippage limit so a fill never chases a spike
//     that ran away during the 2-slot latency; a rejected buy drops the coin;
//   - exits: sell half at +25%, everything at the +150% per-coin profit cap,
//     a 20% trailing stop once the mark has been +10%, a -15% stop, a flow
//     exit when net flow turns negative before the trailing stop arms, and
//     time stops at 2500 slots or 150 further trades.
// Deterministic: no clock, no environment, no Math.random; iteration is over
// insertion-ordered maps fed by the batch stream (newest coins first).

import { LAMPORTS_PER_SOL, runBot, type BuyInput, type SellInput } from './vendor/makefun-bot.ts';

const STAKE = LAMPORTS_PER_SOL / 100n; // 0.01 SOL
const MIN_REAL = (LAMPORTS_PER_SOL * 8n) / 10n; // 0.8 SOL real reserve
const MAX_ENTRY_X100 = 125;
const MAX_AGE_SLOTS = 400;
const MIN_TRADES = 5;
const FLOW_SLOTS = 40;
const MIN_BUYERS = 2;
const MAX_BUYER_SHARE_X1000 = 500;
const BUY_SLIPPAGE_BPS = 400;
const SELL_SLIPPAGE_BPS = 10_000;
const PARTIAL_TP_BPS = 2500;
const PROFIT_CAP_BPS = 15000;
const TRAIL_BPS = 2000;
const TRAIL_ARM_BPS = 1000;
const STOP_BPS = -1500;
const MAX_HOLD_SLOTS = 2500;
const MAX_HOLD_TRADES = 150;

interface TradeMark {
  slot: number;
  sol: bigint;
  isBuy: boolean;
  user: string;
}

interface Coin {
  createdSlot: number;
  createQuote: bigint;
  createToken: bigint;
  trades: TradeMark[];
  entrySlot: number;
  entryTrades: number;
  peakMark: bigint;
  partialDone: boolean;
  buyPending: boolean;
  sellPending: boolean;
  done: boolean;
}

const coins = new Map<string, Coin>();

function flowStats(coin: Coin, slot: number): { net: bigint; buyers: number; maxShareX1000: number } {
  let net = 0n;
  let buyTotal = 0n;
  const byUser = new Map<string, bigint>();
  for (const t of coin.trades) {
    if (slot - t.slot > FLOW_SLOTS) continue;
    net += t.isBuy ? t.sol : -t.sol;
    if (t.isBuy) {
      buyTotal += t.sol;
      byUser.set(t.user, (byUser.get(t.user) ?? 0n) + t.sol);
    }
  }
  let maxShareX1000 = 1000;
  if (buyTotal > 0n) {
    let mx = 0n;
    for (const v of byUser.values()) if (v > mx) mx = v;
    maxShareX1000 = Number((mx * 1000n) / buyTotal);
  }
  return { net, buyers: byUser.size, maxShareX1000 };
}

await runBot({
  onBatch(state, batch) {
    const { caps } = state.hello;
    const tx = state.txFeeLamports();
    const slot = batch.slot;
    const orders: Array<BuyInput | SellInput> = [];

    for (const e of batch.events) {
      if (e.event === 'CreateEvent') {
        coins.set(e.mint, {
          createdSlot: slot,
          createQuote: BigInt(e.virtual_quote_reserves),
          createToken: BigInt(e.virtual_token_reserves),
          trades: [],
          entrySlot: -1,
          entryTrades: -1,
          peakMark: 0n,
          partialDone: false,
          buyPending: false,
          sellPending: false,
          done: false,
        });
      } else if (e.event === 'TradeEvent') {
        const c = coins.get(e.mint);
        if (c) {
          c.trades.push({ slot, sol: BigInt(e.sol_amount), isBuy: e.is_buy, user: e.user });
          if (c.trades.length > 400) c.trades.splice(0, c.trades.length - 400);
        }
      } else if (e.event === 'CompleteEvent') {
        coins.delete(e.mint);
      }
    }
    for (const f of batch.fills) {
      const c = coins.get(f.mint);
      if (!c) continue;
      if (f.side === 'buy') {
        c.buyPending = false;
        if (f.status === 'filled') {
          if (c.entrySlot < 0) {
            c.entrySlot = slot;
            c.entryTrades = c.trades.length;
          }
        } else {
          c.done = true; // a refused buy (price ran away) drops the coin
        }
      }
      if (f.side === 'sell') {
        c.sellPending = false;
        if (f.status === 'filled' && !heldAfter(state, f.mint)) c.done = true;
      }
    }

    const held = new Map(state.account.positions.map((p) => [p.mint, p]));

    // Exits first, freeing position slots and cash.
    for (const [mint, pos] of held) {
      if (orders.length >= caps.max_orders_per_batch) break;
      const c = coins.get(mint);
      const curve = state.curves.get(mint);
      if (!c || !curve || curve.complete || c.sellPending) continue;
      const tokens = BigInt(pos.token_amount);
      const cost = BigInt(pos.cost_lamports);
      if (tokens === 0n || cost === 0n) continue;
      const vq = BigInt(curve.virtual_quote_reserves);
      const vt = BigInt(curve.virtual_token_reserves);
      const mark = (tokens * vq) / (vt + tokens);
      if (mark > c.peakMark) c.peakMark = mark;
      const pnlBps = Number(((mark - cost) * 10000n) / cost);
      const peakBps = Number(((c.peakMark - cost) * 10000n) / cost);
      const { net } = flowStats(c, slot);

      let sellTokens = 0n;
      if (pnlBps >= PROFIT_CAP_BPS) sellTokens = tokens;
      else if (pnlBps <= STOP_BPS) sellTokens = tokens;
      else if (peakBps >= TRAIL_ARM_BPS && mark * 10000n <= c.peakMark * BigInt(10000 - TRAIL_BPS)) sellTokens = tokens;
      else if (c.entrySlot >= 0 && slot - c.entrySlot > MAX_HOLD_SLOTS) sellTokens = tokens;
      else if (c.entryTrades >= 0 && c.trades.length - c.entryTrades > MAX_HOLD_TRADES) sellTokens = tokens;
      else if (net < 0n && pnlBps < 300 && peakBps < TRAIL_ARM_BPS) sellTokens = tokens;
      else if (!c.partialDone && pnlBps >= PARTIAL_TP_BPS) {
        sellTokens = tokens / 2n;
        c.partialDone = true;
      }
      if (sellTokens > 0n) {
        orders.push({ side: 'sell', mint, token_amount: sellTokens, max_slippage_bps: SELL_SLIPPAGE_BPS });
        c.sellPending = true;
      }
    }

    // Entries, newest coins first so fresh launches win scarce slots.
    let free = state.freeCashLamports();
    let slots = caps.max_open_positions - state.committedPositionCount();
    const entries = [...coins.entries()].reverse();
    for (const [mint, c] of entries) {
      if (orders.length >= caps.max_orders_per_batch || slots <= 0) break;
      if (c.done || c.buyPending || held.has(mint)) continue;
      if (slot - c.createdSlot > MAX_AGE_SLOTS) continue;
      if (c.trades.length < MIN_TRADES) continue;
      const curve = state.curves.get(mint);
      if (!curve || curve.complete) continue;
      if (BigInt(curve.real_quote_reserves) < MIN_REAL) continue;
      const vq = BigInt(curve.virtual_quote_reserves);
      const vt = BigInt(curve.virtual_token_reserves);
      if (vt === 0n || c.createToken === 0n) continue;
      const x100 = Number((vq * c.createToken * 100n) / (vt * c.createQuote));
      if (x100 > MAX_ENTRY_X100) continue;
      const { net, buyers, maxShareX1000 } = flowStats(c, slot);
      if (buyers < MIN_BUYERS || net <= 0n || maxShareX1000 > MAX_BUYER_SHARE_X1000) continue;
      if (state.maxBuyLamports(mint) < STAKE) continue;
      if (free < STAKE + tx) continue;
      orders.push({ side: 'buy', mint, quote_lamports: STAKE, max_slippage_bps: BUY_SLIPPAGE_BPS });
      c.buyPending = true;
      free -= STAKE + tx;
      slots -= 1;
    }

    return orders;
  },
});

function heldAfter(state: { account: { positions: Array<{ mint: string }> } }, mint: string): boolean {
  return state.account.positions.some((p) => p.mint === mint);
}
