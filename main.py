"""
ARB Monitor — всё в одном файле.
Запуск: python main_single.py
"""

# ════════════════════════════════════════════
#  НАСТРОЙКИ — заполни перед запуском
# ════════════════════════════════════════════
import os

TELEGRAM_BOT_TOKEN = os.environ.get("TELEGRAM_BOT_TOKEN", "YOUR_BOT_TOKEN")
TELEGRAM_CHAT_ID   = os.environ.get("TELEGRAM_CHAT_ID",   "YOUR_CHAT_ID")

MIN_NET_SPREAD_PCT = 0.3   # мин. чистый спред %
MIN_PROFIT_USD     = 5.0   # мин. прибыль $
SIGNAL_COOLDOWN_S  = 60    # пауза между сигналами по одной паре
FETCH_INTERVAL_S   = 5     # как часто опрашивать биржи
MAX_GROSS_SPREAD   = 3.0   # фильтр ложных сигналов (больше 3% = ошибка)

WATCH_PAIRS = [
    "BTC/USDT","ETH/USDT","SOL/USDT","BNB/USDT",
    "XRP/USDT","ADA/USDT","DOGE/USDT","AVAX/USDT",
    "DOT/USDT","LINK/USDT","LTC/USDT","MATIC/USDT",
    "ARB/USDT","OP/USDT","ATOM/USDT","NEAR/USDT",
    "INJ/USDT","SUI/USDT","APT/USDT","UNI/USDT",
]

CEX_EXCHANGES = {
    "binance": 0.001,
    "bybit":   0.001,
    "okx":     0.001,
    "mexc":    0.002,
    "gate":    0.002,
    "kucoin":  0.001,
    "bitget":  0.001,
    "huobi":   0.002,
}

# Допустимые диапазоны цен — защита от мусорных данных
PRICE_BOUNDS = {
    "BTC":(10000,200000),"ETH":(500,15000),"SOL":(10,2000),
    "BNB":(100,2000),"XRP":(0.1,100),"ADA":(0.01,20),
    "DOGE":(0.001,5),"AVAX":(1,500),"DOT":(1,200),
    "LINK":(1,200),"LTC":(10,2000),"MATIC":(0.01,20),
    "ARB":(0.05,20),"OP":(0.05,20),"ATOM":(1,100),
    "NEAR":(0.5,50),"INJ":(1,200),"SUI":(0.1,50),
    "APT":(1,100),"UNI":(1,100),
}

CEX_ICONS  = {"binance":"🟡","bybit":"🟠","okx":"⚫","mexc":"🔵","gate":"🔵","kucoin":"🟢","bitget":"🔵","huobi":"💙"}
CEX_LABELS = {"binance":"Binance","bybit":"Bybit","okx":"OKX","mexc":"MEXC","gate":"Gate.io","kucoin":"KuCoin","bitget":"Bitget","huobi":"Huobi"}

# ════════════════════════════════════════════
#  ИМПОРТЫ
# ════════════════════════════════════════════
import asyncio, json, logging, sys, time
from dataclasses import dataclass, field
from itertools import permutations
from pathlib import Path
from typing import Optional

import aiohttp
import ccxt.async_support as ccxt
from aiohttp import web

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%H:%M:%S",
)
logger = logging.getLogger(__name__)

# ════════════════════════════════════════════
#  МОДЕЛИ
# ════════════════════════════════════════════
@dataclass
class Quote:
    source:    str
    pair:      str
    bid:       float
    ask:       float
    mid:       float
    bid_size:  float
    ask_size:  float
    fee:       float
    timestamp: float = field(default_factory=time.time)

@dataclass
class Signal:
    pair:          str
    buy_source:    str
    sell_source:   str
    buy_ask:       float
    sell_bid:      float
    gross_pct:     float
    fee_pct:       float
    net_pct:       float
    max_size_usd:  float
    profit_usd:    float
    size_table:    list
    timestamp:     float = field(default_factory=time.time)

# ════════════════════════════════════════════
#  СОСТОЯНИЕ (shared между loop и web)
# ════════════════════════════════════════════
STATE = {
    "cycle": 0, "timestamp": time.time(),
    "quotes_count": 0, "signals": [],
    "sources": [], "history": [],
}

def update_state(signals: list[Signal], quotes: list[Quote]):
    STATE["cycle"]        += 1
    STATE["timestamp"]     = time.time()
    STATE["quotes_count"]  = len(quotes)

    seen = {}
    for q in quotes:
        if q.pair in ("BTC/USDT","ETH/USDT") and q.source not in seen:
            seen[q.source] = {"name": q.source, "price": q.mid}
    STATE["sources"] = list(seen.values())

    if signals:
        out = [_sig_to_dict(s) for s in signals]
        STATE["signals"] = out
        STATE["history"] = (out + STATE["history"])[:200]
    else:
        STATE["signals"] = []

def _sig_to_dict(s: Signal) -> dict:
    return {
        "pair": s.pair, "buy_source": s.buy_source, "sell_source": s.sell_source,
        "buy_ask": s.buy_ask, "sell_bid": s.sell_bid,
        "gross_spread_pct": s.gross_pct, "total_fee_pct": s.fee_pct,
        "net_spread_pct": s.net_pct, "max_size_usd": s.max_size_usd,
        "expected_profit_usd": s.profit_usd, "size_table": s.size_table,
        "timestamp": s.timestamp,
    }

# ════════════════════════════════════════════
#  CEX FETCHER
# ════════════════════════════════════════════
class CexFetcher:
    def __init__(self):
        self._ex: dict[str, ccxt.Exchange] = {}
        for name, fee in CEX_EXCHANGES.items():
            cls = getattr(ccxt, name, None)
            if cls:
                try:
                    self._ex[name] = cls({"enableRateLimit": True, "timeout": 8000})
                except Exception as e:
                    logger.warning(f"[CEX] {name}: {e}")

    async def fetch_all(self, pairs: list[str]) -> list[Quote]:
        tasks = [self._one(n, ex, p) for n, ex in self._ex.items() for p in pairs]
        results = await asyncio.gather(*tasks, return_exceptions=True)
        return [r for r in results if isinstance(r, Quote)]

    async def _one(self, name: str, ex: ccxt.Exchange, pair: str) -> Optional[Quote]:
        symbol = pair.split("/")[0]
        try:
            ob = await ex.fetch_order_book(pair, limit=5)
            if not ob["bids"] or not ob["asks"]:
                return None
            bid, bsz = ob["bids"][0]
            ask, asz = ob["asks"][0]
            if not _ok(symbol, bid) or not _ok(symbol, ask):
                return None
            if bid >= ask or (ask - bid) / bid * 100 > 5:
                return None
            return Quote(name, pair, bid, ask, (bid+ask)/2, bsz, asz, CEX_EXCHANGES[name])
        except ccxt.BadSymbol:
            return None
        except Exception as e:
            logger.debug(f"[CEX] {name}/{pair}: {e}")
            return None

    async def close(self):
        for ex in self._ex.values():
            await ex.close()

def _ok(symbol: str, price: float) -> bool:
    b = PRICE_BOUNDS.get(symbol)
    if not b:
        return 0.00001 < price < 10_000_000
    ok = b[0] <= price <= b[1]
    if not ok:
        logger.debug(f"[SANITY] {symbol}={price:.4f} вне [{b[0]},{b[1]}]")
    return ok

# ════════════════════════════════════════════
#  ARB ENGINE
# ════════════════════════════════════════════
def find_signals(quotes: list[Quote]) -> list[Signal]:
    by_pair: dict[str, list[Quote]] = {}
    for q in quotes:
        by_pair.setdefault(q.pair, []).append(q)

    results = []
    for pair, pq in by_pair.items():
        if len(pq) < 2:
            continue
        for buy_q, sell_q in permutations(pq, 2):
            gross = (sell_q.bid - buy_q.ask) / buy_q.ask * 100
            if gross <= 0 or gross > MAX_GROSS_SPREAD:
                continue
            fee_pct = (buy_q.fee + sell_q.fee) * 100
            net = gross - fee_pct
            if net < MIN_NET_SPREAD_PCT:
                continue
            max_base = min(buy_q.ask_size, sell_q.bid_size)
            max_usd  = max_base * buy_q.ask
            profit   = max_usd * net / 100
            if profit < MIN_PROFIT_USD:
                continue
            results.append(Signal(
                pair=pair,
                buy_source=buy_q.source, sell_source=sell_q.source,
                buy_ask=buy_q.ask, sell_bid=sell_q.bid,
                gross_pct=gross, fee_pct=fee_pct, net_pct=net,
                max_size_usd=max_usd, profit_usd=profit,
                size_table=_size_table(max_usd, gross, fee_pct),
            ))
    results.sort(key=lambda x: x.net_pct, reverse=True)
    return results

def _size_table(max_usd, gross, fee_pct):
    rows = []
    for pct in [0.1, 0.25, 0.5, 0.75, 1.0]:
        sz = max_usd * pct
        g  = sz * gross / 100
        f  = sz * fee_pct / 100
        rows.append({"size_usd": sz, "gross_usd": g, "fees_usd": f, "net_usd": g - f})
    return rows

# ════════════════════════════════════════════
#  TELEGRAM
# ════════════════════════════════════════════
class TgBot:
    def __init__(self):
        self._last: dict[str, float] = {}
        self._sess: Optional[aiohttp.ClientSession] = None

    async def _s(self):
        if not self._sess or self._sess.closed:
            self._sess = aiohttp.ClientSession()
        return self._sess

    def _key(self, s): return f"{s.pair}:{s.buy_source}:{s.sell_source}"
    def _ok(self, s):  return time.time() - self._last.get(self._key(s), 0) >= SIGNAL_COOLDOWN_S

    async def send_signals(self, sigs: list[Signal]):
        for s in [x for x in sigs if self._ok(x)][:3]:
            await self._send(_build_msg(s))
            self._last[self._key(s)] = time.time()
            await asyncio.sleep(0.4)

    async def startup(self):
        text = (
            "🤖 <b>ARB Monitor запущен</b>\n\n"
            f"🏦 Биржи: {', '.join(CEX_EXCHANGES.keys())}\n"
            f"📉 Мин. спред: {MIN_NET_SPREAD_PCT}%\n"
            f"🛡 Макс. спред: {MAX_GROSS_SPREAD}% (защита от ложных)\n"
            "✅ Только CEX/CEX — реальные цены\n\nЖду сигналы..."
        )
        await self._send(text)

    async def _send(self, text):
        if TELEGRAM_BOT_TOKEN == "YOUR_BOT_TOKEN":
            return
        sess = await self._s()
        try:
            async with sess.post(
                f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/sendMessage",
                json={"chat_id": TELEGRAM_CHAT_ID, "text": text,
                      "parse_mode": "HTML", "disable_web_page_preview": True}
            ) as r:
                if r.status != 200:
                    logger.error(f"[TG] {r.status}: {(await r.text())[:100]}")
        except Exception as e:
            logger.error(f"[TG] {e}")

    async def close(self):
        if self._sess and not self._sess.closed:
            await self._sess.close()

def _build_msg(s: Signal) -> str:
    buy  = f"{CEX_ICONS.get(s.buy_source,'📍')} {CEX_LABELS.get(s.buy_source, s.buy_source)}"
    sell = f"{CEX_ICONS.get(s.sell_source,'📍')} {CEX_LABELS.get(s.sell_source, s.sell_source)}"
    sym  = s.pair.split("/")[0]
    rows = [f"  ${r['size_usd']:>8,.0f}  →  +${r['net_usd']:.1f}"
            for r in s.size_table if r['size_usd'] > 50 and r['net_usd'] > 0]
    return "\n".join([
        f"✅ <b>CEX/CEX | {s.pair}</b>  net: <b>+{s.net_pct:.3f}%</b>",
        "",
        f"📥 <b>КУПИТЬ</b> на {buy}",
        f"   Ask: <code>{s.buy_ask:,.4f} USDT</code>",
        f"📤 <b>ПРОДАТЬ</b> на {sell}",
        f"   Bid: <code>{s.sell_bid:,.4f} USDT</code>",
        "",
        f"Gross: +{s.gross_pct:.3f}%  |  Fees: −{s.fee_pct:.3f}%  |  Net: +{s.net_pct:.3f}%",
        "",
        "──── Объём → Прибыль ────",
    ] + [f"<code>{r}</code>" for r in rows] + [
        "",
        f"1️⃣ Купи <b>{sym}</b> на {CEX_LABELS.get(s.buy_source, s.buy_source)}",
        f"2️⃣ Одновременно продай <b>{sym}</b> на {CEX_LABELS.get(s.sell_source, s.sell_source)}",
        f"⚡ Нужен баланс на ОБЕИХ биржах заранее!",
        f"🕐 {time.strftime('%H:%M:%S UTC', time.gmtime(s.timestamp))}",
    ])

# ════════════════════════════════════════════
#  WEB SERVER
# ════════════════════════════════════════════
DASHBOARD_HTML = r"""<!DOCTYPE html>
<html lang="ru"><head>
<meta charset="UTF-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>ARB Monitor</title>
<style>
:root{--bg:#0a0e14;--bg2:#111820;--bg3:#1a2232;--border:#1e2d3d;--green:#00e676;--yellow:#ffd600;--text:#c8d6e5;--muted:#566573;--mono:'Courier New',monospace}
*{box-sizing:border-box;margin:0;padding:0}
body{background:var(--bg);color:var(--text);font-family:'Segoe UI',sans-serif;font-size:13px;min-height:100vh}
.hdr{display:flex;align-items:center;justify-content:space-between;padding:0 20px;height:48px;border-bottom:1px solid var(--border);background:rgba(10,14,20,.97);position:sticky;top:0;z-index:99}
.logo{font-family:var(--mono);font-size:14px;font-weight:700;color:var(--green);display:flex;align-items:center;gap:8px}
.dot{width:8px;height:8px;border-radius:50%;background:var(--green);box-shadow:0 0 6px var(--green);animation:blink 1.8s infinite}
@keyframes blink{0%,100%{opacity:1}50%{opacity:.3}}
.hdr-r{display:flex;gap:20px;font-family:var(--mono);font-size:11px;color:var(--muted)}
.hdr-r span{color:var(--text)}
#conn.off{color:#ff1744}
.stats{display:grid;grid-template-columns:repeat(4,1fr);border-bottom:1px solid var(--border)}
.stat{padding:14px 20px;border-right:1px solid var(--border)}
.stat:last-child{border-right:none}
.sl{font-size:10px;color:var(--muted);text-transform:uppercase;letter-spacing:.08em;margin-bottom:6px}
.sv{font-family:var(--mono);font-size:20px;font-weight:700}
.sv.g{color:var(--green)}.sv.y{color:var(--yellow)}
.ss{font-size:10px;color:var(--muted);margin-top:3px}
.lay{display:grid;grid-template-columns:1fr 290px;height:calc(100vh - 104px)}
.sw{overflow-y:auto;border-right:1px solid var(--border)}
.sw::-webkit-scrollbar{width:4px}.sw::-webkit-scrollbar-thumb{background:var(--border)}
.th{display:grid;grid-template-columns:85px 130px 130px 75px 75px 90px 90px;padding:8px 16px;border-bottom:1px solid var(--border);background:var(--bg2);position:sticky;top:0;z-index:10}
.th>div{font-size:10px;color:var(--muted);text-transform:uppercase;letter-spacing:.07em;font-family:var(--mono)}
.sr{display:grid;grid-template-columns:85px 130px 130px 75px 75px 90px 90px;padding:10px 16px;border-bottom:1px solid var(--border);cursor:pointer;transition:background .1s;align-items:center}
.sr:hover{background:var(--bg3)}.sr.new{animation:fl .5s}
@keyframes fl{0%{background:rgba(0,230,118,.1)}100%{background:transparent}}
.pair{font-family:var(--mono);font-weight:700}.sc{display:flex;flex-direction:column;gap:3px}
.sn{font-size:12px;font-family:var(--mono)}.sp{font-size:10px;color:var(--muted)}
.spv{font-family:var(--mono);font-weight:700;font-size:13px;color:var(--green)}
.spv.w{color:var(--yellow)}.nv{font-family:var(--mono);color:var(--green);font-size:12px}
.pv{font-family:var(--mono);font-size:12px}.tv{font-family:var(--mono);font-size:10px;color:var(--muted)}
.empty{display:flex;flex-direction:column;align-items:center;justify-content:center;height:300px;gap:12px;color:var(--muted);font-family:var(--mono);font-size:12px}
.spin{width:28px;height:28px;border:2px solid var(--border);border-top-color:var(--green);border-radius:50%;animation:sp 1s linear infinite}
@keyframes sp{to{transform:rotate(360deg)}}
.sb{background:var(--bg2);overflow-y:auto}.sb::-webkit-scrollbar{width:4px}
.sbt{padding:10px 14px;font-size:10px;color:var(--muted);text-transform:uppercase;letter-spacing:.08em;font-family:var(--mono);background:var(--bg);display:flex;justify-content:space-between;border-bottom:1px solid var(--border)}
.sbadge{background:rgba(0,230,118,.15);color:var(--green);border-radius:10px;padding:1px 8px;font-size:10px}
.pg{padding:6px}.pr{display:flex;justify-content:space-between;align-items:center;padding:6px 8px;border-radius:4px}
.pr:hover{background:var(--bg3)}.en{display:flex;align-items:center;gap:6px;font-family:var(--mono);font-size:12px}
.ed{width:6px;height:6px;border-radius:50%;background:var(--green);flex-shrink:0}.ep{font-family:var(--mono);font-size:11px;color:var(--muted)}
.hr{display:grid;grid-template-columns:70px 60px 55px 1fr;gap:8px;padding:7px 14px;border-bottom:1px solid var(--border);font-family:var(--mono);font-size:11px;align-items:center}
.popup{display:none;position:fixed;inset:0;background:rgba(0,0,0,.75);z-index:200;align-items:center;justify-content:center}
.popup.show{display:flex}.pb{background:var(--bg2);border:1px solid var(--border);border-radius:10px;width:480px;max-height:80vh;overflow-y:auto;padding:20px}
.pt{font-family:var(--mono);font-size:14px;font-weight:700;margin-bottom:16px;display:flex;justify-content:space-between}
.pc{color:var(--muted);cursor:pointer;font-size:18px}
.rs{display:flex;gap:10px;margin-bottom:12px;align-items:flex-start}
.rn{width:24px;height:24px;border-radius:50%;background:rgba(0,230,118,.15);color:var(--green);display:flex;align-items:center;justify-content:center;font-size:11px;font-weight:700;flex-shrink:0;font-family:var(--mono)}
.rt{font-size:13px;line-height:1.6}.rt code{font-family:var(--mono);color:var(--green);font-size:12px}
.dv{border:none;border-top:1px solid var(--border);margin:14px 0}
.ptbl{width:100%;border-collapse:collapse;font-family:var(--mono);font-size:12px}
.ptbl th{color:var(--muted);font-size:10px;text-transform:uppercase;padding:4px 8px;text-align:left;border-bottom:1px solid var(--border)}
.ptbl td{padding:6px 8px;border-bottom:1px solid var(--border)}.ptbl .pos{color:var(--green)}.ptbl .neg{color:#ff1744}
@media(max-width:860px){.lay{grid-template-columns:1fr}.sb{display:none}.stats{grid-template-columns:repeat(2,1fr)}.th,.sr{grid-template-columns:70px 1fr 1fr 65px 65px}}
</style></head><body>
<div class="hdr">
  <div class="logo"><div class="dot"></div>ARB // MONITOR</div>
  <div class="hdr-r">
    <span>СЕТЬ <span id="conn">● ONLINE</span></span>
    <span>ОБНОВЛЕНИЕ <span id="upd">—</span></span>
    <span>ЦИКЛ <span id="cyc">0</span></span>
  </div>
</div>
<div class="stats">
  <div class="stat"><div class="sl">Сигналов сегодня</div><div class="sv g" id="st">0</div><div class="ss">реальных CEX/CEX</div></div>
  <div class="stat"><div class="sl">Лучший спред</div><div class="sv y" id="sb2">—</div><div class="ss" id="sbp">за сегодня</div></div>
  <div class="stat"><div class="sl">Котировок</div><div class="sv" id="sq">0</div><div class="ss" id="ss2">0 бирж</div></div>
  <div class="stat"><div class="sl">Макс. прибыль</div><div class="sv g" id="spr">—</div><div class="ss">последнего сигнала</div></div>
</div>
<div class="lay">
  <div class="sw">
    <div class="th"><div>Пара</div><div>Купить</div><div>Продать</div><div>Gross</div><div>Net</div><div>Макс. $</div><div>Время</div></div>
    <div id="sb3"><div class="empty"><div class="spin"></div><div>Подключаюсь к биржам...</div></div></div>
  </div>
  <div class="sb">
    <div class="sbt">Цены бирж <span class="sbadge" id="sbo">0 online</span></div>
    <div class="pg" id="pg2"></div>
    <div class="sbt" style="margin-top:0">История</div>
    <div style="display:grid;grid-template-columns:70px 60px 55px 1fr;gap:8px;padding:6px 14px;border-bottom:1px solid var(--border)">
      <span style="font-size:10px;color:var(--muted);font-family:monospace">ПАРА</span>
      <span style="font-size:10px;color:var(--muted);font-family:monospace">GROSS</span>
      <span style="font-size:10px;color:var(--muted);font-family:monospace">NET</span>
      <span style="font-size:10px;color:var(--muted);font-family:monospace;text-align:right">ВРЕМЯ</span>
    </div>
    <div id="hb"></div>
  </div>
</div>
<div class="popup" id="pop" onclick="if(event.target===this)cp()">
  <div class="pb" id="pb2"></div>
</div>
<script>
const CI={binance:'🟡',bybit:'🟠',okx:'⚫',mexc:'🔵',gate:'🔵',kucoin:'🟢',bitget:'🔵',huobi:'💙'};
const CL={binance:'Binance',bybit:'Bybit',okx:'OKX',mexc:'MEXC',gate:'Gate.io',kucoin:'KuCoin',bitget:'Bitget',huobi:'Huobi'};
let sigs=[],hist=[],tot=0,best=0,bestp='';
function ft(ts){return new Date(ts*1000).toLocaleTimeString('ru',{hour:'2-digit',minute:'2-digit',second:'2-digit'})}
function fp(p,d){return p>=1000?p.toLocaleString('ru',{minimumFractionDigits:d||2,maximumFractionDigits:d||2}):p.toFixed(d||4)}
function src(s){return (CI[s]||'📍')+' '+(CL[s]||s.toUpperCase())}
function render(){
  const b=document.getElementById('sb3');
  if(!sigs.length){b.innerHTML='<div class="empty"><div class="spin"></div><div>Мониторю рынок... сигналов пока нет</div><div style="font-size:11px;margin-top:4px">Жду расхождение ≥ '+0.3+'% после комиссий</div></div>';return}
  b.innerHTML=sigs.map((s,i)=>`<div class="sr ${i===0?'new':''}" onclick="sd(${i})">
    <div class="pair">${s.pair}</div>
    <div class="sc"><div class="sn">${src(s.buy_source)}</div><div class="sp">${fp(s.buy_ask)}</div></div>
    <div class="sc"><div class="sn">${src(s.sell_source)}</div><div class="sp">${fp(s.sell_bid)}</div></div>
    <div class="spv ${s.gross_spread_pct<0.8?'w':''}">+${s.gross_spread_pct.toFixed(3)}%</div>
    <div class="nv">+${s.net_spread_pct.toFixed(3)}%</div>
    <div class="pv">$${Math.round(s.max_size_usd).toLocaleString('ru')}</div>
    <div class="tv">${ft(s.timestamp)}</div>
  </div>`).join('');
}
function rh(){
  const e=document.getElementById('hb');
  if(!hist.length){e.innerHTML='<div style="padding:16px;text-align:center;color:var(--muted);font-size:12px">Пока пусто</div>';return}
  e.innerHTML=hist.slice(0,30).map(h=>`<div class="hr"><span>${h.pair}</span><span style="color:var(--green)">+${h.gross_spread_pct.toFixed(2)}%</span><span style="color:var(--muted)">+${h.net_spread_pct.toFixed(2)}%</span><span style="color:var(--muted);text-align:right">${ft(h.timestamp)}</span></div>`).join('');
}
function sd(i){
  const s=sigs[i];if(!s)return;
  const sym=s.pair.split('/')[0];
  const bn=CL[s.buy_source]||s.buy_source,sn=CL[s.sell_source]||s.sell_source;
  const tbl=(s.size_table||[]).filter(r=>r.size_usd>50).map(r=>`<tr><td>$${Math.round(r.size_usd).toLocaleString('ru')}</td><td class="pos">+$${r.gross_usd.toFixed(1)}</td><td class="neg">-$${r.fees_usd.toFixed(1)}</td><td class="${r.net_usd>=0?'pos':'neg'}">${r.net_usd>=0?'+':''}$${r.net_usd.toFixed(1)}</td></tr>`).join('');
  document.getElementById('pb2').innerHTML=`<div class="pt"><span>📊 ${s.pair} — Арбитраж</span><span class="pc" onclick="cp()">✕</span></div>
    <div class="rs"><div class="rn">1</div><div class="rt">Купи <strong>${sym}</strong> на <strong>${bn}</strong><br>по цене <code>${fp(s.buy_ask)} USDT</code></div></div>
    <div class="rs"><div class="rn">2</div><div class="rt">Одновременно продай <strong>${sym}</strong> на <strong>${sn}</strong><br>по цене <code>${fp(s.sell_bid)} USDT</code></div></div>
    <div class="rs"><div class="rn">⚡</div><div class="rt"><strong>Важно:</strong> нужен баланс на ОБЕИХ биржах заранее.<br>Исполнять одновременно — не ждать!</div></div>
    <hr class="dv"><div style="margin-bottom:8px;font-size:11px;color:var(--muted);font-family:monospace">РАСЧЁТ ПРИБЫЛИ</div>
    <table class="ptbl"><tr><th>Объём</th><th>Gross</th><th>Комиссии</th><th>Net прибыль</th></tr>${tbl}</table>
    <hr class="dv"><div style="font-size:11px;color:var(--muted);font-family:monospace">Gross: +${s.gross_spread_pct.toFixed(3)}% | Net: +${s.net_spread_pct.toFixed(3)}% | ${ft(s.timestamp)}</div>`;
  document.getElementById('pop').classList.add('show');
}
function cp(){document.getElementById('pop').classList.remove('show')}
let fc=0;
async function poll(){
  try{
    const r=await fetch('/api/state',{signal:AbortSignal.timeout(5000)});
    if(!r.ok)throw new Error(r.status);
    const d=await r.json();
    fc=0;
    document.getElementById('conn').textContent='● ONLINE';
    document.getElementById('conn').className='';
    document.getElementById('cyc').textContent=d.cycle||0;
    document.getElementById('upd').textContent=ft(d.timestamp||Date.now()/1000);
    document.getElementById('sq').textContent=d.quotes_count||0;
    document.getElementById('ss2').textContent=(d.sources||[]).length+' бирж';
    const ns=d.signals||[];
    if(ns.length){sigs=ns;tot+=ns.length;ns.forEach(s=>{hist.unshift(s);if(s.net_spread_pct>best){best=s.net_spread_pct;bestp=s.pair;}});hist=hist.slice(0,200);}
    render();rh();
    const pg=document.getElementById('pg2');
    pg.innerHTML=(d.sources||[]).map(s=>`<div class="pr"><div class="en"><div class="ed"></div>${CI[s.name]||'📍'} ${CL[s.name]||s.name}</div><div class="ep">${s.price?s.price.toLocaleString('ru',{minimumFractionDigits:2,maximumFractionDigits:2}):'—'}</div></div>`).join('');
    document.getElementById('sbo').textContent=(d.sources||[]).length+' online';
    document.getElementById('st').textContent=tot;
    document.getElementById('sb2').textContent=best?'+'+best.toFixed(2)+'%':'—';
    document.getElementById('sbp').textContent=bestp||'за сегодня';
    if(sigs[0])document.getElementById('spr').textContent='+$'+sigs[0].expected_profit_usd.toFixed(1);
  }catch(e){
    fc++;
    if(fc>2){const c=document.getElementById('conn');c.textContent='● OFFLINE';c.className='off';}
  }
}
poll();setInterval(poll,3000);
</script></body></html>"""

async def handle_dash(req):
    return web.Response(text=DASHBOARD_HTML, content_type="text/html")

async def handle_api(req):
    return web.Response(
        text=json.dumps(STATE, ensure_ascii=False, default=str),
        content_type="application/json",
        headers={"Access-Control-Allow-Origin": "*"},
    )

async def handle_health(req):
    return web.Response(text="ok")

async def start_server(port):
    app = web.Application()
    app.router.add_get("/",          handle_dash)
    app.router.add_get("/api/state", handle_api)
    app.router.add_get("/health",    handle_health)
    runner = web.AppRunner(app)
    await runner.setup()
    await web.TCPSite(runner, "0.0.0.0", port).start()
    logger.info(f"[WEB] http://0.0.0.0:{port}")
    return runner

# ════════════════════════════════════════════
#  ГЛАВНЫЙ ЦИКЛ
# ════════════════════════════════════════════
async def main():
    port = int(os.environ.get("PORT", 8080))
    logger.info("=" * 50)
    logger.info("  ARB Monitor | один файл | CEX/CEX")
    logger.info("=" * 50)

    runner = await start_server(port)
    cex    = CexFetcher()
    tg     = TgBot()
    await tg.startup()

    cycle = 0
    try:
        while True:
            cycle += 1
            t0 = asyncio.get_event_loop().time()

            quotes  = await cex.fetch_all(WATCH_PAIRS)
            signals = find_signals(quotes)
            update_state(signals, quotes)

            if signals:
                await tg.send_signals(signals)

            elapsed = asyncio.get_event_loop().time() - t0
            logger.info(f"Цикл {cycle:4d} | котировок {len(quotes):3d} | сигналов {len(signals):2d} | {elapsed:.1f}с")
            await asyncio.sleep(max(0, FETCH_INTERVAL_S - elapsed))

    except KeyboardInterrupt:
        logger.info("Остановка")
    finally:
        await cex.close()
        await tg.close()
        await runner.cleanup()

if __name__ == "__main__":
    if sys.platform == "win32":
        asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())
    asyncio.run(main())
