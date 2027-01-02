import os
import time
import logging
import asyncio
import threading
from contextlib import contextmanager
from datetime import datetime
from zoneinfo import ZoneInfo
import ccxt
from concurrent.futures import ThreadPoolExecutor, as_completed, wait
import requests
from telegram import Update, InlineKeyboardButton, InlineKeyboardMarkup
from telegram.error import BadRequest
from telegram.ext import Application, CommandHandler, CallbackQueryHandler, MessageHandler, ContextTypes, filters

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("crypto-scanner")

BOT_TOKEN = os.getenv("BOT_TOKEN")
if not BOT_TOKEN:
    raise RuntimeError("Set BOT_TOKEN in the hosting service environment variables.")

CG_URL = "https://api.coingecko.com/api/v3/coins/markets"
COINS = []
COINS_AT = 0
COIN_TTL = 300
COIN_SOURCE = "не загружен"
EXCHANGE_IDS = [
    "binance", "bybit", "okx", "kucoin", "gateio", "mexc", "bitget", "htx",
    "kraken", "coinbase", "cryptocom", "bitstamp", "gemini", "bitfinex",
    "poloniex", "bitmart", "bingx", "whitebit", "coinex", "ascendex",
    "lbank", "xt", "phemex", "woo", "hashkey", "toobit", "bitrue",
    "biconomy", "bitvavo", "bitpanda", "exmo", "cex", "btcmarkets",
    "independentreserve", "upbit", "bithumb", "bitbank", "bitflyer",
]
STABLE_QUOTES = ("USDT", "USDC", "USD")
exchange_blocked_until = {}
exchange_blocked_lock = threading.Lock()
market_scan_lock = threading.Lock()

def load_coins_from_coingecko():
    result = []
    for page in range(1, 8):
        response = requests.get(
            CG_URL,
            params={"vs_currency": "usd", "order": "market_cap_desc", "per_page": 100,
                    "page": page, "sparkline": "false"},
            timeout=20,
            headers={"accept": "application/json", "user-agent": "crypto-scanner-700/1.0"}
        )
        if response.status_code == 429:
            raise requests.HTTPError("CoinGecko rate limit (429)", response=response)
        response.raise_for_status()
        batch = response.json()
        if not batch:
            break
        result.extend(batch)
        time.sleep(2)
    return result[:700]


def load_coins_from_coinpaprika():
    url = "https://api.coinpaprika.com/v1/tickers"
    response = requests.get(url, params={"quotes": "USD"}, timeout=30,
                            headers={"user-agent": "crypto-scanner-700/1.0"})
    response.raise_for_status()
    result = []
    for item in response.json():
        quotes = item.get("quotes", {}).get("USD", {})
        rank = item.get("rank")
        price = quotes.get("price")
        if not rank or not price:
            continue
        result.append({
            "id": item.get("id"),
            "name": item.get("name", "Unknown"),
            "symbol": item.get("symbol", ""),
            "market_cap_rank": rank,
            "current_price": price,
            "price_change_percentage_24h": quotes.get("percent_change_24h"),
            "market_cap": quotes.get("market_cap", 0),
        })
    result.sort(key=lambda coin: coin["market_cap_rank"])
    return result[:700]


def load_coins(force=False):
    global COINS, COINS_AT, COIN_SOURCE
    if COINS and not force and time.time() - COINS_AT < COIN_TTL:
        return COINS

    # CoinPaprika supplies the ranked ticker list in one request; use it first
    # to avoid seven sequential CoinGecko requests and their built-in delays.
    try:
        result = load_coins_from_coinpaprika()
        source = "CoinPaprika"
    except Exception as primary_error:
        log.warning("CoinPaprika unavailable (%s); trying CoinGecko", primary_error)
        try:
            result = load_coins_from_coingecko()
            source = "CoinGecko"
        except Exception:
            log.exception("Both CoinPaprika and CoinGecko failed")
            # Keep the last good in-memory snapshot rather than replacing it with nothing.
            if COINS:
                log.warning("Using stale cached coin list")
                return COINS
            raise

    COINS = result[:700]
    COINS_AT = time.time()
    COIN_SOURCE = source
    log.info("Loaded %s coins from %s", len(COINS), source)
    return COINS

# Public spot best-bid/best-ask adapters. No API keys and no CCXT market-catalog loading.
# This is an expandable registry: only endpoints that return real quotes count as live.
LIVE_REST_EXCHANGES = EXCHANGE_IDS
LIVE_REST_TIMEOUT = 3.5
market_scan_lock = threading.Lock()
market_price_cache = {}
MARKET_CACHE_TTL = 15
TOP10_CACHE = None
TOP10_CACHE_AT = 0
TOP10_CACHE_TTL = 60
MIN_MARKET_CAP_USD = 1_000_000
TOP10_SCAN_LOCK = threading.Lock()

@contextmanager
def scan_lock_timeout(lock, timeout):
    if not lock.acquire(timeout=timeout):
        raise TimeoutError("Предыдущее сканирование ещё выполняется. Повтори через 5 секунд.")
    try:
        yield
    finally:
        lock.release()


def _rest_ticker(exchange_id, base):
    headers = {"User-Agent": "crypto-scanner-700/1.0", "Accept": "application/json"}
    for quote in ("USDT", "USDC", "USD"):
        try:
            bid = ask = 0.0
            symbol = f"{base}/{quote}"
            if exchange_id == "binance":
                r = requests.get("https://api.binance.com/api/v3/ticker/bookTicker",
                                 params={"symbol": f"{base}{quote}"}, headers=headers, timeout=LIVE_REST_TIMEOUT)
                if r.status_code in (403, 451):
                    return None
                if r.status_code == 400:
                    continue
                if r.status_code in (400, 404, 422):
                    continue
                if r.status_code in (403, 451):
                    log.warning("Exchange %s blocked for %s/%s (HTTP %s)", exchange_id, base, quote, r.status_code)
                    return None
                r.raise_for_status()
                row = r.json()
                bid, ask = float(row.get("bidPrice") or 0), float(row.get("askPrice") or 0)
            elif exchange_id == "bybit":
                r = requests.get("https://api.bybit.com/v5/market/tickers",
                                 params={"category": "spot", "symbol": f"{base}{quote}"},
                                 headers=headers, timeout=LIVE_REST_TIMEOUT)
                if r.status_code in (403, 451):
                    return None
                if r.status_code in (400, 404, 422):
                    continue
                if r.status_code in (403, 451):
                    log.warning("Exchange %s blocked for %s/%s (HTTP %s)", exchange_id, base, quote, r.status_code)
                    return None
                r.raise_for_status()
                rows = (r.json().get("result") or {}).get("list") or []
                if not rows:
                    continue
                bid, ask = float(rows[0].get("bid1Price") or 0), float(rows[0].get("ask1Price") or 0)
            elif exchange_id == "okx":
                r = requests.get("https://www.okx.com/api/v5/market/ticker",
                                 params={"instId": f"{base}-{quote}"}, headers=headers, timeout=LIVE_REST_TIMEOUT)
                if r.status_code in (400, 404, 422):
                    continue
                if r.status_code in (403, 451):
                    log.warning("Exchange %s blocked for %s/%s (HTTP %s)", exchange_id, base, quote, r.status_code)
                    return None
                r.raise_for_status()
                rows = r.json().get("data") or []
                if not rows:
                    continue
                bid, ask = float(rows[0].get("bidPx") or 0), float(rows[0].get("askPx") or 0)
            elif exchange_id == "kucoin":
                r = requests.get("https://api.kucoin.com/api/v1/market/orderbook/level1",
                                 params={"symbol": f"{base}-{quote}"}, headers=headers, timeout=LIVE_REST_TIMEOUT)
                if r.status_code in (403, 451):
                    return None
                if r.status_code in (400, 404, 422):
                    continue
                if r.status_code in (403, 451):
                    log.warning("Exchange %s blocked for %s/%s (HTTP %s)", exchange_id, base, quote, r.status_code)
                    return None
                r.raise_for_status()
                row = r.json().get("data") or {}
                bid, ask = float(row.get("bestBid") or 0), float(row.get("bestAsk") or 0)
            elif exchange_id == "gateio":
                r = requests.get("https://api.gateio.ws/api/v4/spot/tickers",
                                 params={"currency_pair": f"{base}_{quote}"}, headers=headers, timeout=LIVE_REST_TIMEOUT)
                if r.status_code in (400, 404, 422):
                    continue
                if r.status_code in (403, 451):
                    log.warning("Exchange %s blocked for %s/%s (HTTP %s)", exchange_id, base, quote, r.status_code)
                    return None
                r.raise_for_status()
                rows = r.json()
                if not rows:
                    continue
                bid, ask = float(rows[0].get("highest_bid") or 0), float(rows[0].get("lowest_ask") or 0)
            elif exchange_id == "mexc":
                r = requests.get("https://api.mexc.com/api/v3/ticker/bookTicker",
                                 params={"symbol": f"{base}{quote}"}, headers=headers, timeout=LIVE_REST_TIMEOUT)
                if r.status_code == 400:
                    continue
                if r.status_code in (400, 404, 422):
                    continue
                if r.status_code in (403, 451):
                    log.warning("Exchange %s blocked for %s/%s (HTTP %s)", exchange_id, base, quote, r.status_code)
                    return None
                r.raise_for_status()
                row = r.json()
                bid, ask = float(row.get("bidPrice") or 0), float(row.get("askPrice") or 0)
            elif exchange_id == "bitget":
                r = requests.get("https://api.bitget.com/api/v2/spot/market/tickers",
                                 params={"symbol": f"{base}{quote}"}, headers=headers, timeout=LIVE_REST_TIMEOUT)
                if r.status_code in (400, 404, 422):
                    continue
                if r.status_code in (403, 451):
                    log.warning("Exchange %s blocked for %s/%s (HTTP %s)", exchange_id, base, quote, r.status_code)
                    return None
                r.raise_for_status()
                rows = r.json().get("data") or []
                if not rows:
                    continue
                bid, ask = float(rows[0].get("bidPr") or 0), float(rows[0].get("askPr") or 0)
            elif exchange_id == "htx":
                r = requests.get("https://api.huobi.pro/market/detail/merged",
                                 params={"symbol": f"{base}{quote}".lower()}, headers=headers, timeout=LIVE_REST_TIMEOUT)
                if r.status_code in (400, 404, 422):
                    continue
                if r.status_code in (403, 451):
                    log.warning("Exchange %s blocked for %s/%s (HTTP %s)", exchange_id, base, quote, r.status_code)
                    return None
                r.raise_for_status()
                tick = r.json().get("tick") or {}
                bid, ask = float((tick.get("bid") or [0])[0]), float((tick.get("ask") or [0])[0])
            elif exchange_id == "coinbase":
                r = requests.get(f"https://api.exchange.coinbase.com/products/{base}-{quote}/ticker",
                                 headers=headers, timeout=LIVE_REST_TIMEOUT)
                if r.status_code == 404:
                    continue
                if r.status_code in (400, 404, 422):
                    continue
                if r.status_code in (403, 451):
                    log.warning("Exchange %s blocked for %s/%s (HTTP %s)", exchange_id, base, quote, r.status_code)
                    return None
                r.raise_for_status()
                row = r.json()
                bid, ask = float(row.get("bid") or 0), float(row.get("ask") or 0)
            elif exchange_id == "kraken":
                r = requests.get("https://api.kraken.com/0/public/Ticker",
                                 params={"pair": f"{base}{quote}"}, headers=headers, timeout=LIVE_REST_TIMEOUT)
                if r.status_code == 400:
                    continue
                if r.status_code in (400, 404, 422):
                    continue
                if r.status_code in (403, 451):
                    log.warning("Exchange %s blocked for %s/%s (HTTP %s)", exchange_id, base, quote, r.status_code)
                    return None
                r.raise_for_status()
                data = r.json().get("result") or {}
                if not data:
                    continue
                row = next(iter(data.values()))
                bid, ask = float((row.get("b") or [0])[0]), float((row.get("a") or [0])[0])
            elif exchange_id == "bitstamp":
                pair = f"{base}{quote}".lower()
                r = requests.get(f"https://www.bitstamp.net/api/v2/order_book/{pair}/",
                                 headers=headers, timeout=LIVE_REST_TIMEOUT)
                if r.status_code == 404:
                    continue
                if r.status_code in (400, 404, 422):
                    continue
                if r.status_code in (403, 451):
                    log.warning("Exchange %s blocked for %s/%s (HTTP %s)", exchange_id, base, quote, r.status_code)
                    return None
                r.raise_for_status()
                data = r.json()
                bid = float((data.get("bids") or [[0]])[0][0])
                ask = float((data.get("asks") or [[0]])[0][0])
            elif exchange_id == "whitebit":
                r = requests.get("https://whitebit.com/api/v4/public/ticker",
                                 params={"market": f"{base}_{quote}"}, headers=headers, timeout=LIVE_REST_TIMEOUT)
                if r.status_code == 404:
                    continue
                if r.status_code in (400, 404, 422):
                    continue
                if r.status_code in (403, 451):
                    log.warning("Exchange %s blocked for %s/%s (HTTP %s)", exchange_id, base, quote, r.status_code)
                    return None
                r.raise_for_status()
                row = r.json() if isinstance(r.json(), dict) else {}
                bid, ask = float(row.get("highestBid") or 0), float(row.get("lowestAsk") or 0)
            elif exchange_id == "cryptocom":
                r = requests.get("https://api.crypto.com/exchange/v1/public/get-ticker",
                                 params={"instrument_name": f"{base}_{quote}"}, headers=headers, timeout=LIVE_REST_TIMEOUT)
                if r.status_code in (400, 404, 422):
                    continue
                if r.status_code in (403, 451):
                    log.warning("Exchange %s blocked for %s/%s (HTTP %s)", exchange_id, base, quote, r.status_code)
                    return None
                r.raise_for_status()
                rows = (r.json().get("result") or {}).get("data") or []
                if not rows:
                    continue
                bid, ask = float(rows[0].get("b") or 0), float(rows[0].get("k") or 0)
            elif exchange_id == "bingx":
                r = requests.get("https://open-api.bingx.com/openApi/spot/v1/ticker/bookTicker",
                                 params={"symbol": f"{base}-{quote}"}, headers=headers, timeout=LIVE_REST_TIMEOUT)
                if r.status_code in (400, 404, 422):
                    continue
                if r.status_code in (403, 451):
                    log.warning("Exchange %s blocked for %s/%s (HTTP %s)", exchange_id, base, quote, r.status_code)
                    return None
                r.raise_for_status()
                payload = r.json()
                row = payload.get("data") or {}
                if isinstance(row, list):
                    row = row[0] if row else {}
                bid, ask = float(row.get("bidPrice") or 0), float(row.get("askPrice") or 0)
            elif exchange_id == "bitrue":
                r = requests.get("https://www.bitrue.com/api/v1/ticker/bookTicker",
                                 params={"symbol": f"{base}{quote}"}, headers=headers, timeout=LIVE_REST_TIMEOUT)
                if r.status_code in (400, 404, 422):
                    continue
                if r.status_code in (403, 451):
                    log.warning("Exchange %s blocked for %s/%s (HTTP %s)", exchange_id, base, quote, r.status_code)
                    return None
                r.raise_for_status()
                row = r.json()
                bid, ask = float(row.get("bidPrice") or 0), float(row.get("askPrice") or 0)
            elif exchange_id == "bitvavo":
                r = requests.get(f"https://api.bitvavo.com/v2/{base}-{quote}/book",
                                 params={"depth": 1}, headers=headers, timeout=LIVE_REST_TIMEOUT)
                if r.status_code == 404:
                    continue
                if r.status_code in (400, 404, 422):
                    continue
                if r.status_code in (403, 451):
                    log.warning("Exchange %s blocked for %s/%s (HTTP %s)", exchange_id, base, quote, r.status_code)
                    return None
                r.raise_for_status()
                row = r.json()
                bid = float((row.get("bids") or [[0]])[0][0])
                ask = float((row.get("asks") or [[0]])[0][0])
            elif exchange_id == "bitfinex":
                pair = f"t{base}:{quote}" if quote != "USD" else f"t{base}USD"
                r = requests.get(f"https://api-pub.bitfinex.com/v2/ticker/{pair}",
                                 headers=headers, timeout=LIVE_REST_TIMEOUT)
                if r.status_code == 404:
                    continue
                if r.status_code in (400, 404, 422):
                    continue
                if r.status_code in (403, 451):
                    log.warning("Exchange %s blocked for %s/%s (HTTP %s)", exchange_id, base, quote, r.status_code)
                    return None
                r.raise_for_status()
                row = r.json()
                bid, ask = float(row[0]), float(row[2])
            elif exchange_id == "poloniex":
                r = requests.get(f"https://api.poloniex.com/markets/{base}_{quote}/orderBook",
                                 params={"limit": 1}, headers=headers, timeout=LIVE_REST_TIMEOUT)
                if r.status_code == 404:
                    continue
                if r.status_code in (400, 404, 422):
                    continue
                if r.status_code in (403, 451):
                    log.warning("Exchange %s blocked for %s/%s (HTTP %s)", exchange_id, base, quote, r.status_code)
                    return None
                r.raise_for_status()
                row = r.json()
                bid = float((row.get(" bids") or row.get("bids") or [[0]])[0][0])
                ask = float((row.get("asks") or [[0]])[0][0])
            elif exchange_id == "phemex":
                r = requests.get("https://api.phemex.com/md/v2/orderbook",
                                 params={"symbol": f"s{base}{quote}"}, headers=headers, timeout=LIVE_REST_TIMEOUT)
                if r.status_code in (400, 404, 422):
                    continue
                if r.status_code in (403, 451):
                    log.warning("Exchange %s blocked for %s/%s (HTTP %s)", exchange_id, base, quote, r.status_code)
                    return None
                r.raise_for_status()
                row = (r.json().get("result") or {})
                book = row.get("book") or row
                bid = float((book.get("bids") or [[0]])[0][0])
                ask = float((book.get("asks") or [[0]])[0][0])
            elif exchange_id == "bitmart":
                r = requests.get("https://api-cloud.bitmart.com/spot/quotation/v3/books",
                                 params={"symbol": f"{base}_{quote}", "limit": 1},
                                 headers=headers, timeout=LIVE_REST_TIMEOUT)
                if r.status_code in (400, 404, 422):
                    continue
                if r.status_code in (403, 451):
                    log.warning("Exchange %s blocked for %s/%s (HTTP %s)", exchange_id, base, quote, r.status_code)
                    return None
                r.raise_for_status()
                row = r.json().get("data") or {}
                bid = float((row.get("bids") or [[0]])[0][0])
                ask = float((row.get("asks") or [[0]])[0][0])
            elif exchange_id == "coinex":
                r = requests.get("https://api.coinex.com/v2/spot/depth",
                                 params={"market": f"{base}{quote}", "limit": 1, "interval": "0"},
                                 headers=headers, timeout=LIVE_REST_TIMEOUT)
                if r.status_code in (400, 404, 422):
                    continue
                if r.status_code in (403, 451):
                    log.warning("Exchange %s blocked for %s/%s (HTTP %s)", exchange_id, base, quote, r.status_code)
                    return None
                r.raise_for_status()
                row = (r.json().get("data") or {}).get("depth") or {}
                bid = float((row.get("bids") or [[0]])[0][0])
                ask = float((row.get("asks") or [[0]])[0][0])
            elif exchange_id == "lbank":
                r = requests.get("https://api.lbkex.com/v2/depth.do",
                                 params={"symbol": f"{base.lower()}_{quote.lower()}", "size": 1},
                                 headers=headers, timeout=LIVE_REST_TIMEOUT)
                if r.status_code in (400, 404, 422):
                    continue
                if r.status_code in (403, 451):
                    log.warning("Exchange %s blocked for %s/%s (HTTP %s)", exchange_id, base, quote, r.status_code)
                    return None
                r.raise_for_status()
                row = (r.json().get("data") or {})
                bid = float((row.get("bids") or [[0]])[0][0])
                ask = float((row.get("asks") or [[0]])[0][0])
            if bid > 0 and ask > 0 and ask >= bid:
                return (exchange_id, symbol, bid, ask, quote)
        except requests.RequestException as exc:
            log.warning("Exchange %s unavailable for %s/%s: %s", exchange_id, base, quote, str(exc)[:100])
            break
        except (ValueError, TypeError, KeyError, IndexError, StopIteration) as exc:
            log.warning("Invalid response from %s for %s/%s: %s", exchange_id, base, quote, str(exc)[:100])
            break
    return None


def market_prices(base):
    now = time.time()
    cached = market_price_cache.get(base)
    if cached and now - cached[0] < MARKET_CACHE_TTL:
        return cached[1]
    with market_scan_lock:
        now = time.time()
        cached = market_price_cache.get(base)
        if cached and now - cached[0] < MARKET_CACHE_TTL:
            return cached[1]
        with ThreadPoolExecutor(max_workers=11) as pool:
            results = list(pool.map(lambda exchange: _rest_ticker(exchange, base), LIVE_REST_EXCHANGES))
        rows = [row for row in results if row is not None]
        live_ids = {row[0] for row in rows}
        statuses = {
            exchange: ("✅ котировка получена" if exchange in live_ids
                       else "⚠️ нет доступной котировки для пары; проверь API/регион/листинг")
            for exchange in LIVE_REST_EXCHANGES
        }
        snapshot = {"rows": rows, "statuses": statuses}
        market_price_cache[base] = (time.time(), snapshot)
        if len(market_price_cache) > 50:
            for old_key in sorted(market_price_cache, key=lambda key: market_price_cache[key][0])[:25]:
                market_price_cache.pop(old_key, None)
        log.info("Spot scan %s: %s/%s exchanges returned valid bid/ask", base, len(rows), len(LIVE_REST_EXCHANGES))
        return snapshot


def fmt_price(value):
    if value >= 1000:
        return f"${value:,.2f}"
    if value >= 1:
        return f"${value:.4f}"
    return f"${value:.8f}".rstrip("0").rstrip(".")


def _fetch_exchange_bulk(exchange_id, wanted_bases):
    """Fetch only relevant stable-quote spot markets in small public API batches."""
    exchange_class = getattr(ccxt, exchange_id, None)
    if exchange_class is None:
        return exchange_id, []
    client = None
    try:
        client = exchange_class({
            "enableRateLimit": True,
            "timeout": 10000,
            "maxRetriesOnFailure": 0,
            "options": {"defaultType": "spot"},
        })
        client.load_markets()

        # Never request every ticker on an exchange: several APIs generate
        # enormous URLs or default to non-USD quote markets (e.g. BTC/KRW).
        # Select only active spot pairs whose base is in TOP-700 and whose
        # quote is one of the explicitly comparable stable/fiat currencies.
        symbols = []
        for symbol, market in client.markets.items():
            if not market or not market.get("spot") or market.get("active") is False:
                continue
            base = str(market.get("base") or "").upper()
            quote = str(market.get("quote") or "").upper()
            if base in wanted_bases and quote in STABLE_QUOTES:
                symbols.append(symbol)

        if not symbols or not client.has.get("fetchTickers"):
            return exchange_id, []

        found = []
        # Respect stricter public API limits on CEX.IO. Crypto.com CCXT only
        # accepts one symbol per fetch_tickers call; do not fan out hundreds of
        # single-symbol requests in a public scan.
        batch_size = 20 if exchange_id == "cex" else 40
        if exchange_id == "cryptocom":
            log.info("Exchange cryptocom skipped: CCXT adapter does not support safe bulk spot tickers")
            return exchange_id, []
        for offset in range(0, len(symbols), batch_size):
            batch = symbols[offset:offset + batch_size]
            try:
                tickers = client.fetch_tickers(batch)
                if exchange_id == "cex" and offset + batch_size < len(symbols):
                    time.sleep(2.0)
            except TypeError as exc:
                # Never fall back to an unbounded fetch_tickers() call.
                log.warning("Exchange %s does not support bounded ticker batches: %s",
                            exchange_id, str(exc)[:120])
                continue
            except Exception as exc:
                message = str(exc)[:120]
                log.warning("Ticker batch failed on %s (%s/%s): %s",
                            exchange_id, offset + 1, len(symbols), message)
                # A hard rate-limit response means the venue is throttling this
                # IP. Stop this venue's scan instead of hammering it with more calls.
                if "rate limit" in message.lower() or "too many requests" in message.lower() or "429" in message:
                    log.warning("Exchange %s scan stopped early due to rate limiting", exchange_id)
                    break
                continue

            for symbol, ticker in (tickers or {}).items():
                market = client.markets.get(symbol) or {}
                if not market or not market.get("spot") or market.get("active") is False:
                    continue
                base = str(market.get("base") or "").upper()
                quote = str(market.get("quote") or "").upper()
                if base not in wanted_bases or quote not in STABLE_QUOTES:
                    continue
                try:
                    bid = float(ticker.get("bid") or 0)
                    ask = float(ticker.get("ask") or 0)
                except (TypeError, ValueError):
                    continue
                if bid > 0 and ask > 0 and ask >= bid:
                    found.append((base, quote, exchange_id, bid, ask))

        log.info("Exchange %s: requested %s relevant pairs, received %s valid quotes",
                 exchange_id, len(symbols), len(found))
        return exchange_id, found
    except Exception as exc:
        log.warning("Bulk ticker scan failed on %s: %s", exchange_id, str(exc)[:160])
        return exchange_id, []
    finally:
        if client is not None:
            try:
                client.close()
            except Exception:
                pass


def scan_top10_sync(coins, force=False):
    """Scan the TOP-700 with one bulk ticker request per exchange, not per coin."""
    global TOP10_CACHE, TOP10_CACHE_AT
    now = time.time()
    if not force and TOP10_CACHE is not None and now - TOP10_CACHE_AT < TOP10_CACHE_TTL:
        return TOP10_CACHE

    with scan_lock_timeout(TOP10_SCAN_LOCK, 2):
        now = time.time()
        if not force and TOP10_CACHE is not None and now - TOP10_CACHE_AT < TOP10_CACHE_TTL:
            return TOP10_CACHE

        # Include every coin in the requested TOP-700 list; do not silently
        # remove lower-cap assets. Keep all same-symbol references to avoid
        # validating an exchange ticker against the wrong project.
        # Exchange APIs expose symbols, not globally unique project IDs.
        # Ambiguous symbols are excluded to avoid mixing wrapped/bridged assets.
        symbol_groups = {}
        for coin in coins:
            symbol = str(coin.get("symbol") or "").strip().upper()
            price = float(coin.get("current_price") or 0)
            market_cap = float(coin.get("market_cap") or 0)
            if symbol and price > 0 and market_cap >= MIN_MARKET_CAP_USD:
                symbol_groups.setdefault(symbol, []).append(coin)

        ambiguous_symbols = {
            symbol: entries for symbol, entries in symbol_groups.items()
            if len(entries) != 1
        }
        excluded_name_markers = (
            "wrapped", "bridged", "binance-peg", "wormhole", "portal",
            "staked", "liquid staked", "tokenized", "synthetic",
        )
        eligible_coins = {}
        for symbol, entries in symbol_groups.items():
            if len(entries) != 1:
                continue
            coin = entries[0]
            name = str(coin.get("name") or "").lower()
            if any(marker in name for marker in excluded_name_markers):
                continue
            eligible_coins[symbol] = coin

        wanted = set(eligible_coins)
        log.info(
            "Arbitrage identity filter: %s unique symbols enabled; %s ambiguous symbols excluded",
            len(wanted), len(ambiguous_symbols)
        )
        all_quotes = []
        successful = 0
        # Never let a slow or region-blocked exchange hold the user's scan hostage.
        # Each venue gets short HTTP timeouts; return partial results after a hard deadline.
        scan_started = time.monotonic()
        pool = ThreadPoolExecutor(max_workers=min(20, len(LIVE_REST_EXCHANGES)))
        futures = {pool.submit(_fetch_exchange_bulk, exchange, wanted): exchange
                   for exchange in LIVE_REST_EXCHANGES}
        # Allow all configured venues time to load markets and return bounded batches.
        done, pending = wait(futures, timeout=52)
        for future in done:
            try:
                exchange, rows = future.result()
                if rows:
                    successful += 1
                    all_quotes.extend(rows)
            except Exception as exc:
                log.warning("Exchange scan task failed: %s", str(exc)[:120])
        timed_out = [futures[future] for future in pending]
        for future in pending:
            future.cancel()
        # Do not wait for unfinished public API calls; their results are intentionally
        # excluded from this snapshot and the next scan can retry them.
        pool.shutdown(wait=False, cancel_futures=True)
        if timed_out:
            log.warning("TOP-700 scan deadline reached: skipped slow exchanges: %s",
                        ", ".join(timed_out))
        log.info("TOP-700 exchange collection finished in %.1fs; successful=%s/%s; timed_out=%s",
                 time.monotonic() - scan_started, successful, len(LIVE_REST_EXCHANGES), len(timed_out))

        # Same ticker does not always mean the same asset. Reject quotes that
        # differ materially from the TOP-700 reference price before comparing venues.
        # USD, USDT and USDC are kept separate and never mixed.
        grouped = {}
        for base, quote, exchange, bid, ask in all_quotes:
            reference_coin = eligible_coins.get(base)
            references = [float(reference_coin.get("current_price") or 0)] if reference_coin else []
            if not references or bid <= 0 or ask <= 0 or ask < bid:
                continue
            # Validate the quote midpoint against the reference price.
            # Checking bid and ask independently incorrectly rejects legitimate
            # wide-spread books whose midpoint still matches the same asset.
            midpoint = (bid + ask) / 2
            if not any(abs(midpoint / ref - 1) <= 0.08
                       for ref in references if ref > 0):
                nearest_reference = min(
                    (ref for ref in references if ref > 0),
                    key=lambda ref: abs(bid / ref - 1) + abs(ask / ref - 1),
                    default=0.0,
                )
                log.info(
                    "Rejected suspicious ticker mapping %s %s on %s: bid %.10g ask %.10g nearest_reference %.10g",
                    base, quote, exchange, bid, ask, nearest_reference
                )
                continue
            grouped.setdefault((base, quote), []).append((exchange, bid, ask))

        ranked = []
        for (base, quote), quotes in grouped.items():
            if len(quotes) < 2:
                continue
            # Compare only routes between different exchanges. The cheapest ask
            # and highest bid can belong to the same venue; skipping that pair
            # must not hide the next-best valid cross-exchange opportunity.
            for buy in quotes:
                if buy[2] <= 0:
                    continue
                for sell in quotes:
                    if buy[0] == sell[0]:
                        continue
                    spread = (sell[1] / buy[2] - 1) * 100
                    if 0.05 <= spread <= 15.0:
                        ranked.append({
                            "base": base, "quote": quote, "buy_exchange": buy[0],
                            "buy_ask": buy[2], "sell_exchange": sell[0],
                            "sell_bid": sell[1], "spread": spread,
                        })

        # Return ten distinct coins, each represented by its single best
        # verified cross-exchange route. This makes the TOP-10 a coin ranking.
        ranked.sort(key=lambda item: item["spread"], reverse=True)
        result = []
        seen_coins = set()
        for item in ranked:
            if item["base"] in seen_coins:
                continue
            seen_coins.add(item["base"])
            result.append(item)
            if len(result) == 10:
                break
        snapshot = {
            "rows": result,
            "successful_exchanges": successful,
            "total_exchanges": len(LIVE_REST_EXCHANGES),
            "matched_markets": len(all_quotes),
            "timestamp": datetime.now(ZoneInfo("Europe/Kyiv")).strftime("%d.%m.%Y %H:%M:%S"),
            "coin_count": len(coins),
            "eligible_coin_count": len(eligible_coins),
            "min_market_cap_usd": MIN_MARKET_CAP_USD,
            "scan_seconds": round(time.monotonic() - scan_started, 1),
        }
        TOP10_CACHE = snapshot
        TOP10_CACHE_AT = time.time()
        log.info("TOP-700 bulk scan: %s/%s exchanges returned %s matching spot markets; TOP10=%s",
                 successful, len(LIVE_REST_EXCHANGES), len(all_quotes), len(result))
        return snapshot


def fmt_arbitrage_price(value):
    if value >= 1000:
        return f"{value:,.4f}".rstrip("0").rstrip(".")
    if value >= 1:
        return f"{value:.6f}".rstrip("0").rstrip(".")
    return f"{value:.10f}".rstrip("0").rstrip(".")


def arbitrage_top_keyboard():
    return InlineKeyboardMarkup([
        [InlineKeyboardButton("🔄 Обновить ТОП-10", callback_data="arbtop:refresh")],
        [InlineKeyboardButton("📊 ТОП-700 монет", callback_data="top:0")],
        [InlineKeyboardButton("🔎 Поиск монеты", callback_data="search")],
    ])


async def show_arbitrage_top10(query, force=False):
    try:
        await query.edit_message_text(
            "⏳ Загружаю список монет и котировки бирж. Обычно это занимает до 1 минуты…"
        )
        coins = await asyncio.wait_for(get_coins(), timeout=40)
        if not coins:
            raise RuntimeError("TOP-700 coin list is empty")
        await query.edit_message_text(
            f"⏳ Список из {len(coins)} монет загружен. Проверяю доступные биржи (лимит ожидания около 50 секунд)…"
        )
        snapshot = await asyncio.wait_for(
            asyncio.to_thread(scan_top10_sync, coins, force), timeout=60
        )
        symbol_counts = {}
        for coin in coins:
            symbol = str(coin.get("symbol") or "").upper()
            symbol_counts[symbol] = symbol_counts.get(symbol, 0) + 1
        coin_names = {
            str(coin.get("symbol") or "").upper(): coin.get("name")
            for coin in coins
            if symbol_counts.get(str(coin.get("symbol") or "").upper()) == 1
        }
        lines = [
            "🏆 ТОП-10 СПОТОВЫХ СПРЕДОВ",
            f"Монет в базе: {snapshot['coin_count']} | Капитализация от $1 млн: {snapshot['eligible_coin_count']}",
            f"Бирж с котировками: {snapshot['successful_exchanges']}/{snapshot['total_exchanges']} | Рынков: {snapshot['matched_markets']}",
            f"Время сканирования: {snapshot['scan_seconds']} сек.",
            ""
        ]
        if snapshot["rows"]:
            for index, item in enumerate(snapshot["rows"], 1):
                lines.append(
                    f"{index}. {item['base']} ({coin_names.get(item['base'], 'название не уточнено')}) — Купить: {item['buy_exchange']} "
                    f"({fmt_arbitrage_price(item['buy_ask'])} {item['quote']}) → "
                    f"Продать: {item['sell_exchange']} "
                    f"({fmt_arbitrage_price(item['sell_bid'])} {item['quote']}) — "
                    f"+{item['spread']:.3f}%"
                )
        else:
            lines.append("Пока не найдено положительных разниц между доступными биржами.")
        lines += ["", "⚠️ Спред валовый: комиссии, глубина стакана, проскальзывание, вывод и перевод не вычтены."]

        await query.edit_message_text(
            "\n".join(lines),
            reply_markup=arbitrage_top_keyboard(),
            disable_web_page_preview=True,
        )
    except asyncio.TimeoutError:
        log.error("Arbitrage TOP-10 request timed out")
        try:
            await query.edit_message_text(
                "⏱ Сканирование превысило лимит ожидания. Медленные биржи пропущены. Нажми «Обновить ТОП-10» ещё раз.",
                reply_markup=arbitrage_top_keyboard(),
            )
        except Exception:
            pass
    except BadRequest as exc:
        if "Message is not modified" not in str(exc):
            log.exception("Could not display arbitrage TOP-10")
            await query.message.reply_text("Не удалось показать ТОП-10. Попробуй обновить ещё раз.")
    except TimeoutError as exc:
        log.warning("Arbitrage TOP-10 scan already running: %s", exc)
        try:
            await query.edit_message_text(str(exc), reply_markup=arbitrage_top_keyboard())
        except Exception:
            pass
    except Exception:
        log.exception("Arbitrage TOP-10 scan failed")
        try:
            await query.edit_message_text(
                "Не удалось выполнить сканирование ТОП-10. Проверь логи Render и попробуй ещё раз.",
                reply_markup=arbitrage_top_keyboard(),
            )
        except Exception:
            await query.message.reply_text("Не удалось выполнить сканирование ТОП-10. Попробуй позже.")

async def start(update: Update, context: ContextTypes.DEFAULT_TYPE):
    log.info("Received /start command: chat_id=%s user_id=%s", update.effective_chat.id if update.effective_chat else None, update.effective_user.id if update.effective_user else None)
    keyboard = [[InlineKeyboardButton("🏆 ТОП-10 арбитражных разниц", callback_data="arbtop")],
                [InlineKeyboardButton("📊 ТОП-700 монет", callback_data="top:0")],
                [InlineKeyboardButton("🔎 Найти монету", callback_data="search")]]
    await update.message.reply_text(
        "Выбери действие:",
        reply_markup=InlineKeyboardMarkup(keyboard))

async def help_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    await update.message.reply_text(
        "/top — список монет\n/search BTC — поиск монеты\nНажми на монету, чтобы сравнить цены."
    )


async def get_coins():
    return await asyncio.to_thread(load_coins)

def top_keyboard(coins, page):
    start_i = page * 10
    subset = coins[start_i:start_i + 10]
    buttons = []
    for c in subset:
        label = f"{c['market_cap_rank']}. {c['symbol'].upper()} — {c['name']}"[:60]
        buttons.append([InlineKeyboardButton(label, callback_data=f"coin:{c['id']}")])
    nav = []
    if page > 0:
        nav.append(InlineKeyboardButton("⬅️ Назад", callback_data=f"top:{page-1}"))
    if start_i + 10 < len(coins):
        nav.append(InlineKeyboardButton("Далее ➡️", callback_data=f"top:{page+1}"))
    if nav:
        buttons.append(nav)
    buttons.append([InlineKeyboardButton("🔎 Поиск", callback_data="search")])
    return InlineKeyboardMarkup(buttons)

async def show_top(target, page=0):
    try:
        coins = await get_coins()
        if not coins:
            raise RuntimeError("Coin providers returned an empty coin list")
        page = max(0, min(page, (len(coins)-1)//10))
        message_text = (
            f"📊 ТОП-{len(coins)} по рыночной капитализации\n"
            f"Страница {page+1} из {(len(coins)+9)//10}\n"
            "Выбери монету:"
        )
        await target.edit_message_text(
            message_text,
            reply_markup=top_keyboard(coins, page)
        )
    except BadRequest as exc:
        # Telegram returns this when a user taps the already-selected page.
        if "Message is not modified" in str(exc):
            log.debug("TOP page is already displayed; no edit needed")
            return
        log.exception("Telegram rejected TOP message edit")
        if hasattr(target, "message") and target.message:
            await target.message.reply_text("Не удалось обновить список. Попробуй нажать ещё раз.")
    except Exception:
        log.exception("TOP list loading failed")
        msg = "Не удалось загрузить список монет. Источники данных временно недоступны — попробуй ещё раз позже."
        if hasattr(target, "message") and target.message:
            await target.message.reply_text(msg)
        elif hasattr(target, "reply_text"):
            await target.reply_text(msg)

async def top_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    status = await update.message.reply_text("Загружаю список монет…")
    try:
        coins = await get_coins()
        await status.edit_text(
            f"ТОП-{len(coins)} по капитализации. Выбери монету:",
            reply_markup=top_keyboard(coins, 0)
        )
    except BadRequest as exc:
        if "Message is not modified" not in str(exc):
            log.exception("Could not update TOP command response")
    except Exception:
        log.exception("TOP command failed")
        await status.edit_text("Не удалось загрузить монеты. Попробуй ещё раз немного позже.")

async def search_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = " ".join(context.args).strip()
    if not query:
        context.user_data["await_search"] = True
        await update.message.reply_text("Напиши тикер или название монеты, например BTC или Ethereum.")
        return
    await do_search(update.message, query)

async def do_search(message, query):
    try:
        coins = await get_coins()
        q = query.lower().strip()
        matches = [c for c in coins if c["symbol"].lower() == q or c["name"].lower() == q]
        if not matches:
            matches = [c for c in coins if q in c["symbol"].lower() or q in c["name"].lower()]
        matches = matches[:10]
        if not matches:
            await message.reply_text("В ТОП-700 совпадений не найдено. Проверь написание тикера или названия.")
            return
        buttons = [[InlineKeyboardButton(f"{c['symbol'].upper()} — {c['name']}", callback_data=f"coin:{c['id']}")] for c in matches]
        await message.reply_text("Результаты поиска:", reply_markup=InlineKeyboardMarkup(buttons))
    except Exception:
        log.exception("Search failed")
        await message.reply_text("Не удалось выполнить поиск. Попробуй позже.")

async def coin_card(query, coin_id):
    coins = await get_coins()
    coin = next((item for item in coins if item["id"] == coin_id), None)
    if not coin:
        return "Монета не найдена."
    base = str(coin.get("symbol") or "").upper()
    duplicates = [item for item in coins
                  if str(item.get("symbol") or "").upper() == base]
    if len(duplicates) > 1:
        names = ", ".join(str(item.get("name") or item.get("id")) for item in duplicates[:4])
        return (f"⚠️ Тикер {base} неоднозначен: в ТОП-700 есть несколько проектов ({names}). "
                "Надёжное сравнение только по тикеру невозможно.")
    scan = await asyncio.to_thread(market_prices, base)
    rows = scan["rows"]
    opportunities = []
    for quote in ("USDT", "USDC", "USD"):
        same_quote = [row for row in rows if row[4] == quote]
        for buy in same_quote:
            for sell in same_quote:
                if buy[0] == sell[0] or buy[3] <= 0:
                    continue
                spread = (sell[2] / buy[3] - 1) * 100
                if 0.05 <= spread <= 15.0:
                    opportunities.append((spread, buy, sell))
    opportunities.sort(key=lambda item: item[0], reverse=True)
    lines = [f"🪙 {coin['name']} ({base})"]
    if opportunities:
        lines += ["", "Лучшие связки (одинаковая торговая пара):"]
        seen = set()
        count = 0
        for spread, buy, sell in opportunities:
            key = (buy[4], buy[0], sell[0])
            if key in seen:
                continue
            seen.add(key)
            count += 1
            lines.append(f"{count}. Купить {buy[0]}: {fmt_price(buy[3])} {buy[4]} → "
                         f"Продать {sell[0]}: {fmt_price(sell[2])} {sell[4]} "
                         f"(валовый +{spread:.3f}%)")
            if count >= 5:
                break
    else:
        lines += ["", "Пока нет подходящей связки между биржами."]
    if rows:
        lines += ["", f"Котировки получены с {len({row[0] for row in rows})} бирж:"]
        for exchange, symbol, bid, ask, quote in sorted(rows, key=lambda row: row[3])[:16]:
            lines.append(f"• {exchange}: bid {fmt_price(bid)} / ask {fmt_price(ask)} {quote}")
    lines += ["", "⚠️ Спред валовый: комиссии, глубина стакана и проскальзывание не вычтены."]
    return "\n".join(lines)

async def callbacks(update: Update, context: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    try:
        await q.answer()
    except BadRequest as exc:
        # Telegram callback queries expire; an old button press must not crash the handler.
        if "Query is too old" in str(exc) or "query id is invalid" in str(exc):
            log.info("Ignored expired callback query")
            return
        raise
    if q.data in ("arbtop", "arbtop:refresh"):
        await show_arbitrage_top10(q, force=(q.data == "arbtop:refresh"))
    elif q.data.startswith("top:"):
        await show_top(q, int(q.data.split(":")[1]))
    elif q.data == "search":
        context.user_data["await_search"] = True
        await q.message.reply_text("Напиши тикер или название монеты, например BTC или Ethereum.")
    elif q.data.startswith("coin:"):
        coin_id = q.data.split(":", 1)[1]
        await q.edit_message_text("⏳ Проверяю актуальные спотовые цены на биржах…")
        try:
            result = await coin_card(q, coin_id)
            # Replace the loading message itself so the user sees the result in place.
            await q.edit_message_text(result)
        except BadRequest as exc:
            if "Message is not modified" not in str(exc):
                log.exception("Telegram rejected coin-card update")
                await q.message.reply_text("Не удалось показать карточку. Нажми на монету ещё раз.")
        except Exception:
            log.exception("Coin card failed")
            try:
                await q.edit_message_text("Не удалось получить данные. Попробуй ещё раз позже.")
            except Exception:
                await q.message.reply_text("Не удалось получить данные. Попробуй ещё раз позже.")

async def text_handler(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if context.user_data.pop("await_search", False):
        await do_search(update.message, update.message.text)
    else:
        await do_search(update.message, update.message.text)

async def handle_health(reader, writer):
    try:
        await reader.readline()
        while True:
            line = await reader.readline()
            if line in (b"\r\n", b"\n", b""):
                break
        body = b"Crypto scanner bot is running"
        writer.write(
            b"HTTP/1.1 200 OK\r\n"
            b"Content-Type: text/plain; charset=utf-8\r\n"
            + f"Content-Length: {len(body)}\r\n".encode()
            + b"Connection: close\r\n\r\n"
            + body
        )
        await writer.drain()
    finally:
        writer.close()
        await writer.wait_closed()


def polling_error(error):
    """Synchronous callback used by PTB when long-polling encounters a network/API error."""
    log.error("Telegram polling error: %s", error, exc_info=(type(error), error, error.__traceback__))


async def global_error_handler(update: object, context: ContextTypes.DEFAULT_TYPE):
    """Log handler failures instead of silently leaving a callback unanswered."""
    log.exception("Unhandled Telegram update error", exc_info=context.error)


async def run_bot():
    # PTB's defaults are short for unstable free-hosting networks. Longer
    # connection timeouts plus unlimited bootstrap retries keep polling alive.
    app = Application.builder().token(BOT_TOKEN).build()
    app.add_error_handler(global_error_handler)
    app.add_handler(CommandHandler("start", start))
    app.add_handler(CommandHandler("help", help_cmd))
    app.add_handler(CommandHandler("top", top_cmd))
    app.add_handler(CommandHandler("search", search_cmd))
    app.add_handler(CallbackQueryHandler(callbacks))
    app.add_handler(MessageHandler(filters.TEXT & ~filters.COMMAND, text_handler))

    port = int(os.getenv("PORT", "10000"))
    server = await asyncio.start_server(handle_health, "0.0.0.0", port)
    log.info("Health web server listening on port %s", port)
    log.info("CCXT exchange catalogue: %s venues; spot ticker capability checked per venue", len(EXCHANGE_IDS))

    try:
        async with app:
            await app.start()
            await app.updater.start_polling(
                drop_pending_updates=False,
                timeout=20,
                read_timeout=30,
                write_timeout=30,
                connect_timeout=20,
                pool_timeout=30,
                bootstrap_retries=-1,
                poll_interval=1.0,
                error_callback=polling_error,
            )
            log.info("Telegram bot polling started with automatic network retries")
            await asyncio.Event().wait()
    finally:
        if app.updater and app.updater.running:
            await app.updater.stop()
        if app.running:
            await app.stop()
        server.close()
        await server.wait_closed()


def main():
    asyncio.run(run_bot())

if __name__ == "__main__":
    main()
