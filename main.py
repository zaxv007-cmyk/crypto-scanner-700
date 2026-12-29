import os
import time
import logging
import asyncio
import threading
from concurrent.futures import ThreadPoolExecutor
import requests
import ccxt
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
CCXT_EXCHANGE_IDS = [exchange_id for exchange_id in EXCHANGE_IDS if hasattr(ccxt, exchange_id)]
UNSUPPORTED_EXCHANGE_IDS = [exchange_id for exchange_id in EXCHANGE_IDS if exchange_id not in CCXT_EXCHANGE_IDS]
STABLE_QUOTES = ("USDT", "USDC", "USD")
exchange_blocked_until = {}
exchange_blocked_lock = threading.Lock()
market_scan_lock = threading.Lock()
EXCHANGE_WORKERS = 2
MARKET_SCAN_LIMIT = 4
MARKET_CACHE_TTL = 60
market_price_cache = {}
market_rotation_index = 0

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

    try:
        result = load_coins_from_coingecko()
        source = "CoinGecko"
    except Exception as primary_error:
        log.warning("CoinGecko unavailable (%s); trying CoinPaprika fallback", primary_error)
        try:
            result = load_coins_from_coinpaprika()
            source = "CoinPaprika"
        except Exception:
            log.exception("Both CoinGecko and CoinPaprika failed")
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

def _scan_one_exchange(exchange_id, base):
    now = time.time()
    with exchange_blocked_lock:
        blocked_until = exchange_blocked_until.get(exchange_id, 0)
    if blocked_until > now:
        return None

    ex = None
    try:
        cls = getattr(ccxt, exchange_id, None)
        if cls is None:
            return None
        # Do not retain exchange clients or their large market dictionaries in RAM.
        ex = cls({"enableRateLimit": True, "timeout": 6000})
        ex.load_markets()
        found = None
        for quote in STABLE_QUOTES:
            symbol = f"{base}/{quote}"
            market = ex.markets.get(symbol)
            if market and market.get("spot") and market.get("active") is not False:
                found = symbol
                break
        if not found:
            return None
        ticker = ex.fetch_ticker(found)
        price = ticker.get("last")
        if price is None:
            return None
        return (exchange_id, found, float(price), ticker.get("percentage"))
    except Exception as exc:
        message = str(exc)
        lowered = message.lower()
        cooldown = 0
        if any(marker in lowered for marker in ("451", "403", "restricted area", "restricted location")):
            cooldown = 6 * 60 * 60
        elif "429" in lowered or "rate limit" in lowered:
            cooldown = 60
        if cooldown:
            with exchange_blocked_lock:
                exchange_blocked_until[exchange_id] = time.time() + cooldown
        log.warning("Exchange %s skipped for %s: %s", exchange_id, base, message[:180])
        return None
    finally:
        if ex is not None:
            try:
                ex.close()
            except Exception:
                pass
            try:
                ex.markets = {}
                ex.symbols = []
                ex.currencies = {}
            except Exception:
                pass
            del ex


def market_prices(base):
    global market_rotation_index
    now = time.time()
    cached = market_price_cache.get(base)
    if cached and now - cached[0] < MARKET_CACHE_TTL:
        log.info("Using cached spot prices for %s (%ss old)", base, int(now-cached[0]))
        return cached[1]

    # Only a small rotating batch is checked per request. This keeps the free
    # Render instance responsive while cycling through the configured venues.
    with market_scan_lock:
        now = time.time()
        cached = market_price_cache.get(base)
        if cached and now - cached[0] < MARKET_CACHE_TTL:
            return cached[1]

        exchange_ids = CCXT_EXCHANGE_IDS
        if not exchange_ids:
            return []
        count = min(MARKET_SCAN_LIMIT, len(exchange_ids))
        start = market_rotation_index % len(exchange_ids)
        selected = [exchange_ids[(start + offset) % len(exchange_ids)] for offset in range(count)]
        market_rotation_index = (start + count) % len(exchange_ids)

        with ThreadPoolExecutor(max_workers=EXCHANGE_WORKERS) as pool:
            results = list(pool.map(lambda exchange_id: _scan_one_exchange(exchange_id, base), selected))
        rows = [row for row in results if row is not None]
        log.info("Spot scan complete for %s: %s/%s checked this request; %s total supported, workers=%s",
                 base, len(rows), len(selected), len(exchange_ids), EXCHANGE_WORKERS)
        market_price_cache[base] = (time.time(), rows)
        # Bound cache size so searches across many different tickers cannot grow RAM forever.
        if len(market_price_cache) > 40:
            oldest = sorted(market_price_cache, key=lambda key: market_price_cache[key][0])[:20]
            for key in oldest:
                market_price_cache.pop(key, None)
        return rows

def fmt_price(value):
    if value >= 1000:
        return f"${value:,.2f}"
    if value >= 1:
        return f"${value:.4f}"
    return f"${value:.8f}".rstrip("0").rstrip(".")

async def start(update: Update, context: ContextTypes.DEFAULT_TYPE):
    keyboard = [[InlineKeyboardButton("📊 ТОП-700 монет", callback_data="top:0")],
                [InlineKeyboardButton("🔎 Найти монету", callback_data="search")]]
    await update.message.reply_text(
        "Привет! Я сканер крипторынка. Показываю ТОП-700 монет и сравниваю СПОТОВЫЕ цены на биржах.\n\n"
        "Команды: /top — список монет, /search BTC — поиск, /help — помощь.",
        reply_markup=InlineKeyboardMarkup(keyboard))

async def help_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    await update.message.reply_text(
        "Как пользоваться:\n"
        "• /top — открыть ТОП-700 по капитализации.\n"
        "• Нажми на монету — бот проверит её спотовые пары на поддерживаемых биржах.\n"
        "• /search BTC или отправь название/тикер — найти монету.\n\n"
        "Цены обновляются при открытии карточки. Список монет кэшируется на 5 минут. "
        "Сравниваются только котировки к USDT, USDC или USD; это информационный сканер, не финансовая рекомендация.")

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
    coin = next((c for c in coins if c["id"] == coin_id), None)
    if not coin:
        return "Монета не найдена в текущем списке ТОП-700."
    base = coin["symbol"].upper()
    prices = await asyncio.to_thread(market_prices, base)
    change = coin.get("price_change_percentage_24h")
    change_text = "нет данных" if change is None else f"{change:+.2f}%"
    lines = [
        f"🪙 {coin['name']} ({base})",
        f"Ранг: #{coin.get('market_cap_rank', '—')}",
        f"{COIN_SOURCE}: {fmt_price(float(coin['current_price']))}",
        f"Изменение за 24ч: {change_text}",
        f"Капитализация: ${coin.get('market_cap', 0):,}",
        "",
        f"🏦 СПОТОВЫЕ цены (котировки: {len(prices)} из {len(CCXT_EXCHANGE_IDS)} доступных в CCXT; в списке {len(EXCHANGE_IDS)}):"
    ]
    if prices:
        for ex, symbol, price, pct in sorted(prices, key=lambda x: x[2]):
            p = "—" if pct is None else f" | 24ч {pct:+.2f}%"
            lines.append(f"• {ex}: {fmt_price(price)} ({symbol}){p}")
        low, high = min(x[2] for x in prices), max(x[2] for x in prices)
        spread = ((high / low) - 1) * 100 if low else 0
        lines += ["", f"Разница между лучшей и худшей найденной ценой: {spread:.3f}%"]
    else:
        lines.append("Сейчас ни одна проверяемая биржа не вернула котировку. Возможны временные ошибки API или региональные ограничения.")
    lines += ["", "Проверяются публичные спотовые API. Региональные ограничения хостинга нельзя снять настройкой бота.", "Данные могут задерживаться. Разница цен не учитывает комиссии, глубину стакана и проскальзывание."]
    return "\n".join(lines)

async def callbacks(update: Update, context: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    await q.answer()
    if q.data.startswith("top:"):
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


async def run_bot():
    app = Application.builder().token(BOT_TOKEN).build()
    app.add_handler(CommandHandler("start", start))
    app.add_handler(CommandHandler("help", help_cmd))
    app.add_handler(CommandHandler("top", top_cmd))
    app.add_handler(CommandHandler("search", search_cmd))
    app.add_handler(CallbackQueryHandler(callbacks))
    app.add_handler(MessageHandler(filters.TEXT & ~filters.COMMAND, text_handler))

    port = int(os.getenv("PORT", "10000"))
    server = await asyncio.start_server(handle_health, "0.0.0.0", port)
    log.info("Health web server listening on port %s", port)
    log.info("Exchange configuration: %s listed, %s supported by installed CCXT", len(EXCHANGE_IDS), len(CCXT_EXCHANGE_IDS))
    if UNSUPPORTED_EXCHANGE_IDS:
        log.warning("These exchange IDs are not supported by installed CCXT: %s", ", ".join(UNSUPPORTED_EXCHANGE_IDS))

    try:
        async with app:
            await app.start()
            await app.updater.start_polling(drop_pending_updates=True)
            log.info("Telegram bot polling started")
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
