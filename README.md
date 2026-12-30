# Crypto Scanner 700 — Spot Arbitrage

Free Telegram bot for browsing the top 700 cryptocurrencies and comparing public spot-market quotes.

## Features
- Top 700 coins by market capitalization, using CoinPaprika with CoinGecko fallback.
- Concurrent public spot bid/ask collection from 38 configured CCXT exchange adapters.
- A bounded scan deadline returns partial results instead of waiting indefinitely for blocked or slow venues.
- Cross-exchange comparisons are made only for the same base asset and the same quote currency (USDT with USDT, USDC with USDC, USD with USD).
- Ambiguous duplicate tickers and obvious wrapped, bridged, staked, tokenized, or synthetic assets are excluded from the cross-exchange TOP-10 to reduce false matches.
- TOP-10 includes more than one route for an asset when distinct exchange routes qualify, with a per-asset cap.
- Coin detail screens show several routes and available bid/ask quotes.
- No exchange API keys or paid market-data subscriptions are required.

## Configured exchanges
Binance, Bybit, OKX, KuCoin, Gate.io, MEXC, Bitget, HTX, Kraken, Coinbase Exchange, Crypto.com Exchange, Bitstamp, Gemini, Bitfinex, Poloniex, BitMart, BingX, WhiteBIT, CoinEx, AscendEX, LBank, XT, Phemex, WOO, HashKey, Toobit, Bitrue, Biconomy, Bitvavo, Bitpanda, EXMO, CEX.IO, BTC Markets, Independent Reserve, Upbit, Bithumb, Bitbank, and bitFlyer.

This is a configured venue list, not a guarantee that every exchange is reachable from every hosting region. Public API access, pair availability, rate limits, and geographic restrictions vary. The scanner does not bypass regional restrictions; a blocked exchange is skipped and other venues can still return partial results.

## Important limitations
- The displayed spread is gross top-of-book bid/ask spread, not guaranteed net profit.
- Trading fees, order-book depth, slippage, withdrawal/network costs, transfer time, and minimum order sizes are not deducted.
- A ticker symbol is not a globally unique asset identifier. Ambiguous tickers are excluded, but symbol/reference matching cannot prove token contract or chain equivalence across all venues.
- Only identical quote currencies are compared. USD, USDT, and USDC are not treated as interchangeable.
- Practical arbitrage generally requires funds already available on both exchanges.
- Render Free may sleep when idle and does not guarantee uninterrupted 24/7 operation.

## Setup
1. Create a Telegram bot with BotFather.
2. Set `BOT_TOKEN` as an environment variable on the hosting service. Never commit the token.
3. Install dependencies: `pip install -r requirements.txt`.
4. Run: `python main.py`.

## Commands
- `/start` — start menu
- `/top` — top 700 coins
- `/search BTC` — search by symbol or name
- `/help` — usage help
