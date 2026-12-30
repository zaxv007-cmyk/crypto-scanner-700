# Crypto Scanner 700 — Spot Arbitrage

Free Telegram bot for browsing the top 700 cryptocurrencies and comparing public spot-market quotes.

## Features
- Top 700 coins by market capitalization via CoinGecko, with CoinPaprika fallback.
- Public spot bid/ask comparison across 38 configured exchange adapters.
- Finds the best positive cross-exchange spread for matching USDT, USDC, or USD quote markets.
- No exchange API keys or paid market-data subscriptions.
- Short in-memory cache and bounded concurrency for a free hosting tier. The TOP-700 scan waits for all configured exchange tasks to finish; unavailable APIs are reported in server logs and cannot be forced to return data.

## Configured public exchange adapters
Binance, Bybit, OKX, KuCoin, Gate.io, MEXC, Bitget, HTX, Coinbase Exchange, Kraken, Bitstamp, WhiteBIT, Crypto.com Exchange, BingX, Bitrue, Bitvavo, Bitfinex, Poloniex, Phemex, BitMart, CoinEx, LBank, AscendEX, XT, WOO, HashKey, Toobit, Biconomy, Bitpanda, EXMO, CEX.IO, BTC Markets, Independent Reserve, Upbit, Bithumb, Bitbank, and bitFlyer (38 configured adapters).

The bot only counts a venue as live when its public endpoint returns a valid bid and ask for the selected coin. This list is not every exchange in the world. Public API access and pair availability can vary by hosting region and time; regional restrictions are not bypassed.

## Important limitations
- Only identical quote currencies are compared. USD, USDT, and USDC are not assumed to be interchangeable.
- The displayed spread uses top-of-book bid/ask, not a full depth-weighted execution simulation.
- Trading fees, order-book depth, slippage, withdrawal/network costs, and transfer time are not deducted. The spread is gross, not guaranteed net profit.
- Practical arbitrage generally requires funds already available on both exchanges.
- Public endpoints may rate-limit, be unavailable from the host, or not list a particular pair.
- Render Free may sleep when idle and does not guarantee uninterrupted 24/7 operation.

## Setup
1. Create a Telegram bot with BotFather.
2. Set `BOT_TOKEN` as an environment variable on the host. Never commit the token.
3. Install dependencies: `pip install -r requirements.txt`.
4. Run: `python main.py`.

## Commands
- `/start` — start menu
- `/top` — top 700 coins
- `/search BTC` — search by symbol or name
- `/help` — usage help
