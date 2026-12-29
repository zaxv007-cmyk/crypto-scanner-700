# Crypto Scanner 700 — Spot Arbitrage

Free Telegram bot for browsing the top 700 cryptocurrencies and comparing public spot-market quotes.

## What it does
- Loads up to 700 coins by market capitalization from CoinGecko, with CoinPaprika fallback.
- Lets users browse the list or search by ticker/name.
- Scans public spot APIs without exchange API keys.
- Compares best bid (sell) and best ask (buy) for matching USDT, USDC, or USD markets.
- Displays the single largest positive cross-exchange spread found and the source quotes.
- Uses a short in-memory cache and bounded concurrent requests to limit load on a free host.

## Connected public market adapters
Binance, Bybit, OKX, KuCoin, Gate.io, MEXC, Bitget, HTX, Coinbase Exchange, Kraken, Bitstamp, WhiteBIT, and Crypto.com Exchange.

This is the current tested-in-code adapter list, not a claim that every exchange in the world is connected. More adapters can be added when an exchange offers a free public spot endpoint and its market format is supported. Availability from the hosting provider can vary by region; restricted endpoints are not bypassed.

## Important limitations
- Only matching quote currencies are compared; USD, USDT, and USDC are not treated as interchangeable.
- The current opportunity is based on the top bid/ask quote, not a full depth-weighted execution simulation.
- Trading fees, order-book depth, slippage, withdrawal/network costs, and transfer time are not deducted. Displayed spread is gross, not guaranteed profit.
- Practical arbitrage usually requires funds already available on both exchanges.
- Public APIs may rate-limit, block hosting regions, or lack a particular coin pair.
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
- `/help` — help
