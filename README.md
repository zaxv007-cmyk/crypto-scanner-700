# Crypto Scanner 700

Telegram bot for browsing the top 700 cryptocurrencies by market capitalization and comparing spot prices across supported exchanges.

## Setup
1. Create a Telegram bot with BotFather and copy its token.
2. Set the token as the BOT_TOKEN environment variable on your host. Never commit the token.
3. Install dependencies: pip install -r requirements.txt
4. Run: python main.py

## Commands
- /start — start menu
- /top — top 700 coins
- /search BTC — search by symbol or name
- /help — usage help

## Data
Coin list and market capitalization data come from CoinGecko's public API. Spot tickers are requested through CCXT from Binance, Bybit, OKX, KuCoin, Gate.io, MEXC, Bitget, HTX, Kraken and Coinbase.

Only spot markets quoted in USDT, USDC or USD are compared. Price differences are indicative and do not include trading fees, order-book depth, transfer costs or slippage. Public API rate limits and exchange availability may affect results.
