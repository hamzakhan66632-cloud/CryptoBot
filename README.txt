CRYPTO BOT TERMINAL — v0.1 (PAPER ONLY)
Python 3.9+; no external Python packages needed.

1. Extract ZIP on Windows/macOS/Linux. Open terminal in the extracted folder.
2. Run: python bot.py --demo
   (Use python3 on macOS/Linux if necessary.)
3. Open http://127.0.0.1:8765 in a browser. Demo uses synthetic prices.
4. Stop with Ctrl+C. To run with actual indicative public market data, run:
   python bot.py --capital 45
   Internet access is required. No wallet, keys or real orders.
   Set SOLANA_RPC_URL to a trusted Solana RPC endpoint if public RPC is limited.

The default $45 is simulated only, chosen to match the screenshot. Illustrative
rules (not validated strategies): $20k liquidity, pool age at least 1h, activity
and 5-minute momentum thresholds, legacy SPL mint/freeze authority revoked,
largest token account <=25% of supply; 10% equity cap per position, at most 3
open positions, 8% loss / 15% gain / 1h exit thresholds, 10% session drawdown
halt for new entries. 0.5% illustrative transaction costs each side. Pausing
stops new entries but continues exit evaluation. Stops cannot ensure fills.

Discovery uses latest DEX Screener token profiles; it is not an exhaustive
new-pair feed. Risk screening is incomplete: no LP-lock, wallet bundling,
beneficial ownership, sell simulation, MEV, manipulation or contract audit.
The largest token account may be a liquidity pool. Missing risk data blocks
entries. Some tokens may pass checks and still be scams. Market outages can
leave stale positions and prevent exits. Paper trades use indicative prices,
not executable quotes. Paper profit is not proof of a profitable strategy.

Session equity and open positions are in memory and reset on restart. Logs
are appended locally to paper_log.jsonl or demo_log.jsonl. Do not expose the
local web server to the internet. Keep the computer and process running for
continuous operation. No AI model, Grok API, alerts or live order execution.

API docs: https://docs.dexscreener.com/api/reference
https://solana.com/developers/docs/rpc/http/gettokenlargestaccounts
