# Curated local trading terminal

From the repository root, run `./curated-gui` and open
[http://127.0.0.1:8790](http://127.0.0.1:8790). A fresh checkout needs no local
configuration file: enter only your master key in the local login form. Use
64 hexadecimal characters, with or without a 0x prefix. The backend derives
signing keys and wallet addresses locally, then retrieves your trading account
and registered FIX SenderCompID from the authenticated account.
The browser clears the field after submission and does not use browser storage
for credentials. The backend never returns secret keys.

SDK-required derived key files are private temporary files outside the checkout and are
removed on normal server shutdown; an abrupt kill cannot guarantee cleanup.
Login connects sessions and reads account data; it does not trade or transfer.
The state directory is bound to one account. Restart with a separate state
directory to use another account. File-configured deployments remain supported
through `--config /path/to/private/gui.json`.

See [the main README](../README.md) for installation and credential formats.

## Trade

Filter the 42 curated markets by app or search. The selected market shows its tick, lot size and live order book. Clicking a book price fills the limit-price input.

Submit a buy or sell limit order using GTC, IOC or FOK. Post-only is available for GTC. Open orders can be filtered by manual/script ownership and cancelled individually. Market minimum notional, tick and lot constraints are checked before submission.

Each submitted order and cancel has an **ACK latency** when a correlated business response arrives. The measurement starts at the local QuickFIX outbound callback and ends at the first non-pending order-entry business response. It includes network and gateway processing, excludes local queueing/rate limiting and browser rendering, and is not a matching-engine-only measurement. Rejections retain their latency. Unknown/timeout outcomes are not labelled successful. Under **Activity → Operation history**, the compact summary covers recent account orders across all runs and manual orders. The run selector and chart filters apply only to the charts above it.

Manual orders remain open when a tab or server closes. Use Cancel to remove them.

## ACK charts

Open **Activity → ACKs since run start**. Follow the latest maker run or select a saved run. The four numbers above the plots cover the entire selected run. Each plot shows the same metric for individual time intervals. Hover, tap, or focus a chart and use the arrow keys to inspect all four measurements at the same time. The visible charts refresh every five seconds during a run. **Refresh** requests a new snapshot immediately.

- **Request type** selects all requests, new orders, individual cancels or mass cancels. A market-scoped mass cancel contributes one sample per timed FIX request, independent of the number of affected orders. The parent operation never adds a duplicate sample.
- **Outcome** starts on **All responses**. The breakdown shows how many timed responses were accepted, rejected or unclassified for the selected request type. Choose **Accepted only** or **Rejects only** to filter all four numbers and plots. An accepted order may still be unfilled. A cancel reject followed by successful reconciliation remains a reject in these statistics.
- **Plot interval** offers Auto, 1s, 10s, 1m, 5m, 15m and 1h. Auto aims for at most 120 intervals, up to one hour per interval. Each interval begins at an offset from run start and excludes its upper boundary. The last interval can still be in progress. Gaps have zero responses and no latency value. The axis uses browser local time.

Each sample measures one request with a timed final order-entry response. Pending reports, timeouts without a measured response, duplicate drop-copy events, status checks and manual requests do not contribute. The mean uses every observation. The median averages the two central observations for even sample sizes. P95 uses the observation at rank `ceil(0.95 × count)`, counted from one. Whole-run metrics use the underlying samples, so a quiet interval carries less weight than a busy one.

The journal stores latency in milliseconds and UTC reception time in `ack_at`. Older records use operation or mass-cancel attempt completion time for interval placement. The original measured latency remains unchanged. Pausing and resuming preserve the run ID. Running again creates a separate series. An interrupted run without a saved stop time ends at the last measured response for charting.

The terminal reads the full SQLite operation journal in a worker and follows new and outstanding requests. The first view can take several seconds on a large journal. Closing the browser has no effect on recording. The authenticated local endpoint is `GET /api/ack-stats?job_id=<run-id>&scope=all&outcome=all&interval=auto`. Other scopes are `order`, `cancel` and `mass_cancel`. Other outcomes are `accepted` and `rejected`. Fixed intervals use seconds. The response contains `summary`, `breakdown`, `interval_seconds` and time-ordered `buckets`. Long series can omit empty intervals.

### Optional read-only viewer

Run `./curated-gui --stats-only --port 8793` against an existing GUI state directory and open [the local viewer](http://127.0.0.1:8793/). Use `--state-dir` if the journal is in a different directory. The viewer only exposes maker run labels, last saved statuses and aggregate statistics. It listens on loopback, uses the local browser session cookie and has no login, trading or transfer routes. It does not load account credentials or connect to FIX. Anyone with access to this local port can view these statistics. Keep the port private. After an abrupt shutdown the last saved status can be stale until the terminal next loads the journal.

## Funds

Balances show trading-account available funds, reserved funds and registered-wallet balances. Amounts are parsed as exact decimal strings and converted to integer token units; floating-point arithmetic is not used for transfer amounts.

1. Choose Deposit or Withdraw, asset and amount.
2. Select **Preview transfer**. Deposits must pass on-chain simulation; withdrawals preview the authenticated account's request.
3. Review the amount and direction, then confirm within 90 seconds.
4. Follow the persisted operation through submission, chain finality and desk credit/payout.

Withdrawals go to the configured registered wallet. The deployed desk returns `pending` with a request identifier; the GUI tracks the payout until finality. A pending response is not a failed request. If a connection or process stops before confirmation, use **Reconcile** on the existing operation instead of submitting another transfer. The GUI never automatically resubmits a mutation.

The chain transaction adapter includes the deployed optional timestamp field. Network configuration pins the tested testnet pool and spot contract. A future deployment change may require updating `gui.local.json`; deposits are simulated before broadcast.

## Market maker

Choose a registered Python script, select one or more markets, and save configurations as named profiles. To create the main **40-market profile**, select all markets, exclude **SHIB/USDT and PEPE/USDT**, and save a profile. Fresh installations have no saved profiles. The full 42-market catalog remains available in the terminal. Two scripts are included:

- `scripts/depth_maker.py`: OE-driven, post-only market making at every legal native price tick inside the configured bands.
- `scripts/market_monitor.py`: read-only snapshots and logs.

The maker uses **this job’s own acknowledged, still-open quantity**, separately on each side of every market. Depth is `limit price × remaining quantity`, denominated in that market’s **quote currency** (USDT, USDC, USD, JPY, GBP, CHF, CNY, HKD or AUD). A 10K JPY target means 10,000 JPY, not 10,000 USD. Other scripts, manual orders, fills, pending orders and orders outside the band do not count.

Default cumulative requirements:

| Distance from external reference | Bid target | Ask target |
|---|---:|---:|
| Within 0.1% | 10,000 | 10,000 |
| Within 0.5% | 50,000 | 50,000 |
| Within 2% | 100,000 | 100,000 |

The outer 100K **includes** the inner 50K and 10K. These are cumulative **minimum depth targets**, not spending caps. Buy depth is measured in `[reference × (1 − band), reference]`; sell depth in `[reference, reference × (1 + band)]`, with inclusive boundaries. New grid orders are strictly below or above the reference respectively, so an exact-tick reference never creates crossing bid/ask orders at the same price. Every tick must satisfy the exchange lot size and minimum order notional. Covering all ticks can therefore require substantially more than 100K per side.

Add or remove bands and edit asymmetric bid/ask targets if needed. Percentages must increase and cumulative targets must not decrease. The planner covers **every native price tick** inside the outer band that is legal for post-only placement. Each additional interval receives a uniform, lot-rounded quantity sufficient to meet its cumulative target; an arithmetic-series calculation provides exact planned quantity and notional without constructing an enormous list of orders.

An empty or one-sided Curated book is valid: the external price anchors the grid, and the script supplies its own depth. The subscribed book supplies only opposing-price constraints. A valid subscription does not become stale merely because an unchanged empty market emits no updates. Missing initial snapshots, session failures and invalid book updates still block placement until reconciled.

If a narrow inner band has no native tick, that band is explicitly **unattainable at the current tick size**, while feasible outer ticks are still quoted. Opposing orders can also block specific post-only ticks. The maker keeps the legal portion and reports the missing ticks and reason; it never widens a band, changes the external reference or replaces a dense grid with a few sampled prices. A partial plan can run when its legal orders are funded, but it is not labelled fully met.

**Preview depth** shows full planned tick counts, cumulative depth, source, funding and a sample of at most 12 orders per market. The sample is only for display; counts and funding cover the entire grid. Script manager shows acknowledged remaining-order depth and **covered / required tick counts**. All targets are met only when both sides satisfy every band and the complete, unblocked tick grid is covered at the current reference. Multiple orders at one tick count as one covered tick. Pending orders, filled quantities and another owner's orders do not provide depth.

### Grid size and funding

There is **no local order-count cap**. The full grid count is informational: it does not block starting a script or expanding a grid as the reference moves. Preview calculates exact funding for all legal ticks and is informational. A run can start with valid known markets while some are temporarily offline, unfunded or waiting for a reference; affected markets wait while eligible markets continue. Static configuration and overlapping job ownership are still validated. Every order must satisfy the exchange’s tick, lot, minimum-notional and post-only rules.

The shared FIX configuration key `max_application_messages_per_second` controls optional local send pacing. **`0` disables local pacing**; a positive value sets the requested application-message rate. With pacing disabled, the preview shows no time estimate derived from message count. With a positive rate, it shows an informational lower bound for initial submission; response latency, other requests and repricing can add time. Venue rate limits still apply. The venue documentation describes per-API-key throttling and `BusinessMessageReject`, **MsgType (35)=j**, with **BusinessRejectReason (380)=0** and **Text (58)=rate_limited**, but does not publish a numeric rate in the supplied specification.

The planner stores compact tick intervals and generates orders lazily. Orders, quantities, fills and request IDs use indexes; each request persists only changed records in SQLite WAL transactions instead of rewriting the full account history. The service still retains records in memory. The supplied verification covers planner arithmetic, controlled scheduler behavior and bounded testnet runs; it does not establish that this local terminal or the exchange can sustain a million live orders.

### OE-driven replenishment

OE server reports update the local order state and wake the affected market immediately. Fills, terminal cancellations and rejects receive priority over initial grid construction; they do not wait for a catalog-wide sweep. The scheduler performs at most one mutation for a market per turn and rotates across markets, so a large grid cannot monopolize initial placement. A bounded urgent burst gives replenishment priority while preserving progress elsewhere.

A repair uses the server-reported remaining quantity at the exact tick. Valid existing depth is retained when the reference moves; the maker removes invalid prices and adds missing quantity or ticks. It does not cancel an entire market just because its newly calculated quantities differ. A small partial-fill deficit is rounded up to a valid lot and minimum-notional order, which can add depth above the target and create an additional order at the same tick. Construction frontiers continue outward across repricing while a separate scan repairs newly exposed inner gaps.

**In-flight request limit** defaults to **0**. New orders (MsgType (35)=D) and individual cancellations (MsgType (35)=F) can continue without a local cap on outstanding replies. A positive integer sets an optional maximum for that run. The maker matches each response to its request. Only acknowledged remaining quantity contributes depth. Script manager displays the current and peak counts, with **NO LOCAL CAP** or the configured maximum.

Profiles save this setting as `max_in_flight`. Loading a profile retains an explicit positive value such as 32. To remove it, set **In-flight request limit** to **0** and save the profile. Profiles without this field use the server default. A GUI server still running the old version requires a positive value and defaults to 32. Restart the updated server and reload the page to enable zero.

FIX writes share the same session and optional send pacing. Actual throughput depends on local processing, connection capacity, any configured limits and venue throttling. Managed orders and cancels do not trigger a full `OrderMassStatusRequest (MsgType 35=AF)` after every successful ACK. Background account reconciliation runs approximately every 30 seconds, balances refresh approximately every eight seconds, and MD remains subscribed. OE reports drive normal replenishment. Local funding reservations prevent concurrent requests from reusing the same available balance while server updates catch up.

Preview is a point-in-time calculation, not a reservation or a statement that orders were placed. Actual depth can fall after fills or reference changes until the resulting repair is acknowledged. Unknown mutation outcomes block duplicate submission and require reconciliation.

### External price sources

| Markets | Reference | Availability / limitations |
|---|---|---|
| All 21 crypto pairs | Exact Binance spot pair’s best bid/ask midpoint | BTC/USDC, ETH/USDC and BNB/USDC use their own USDC markets; USDT is not assumed equal to USDC or USD. |
| EUR/USD, EUR/JPY, EUR/GBP, EUR/CHF, EUR/HKD, EUR/AUD | Swissquote public indicative bid/ask midpoint | Provider timestamps are checked. These are indicative quotes, not a promise of executable liquidity. |
| EUR/CNY | ECB daily EUR/CNY reference | Disabled in the public example; enable the daily-reference option explicitly for testnet use. The checkbox can disable it. Maximum reference age is four calendar days; this is not a real-time FX feed. CNH is never substituted for CNY. The portable example defaults to disabled. |
| 14 US1M/US3M/US6M/US2Y/US5Y/US10Y/US30Y pairs | Live secondary clean price; otherwise the newer of last secondary and official auction price | One test token represents USD 100 face. Prices exclude accrued interest. Each USD price is converted separately into USDT or USDC using a fresh Kraken midpoint. |

The **External price coverage** panel lists all 42 markets, current references, original price times, source links and reasons for fallback or unavailability. It distinguishes `ready`, `secondary_fallback`, `auction_fallback` and `daily_reference`. A usable price does not imply the Curated tick size or opposing book can satisfy the chosen depth bands. The planner checks those constraints when reviewing reference or book changes.

For each Treasury tenor, selection is:

1. Use a valid live secondary-market price when available.
2. Otherwise compare the latest retained secondary-market price with the latest eligible auction price and choose the **newer original price timestamp**. A tie prefers the secondary price. If only one exists, use it.
3. When live secondary quotes recover, switch back automatically.

The comparison uses Pyth’s publication timestamp and the auction’s competitive closing date/time in America/New_York, converted to UTC. It never uses HTTP receipt time or the time the auction data was downloaded. The GUI shows both candidate times and the selected source. Valid secondary prices are retained atomically in `state/gui/treasury-secondary.json` across restart; failed requests never replace the last good price. Historical fallbacks have a maximum age of 14 days for bills and 45 days for notes/bonds. An expired newest candidate does not cause a silent switch to an older one.

Auction mapping selects the latest **issued**, unmatured nominal security: 4-week / 13-week / 26-week bills for US1M / US3M / US6M and original 2 / 5 / 10 / 30-year notes or bonds for the longer tenors. Future issue dates, TIPS, floating-rate notes and cash-management bills are excluded. Notes/bonds first select the latest original issue, then its latest reopening price. The API’s `highPrice` is divided by `pricePerAmount` and multiplied by 100; `pricePerAmount` itself is a denomination, not a price. Auction metadata refreshes every 15 minutes, retries after failure every minute, and can be used for at most six hours after its last successful lookup. Its CUSIP, issue date, maturity date and auction time are shown.

The verified Pyth catalog currently has clean-price feeds for US3M, US2Y, US5Y, US10Y and US30Y; US1M and US6M have no matching feed in that catalog. No yield or discount-factor feed is substituted. Dynamic prices require a Pyth API key with access to these feeds. Configure a private key-file path, relative to `gui.local.json` or absolute:

```json
"price_sources": {
  "allow_daily_reference": true,
  "pyth_api_key_file": "/absolute/path/to/pyth-api-key.txt"
}
```

The backend reads the key and sends it only to the fixed official authenticated HTTPS endpoint, without redirects. It is never sent to the browser, price cache or journals. No Pyth key is configured on this computer yet, and there is no captured secondary-price history, so the 14 Treasury pairs currently use official auction prices. Pyth’s price response does not include CUSIP: the GUI labels that as the provider’s on-the-run benchmark and does not attach an unverified auction CUSIP to it.

Sources are polled approximately every five seconds plus request time. Live references expire after 20 seconds. Pyth and Swissquote use provider timestamps. Binance `bookTicker` and Kraken `Ticker` do not supply quote timestamps here: their freshness check uses **HTTP receipt age**, which cannot establish exchange-side quote age. Kraken USD-per-USDT and USD-per-USDC midpoints are used separately; the conversion is `USD clean price / USD per quote token`, with no assumed dollar peg. Missing, crossed, nonpositive or excessively wide quotes are rejected.

When Treasury live access fails or its quote becomes stale, the historical selection above applies. If the selected reference or the stablecoin conversion is unusable, new quotes stop. The event scheduler requests cancellation of affected job orders. Cancellation still depends on a working FIX connection and gateway acknowledgements. Reference changes, including fallback or recovery, update the quote grid without ending the run.

The Curated book only supplies passive-placement constraints. It does not supply the maker’s reference price. Old level-based or book/fixed-price profiles remain in history but must be explicitly reconfigured before reuse.

Read-only source audit (public sources, without loading local credentials or daily-reference consent):

```sh
.venv/bin/python external_prices.py
```

Provider references: [Binance public market data](https://developers.binance.com/en/docs/products/spot/rest-api), [Swissquote EUR/USD quotes](https://forex-data-feed.swissquote.com/public-quotes/bboquotes/instrument/EUR/USD), [ECB reference rates](https://www.ecb.europa.eu/stats/exchange_rates/html/index.en.html), [Treasury auction query](https://www.treasurydirect.gov/auctions/auction-query/), [Pyth authenticated price API](https://docs.pyth.network/api-reference/hermes/latest-price-updates), [Pyth API keys](https://docs.pyth.network/pro/acquire-api-key), [Kraken ticker API](https://docs.kraken.com/api-reference/market-data/get-ticker-information).

### Continuous operation

The refresh interval sets the periodic reference/grid review interval; OE events wake the scheduler without waiting for it. Runs have no duration, cumulative-fill or reference-move stop threshold. They continue until an explicit stop request; elapsed time, accumulated executions and repricing do not end the affected market or other markets.

Cumulative buy-plus-sell execution notional is displayed per market for reporting, in that market's quote currency. Old profiles may contain `duration_seconds`, `max_filled_quote` or `max_mid_move_bps`; those obsolete fields are ignored. Refresh interval and the in-flight request window remain configurable. New orders recheck the current external reference, pause/stop state and available funding after entering the FIX queue. A definitive local failure is recorded as not sent and can be replanned; uncertain outcomes after sending require reconciliation. Maker fees are reserved where required but do not widen the requested bands; the targets do not guarantee profit.

### Waiting and connection recovery

A market with unavailable funds, an unusable reference or blocked ticks waits without ending the job; other eligible markets can continue. While the GUI server remains running, a disconnected FIX session blocks new submissions and triggers reconnection attempts. Recovery reconnects the sessions, reloads market metadata and subscriptions, and reconciles open orders before releasing new sends.

A temporary external-price or order-book outage preserves existing orders. The affected market waits for a usable reference before adding or repricing orders; it does not automatically withdraw its depth. A failed price refresh can use the previous quote only while its original source and receipt timestamps remain valid. Recovery recomputes the grid and cancels only prices outside the current valid plan. Explicit cancellation controls remain available. Existing orders can still execute while the reference is unavailable.

Uncertain order and cancellation requests are reconciled automatically using read-only `OrderStatusRequest`, **MsgType (35)=H**, and `OrderMassStatusRequest`, **MsgType (35)=AF**. A matching, settled response is required. A missing, mismatched or transitional reply leaves the request uncertain. A request tied to a known market blocks that market; a request whose market cannot be established safely blocks all new submissions. The terminal does not blindly resend an uncertain order, cancellation or mass cancellation. Unverified mass-cancel operations remain available for **Reconcile** in Activity.

## Script management and lifecycle

Each script is an independently managed asynchronous job inside the GUI server, with a unique ID, persisted settings, order ownership, status, depth and logs. Jobs share the server's OE/MD/DC connections; they do not start competing FIX sessions. Two maker jobs cannot own the same market at once.

The lifecycle controls are at the **top of each maker card**, before its market-depth details. Pause, Resume and Stop remain available for applicable run states even while disconnected. Resume waits for connection recovery and reconciliation. Stop prevents new quoting immediately, but cleanup may remain `cleanup_required` until cancellation can be verified; this is not a successful clean stop. Mass-cancel review and owned-order cancellation require a connection. A paused run can resume; an ended run cannot. **Mass cancel & run again** reviews a server mass cancellation, verifies the markets are clear, then starts a new job with the selected run’s same saved settings. The separate **Run again** on an ended run only loads its settings into the configuration form for editing. Loading settings does not place orders or restart the old job.

| Control | Effect on quoting and existing orders |
|---|---|
| **Pause quoting** | Suspend new quoting and settle already-submitted requests while keeping existing orders open. OE reports continue to update their state. Existing orders may still fill while quoting is paused. |
| **Resume** | Continue the same paused job and ownership after revalidating current OE state, reference, book constraints and funding. Missing depth is repaired without starting a duplicate job. |
| **Cancel owned orders** | Pause quoting, individually cancel every order owned by this script, and perform a final reconciliation. The same job stays paused after completion and can be resumed. This uses per-order cancellation. |
| **Stop & cancel** | End the job, cancel only its owned orders and verify cleanup. |
| **Stop & mass cancel** | Review and confirm a server mass cancellation for this script’s selected markets. It stops the selected job and affects **all account orders in those markets**, including manual orders and orders from other scripts or clients. |
| **Mass cancel & run again** | Use the same reviewed server mass cancellation, then start a new job with the selected run’s same saved settings only after the server verifies no account orders remain in the reviewed markets. The new job places new orders. |
| **Run again** | Available for an ended run. Load its settings into the form without starting a new run. |

**Cancel owned orders** and **Stop & cancel** operate by job ownership using per-order cancellation. They preserve manual orders and other owners’ orders. These controls wait for submitted requests to settle and report completion after the required acknowledgements and reconciliation. A failed or uncertain cleanup is marked `cleanup_required`, not a successful clean stop. Paused jobs retain market ownership, so another maker cannot claim those markets until the original job is stopped and reconciled.

### Stop and mass cancel

**Stop & mass cancel** has a broader, explicitly reviewed scope because FIX server mass cancellation cannot filter by GUI job owner. It uses actual `OrderMassCancelRequest` messages with **MsgType (35)=q**, scoped to the selected script’s markets. The scope includes every order in this trading account in those markets, irrespective of which script, manual action or client placed it. Markets outside the reviewed list are excluded. The control is also available for an ended maker when connected; its stored market selection defines the scope.

1. Select **Stop & mass cancel** on an active maker card. Paused and waiting jobs keep this control. Ended jobs hide both stop actions. If a job ends during a stop review, the GUI closes the review without sending a cancellation. The backend reconciles account orders and returns a preview showing the market list, total orders, this script’s orders, and manual/other orders. Opening this preview does not cancel orders or stop the script.
2. Review the scope and select **Confirm stop & mass cancel** within **90 seconds**. The confirmation uses a single-use server ticket bound to that preview. **Keep orders** or closing the dialog discards the review without executing it. An expired or already-used ticket requires a new preview.
3. The terminal pauses the selected job and any other local maker whose markets overlap, settles in-flight work, and blocks new local placements in the confirmed markets while cancellation is in progress. It sends market-scoped FIX requests for the nonempty markets and records each correlated `OrderMassCancelReport`, **MsgType (35)=r**, and its ACK latency.
4. `OrderMassStatusRequest`, **MsgType (35)=AF**, verifies that no account orders remain in the reviewed markets. An accepted mass-cancel response can arrive before the final cancellation reports. After an accepted response, the terminal allows up to **10 seconds** for settlement, repeating only read-only inventory checks at **250 ms intervals**; it does not resend **MsgType (35)=q** or fall back to individual cancellations. The operation stays confirming during this window. Persistently remaining orders are reported as partial; a failed or timed-out inventory query remains uncertain and requires reconciliation. Only after empty-scope verification and resolution of any uncertain order submissions does the selected job finish as stopped. Other affected local makers remain paused.

**Mass cancel & run again** follows the same scope review, server mass cancellation and final verification, with an additional explicit restart choice bound to the preview ticket. It sends **MsgType (35)=q** for mass cancellation instead of cancelling the grid one order at a time. Once cancellation is verified, it starts a new job using the selected run’s saved settings; edits currently in the configuration form do not change this restart. It works from an active or ended maker card when connected. The modal states that the new job will place orders. If cancellation succeeds but the new job cannot start, the GUI reports those outcomes separately and does not claim a successful restart. Other affected local makers remain paused.

Preview counts are a snapshot, not a frozen list of order IDs. Orders in the reviewed markets may change before confirmation, and the server request applies to that market scope at execution. Other clients can also submit orders independently. Acknowledging a mass-cancel request alone is not proof that the scope is empty; remaining orders make the operation incomplete and require reconciliation.

If an outcome is unknown, the terminal does **not** resend **MsgType (35)=q** automatically. Inspect the persisted operation in **Activity** and use **Reconcile** on that operation. Reconciliation reads server order state without resending the cancellation. If orders remain, it reports that result; resolve the incomplete or uncertain operation before preparing a fresh cancellation preview. Unknown, partial and unverified results are not reported as successful mass cancellations.

Closing a browser tab does **not** stop a script. Ctrl-C in the server terminal requests graceful shutdown and waits for script cleanup. An abrupt process kill, machine shutdown or connection loss cannot guarantee cancellations. A connection loss can recover while the server stays running; a process restart does not resume historical jobs automatically. After restart, jobs are marked interrupted; reconnect and reconcile their orders. Login only connects sessions and does not start trading. Uncertain submissions remain in Activity for reconciliation.

The GUI should be the active owner of this FIX session identity. Another client connecting with the same identity can interrupt it.

To add another trusted local script, add its module under `scripts/`, register its filename and label in `gui_strategies.SCRIPTS`, and implement `async def run(context, settings)`. Reuse the shared context for requests and ownership. The web UI does not execute arbitrary shell commands or accept uploaded code.

## Files and portability

- `gui.py`: local HTTP service and request authentication.
- `gui_core.py`: session ownership, order tracking, persisted operations and job routing.
- `gui_funds.py`, `funding_compat.py`: exact-unit deposits/withdrawals and deployed transaction encoding.
- `gui_strategies.py`, `event_maker.py`, `scripts/`: OE-driven scheduling, per-market status, job controls and owned-order cleanup.
- `gui_mass_cancel.py`: reviewed market-scope FIX mass cancellation, one-use preview tickets and final server-state reconciliation.
- `dense_grid.py`: compact every-tick planning and exact funding totals; `band_depth.py`: cumulative depth measurement and historical planner support.
- `external_prices.py`, `treasury_prices.py`: external-pair mappings, polling, Treasury history/fallback selection, timing and availability checks.
- `gui_assets/`: browser interface.
- `state/gui/gui-state.sqlite3`: incremental operation, order, profile and script history; mode 0600, WAL, synchronous FULL. Existing `gui-state.json` is imported once and retained with a migration backup; it is no longer the live state file.
- `state/gui/fix/`: separate QuickFIX journals for each connection run.

For another machine, install `requirements.txt`, run `./curated-gui`, and enter the account's master key in the login form. Existing file-configured deployments can use `gui.example.json` and private configuration outside the checkout. Local configuration, secrets, environments and state are excluded from the public project.

## Own-order crossing and closed-order cancellations

Repricing keeps opposite account orders as a placement constraint until their terminal state is confirmed. A buy cannot be placed at or above an own resting ask, and a sell cannot be placed at or below an own resting bid. The check includes manual orders, other clients' account orders and pending submissions. It runs during maker scheduling and again immediately before FIX transmission; launching a cancellation does not remove the protection.

Blocked prices remain in the complete desired grid. The maker temporarily skips the conflicting price range while continuing safe prices and other markets, then restores the deferred native ticks when OE confirms the obstruction has ended. This does not reduce the configured bands, depth targets or grid count. The temporary range is calculated without walking every blocked tick.

A correlated `OrderCancelReject`, **MsgType (35)=9**, with **Text (58)=already_closed** can be a successful no-op when the same **OrderID (37)** has an authoritative terminal status. The service checks its retained execution report or requests read-only `OrderStatusRequest`, **MsgType (35)=H**, to confirm the final status and filled quantity. It records the operation as `already_terminal`, preserves the original rejection and ACK latency, and lets the maker continue. The rejection text alone is insufficient: other cancellation failures or an unconfirmed final state still surface as errors, and uncertain requests are not resent automatically.

## Self-cross checks and raw-log limits

Before sending, the maker checks known opposing account orders and pending
submissions. Conflicting ticks wait for a confirmed terminal order state
(cancelled, filled, expired or rejected) while unrelated markets can continue.
Unobserved activity from other clients remains
outside this local guard; it is not a venue-enforced universal guarantee.

Parsed business-message `RX` records and outbound `TX_INTENT` records are
available in SQLite. Intents are not proof of transmission. Raw QuickFIX
`*.messages.log` files can be empty; complete raw wire logging is not provided.
