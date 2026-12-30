# mm-fix-cli

A local Python terminal for the Curated testnet, with a FIX 4.4 CLI, browser GUI, wallet funding, and an event-driven market maker. It uses the bundled Curated FIX SDK and QuickFIX for OE, MD and DC sessions.

The GUI supports manual orders, cancellations, deposits and withdrawals, per-request acknowledgement latency, external reference prices, and independently managed maker jobs. The maker can seed empty markets and maintain every eligible native price tick within cumulative percentage bands.

This is a testnet client. Connected commands can place executable orders or transfer test assets. Opening the GUI or connecting its sessions does not start a maker or submit a transfer.

## Install

Use **Python 3.9 or later** in a virtual environment. Python 3.9 with QuickFIX 1.16.0 is the tested baseline. The launchers and GUI target macOS, Linux or WSL; the GUI uses Unix file locking and signal handling, so native Windows is not supported.

QuickFIX is a compiled extension. Install a C++ compiler and Python development headers before installing the dependencies. On macOS, install Xcode Command Line Tools. The initial QuickFIX build can take several minutes. Node.js is only needed for the JavaScript regression test; the browser assets require no frontend build.

```sh
python3 -m venv .venv
. .venv/bin/activate
python -m pip install -r requirements.txt

# Offline: no credentials or exchange connection.
./curated catalog
./curated demo
```

[requirements.txt](requirements.txt) contains the runtime dependencies: `quickfix==1.16.0`, `cryptography>=42,<48`, `aiohttp>=3.11,<4`, `websockets>=15,<16`, and `coincurve>=21,<22`. Keep the bundled `upstream/` directory: its SDK, dictionary, public certificate and asset registry are runtime dependencies.

The launchers use `.venv/bin/python` when available. Set `CURATED_PYTHON` to select a different compatible interpreter.

## Sign in through the GUI

```sh
./curated-gui
```

Open **[http://127.0.0.1:8790](http://127.0.0.1:8790)**. A fresh checkout starts without `gui.local.json` and displays a single **Master key** password field. Enter the 32-byte master key as 64 hexadecimal characters, with or without a `0x` prefix.

The backend uses the project's existing key-derivation rules to derive the Desk/FIX signing key and chain key, then derives the public API key and wallet addresses. It retrieves the trading-account ID and registered FIX SenderCompID from the authenticated account. These values do not need to be entered separately. The account and FIX access must already be registered with the venue.

**Sign in & connect** verifies the account, connects the sessions and reads account data. It does not place orders, start a maker or transfer funds.

The browser sends the master key only to the loopback server, clears the field after submission and does not store it in browser storage. The backend never returns secret keys or writes the master key to a file. SDK-required derived credential files are held in a private system temporary directory outside the checkout and removed on normal server shutdown; an abrupt process kill cannot guarantee that cleanup. Credentials are not written to repository configuration or GUI operation history.

One server process accepts one account. Its state directory is bound to that account's public identity; switching accounts requires restarting with a separate `--state-dir`. Existing unbound account history is not silently adopted by browser login. If connection fails after account verification, use **Connect** to retry with the same session credentials.

`--state-dir` and `--port` select a different GUI state directory or local port. An existing configured installation remains supported through `./curated-gui --config /path/to/private/gui.json`; `--connect` connects its sessions at startup without starting a strategy.

## ACK latency from the command line

`ack_test.py` runs the depth maker on one market, prints the order ACK statistics of the Activity page, then stops it and cancels its orders. It starts and stops its own backend; no browser is needed.

```sh
.venv/bin/python ack_test.py --key-file /path/to/master.key        # preview, no order
.venv/bin/python ack_test.py --key-file /path/to/master.key --go   # places orders on testnet
```

`--in-flight 1` shows one order's latency without queueing. Do not run it while the same account is signed in elsewhere.

## Optional CLI configuration

The CLI uses a local JSON configuration and key file. Keep those outside the checkout. For example:

```sh
mkdir -p "$HOME/.config/mm-fix-cli"
cp config.example.json "$HOME/.config/mm-fix-cli/fix.json"
cp upstream/examples/python/testnet-fix-gateway.crt "$HOME/.config/mm-fix-cli/"
```

Edit that private configuration: set `connection.sender_comp_id`, `connection.api_key` and `connection.private_key_file`; set `connection.ca_file` to `testnet-fix-gateway.crt` for the copied public certificate. Credential and certificate paths resolve relative to the configuration file. The public certificate is not a private key.

```sh
# Offline configuration, dependency, key-match and certificate-pin checks.
./curated --config "$HOME/.config/mm-fix-cli/fix.json" doctor

# Use this configuration for subsequent CLI examples in the current shell.
export CURATED_CONFIG="$HOME/.config/mm-fix-cli/fix.json"
```

For file-configured GUI deployments, [gui.example.json](gui.example.json) documents `fix_config`, `desk_seed_file`, `chain_key_file`, `expected_mm_id`, `expected_evm` and `owner`. Use your own external configuration and credential locations; do not commit populated copies.

Use one owner of a given FIX session identity at a time. A separate CLI connecting with the same identity can disrupt the GUI's sessions. Keep local configuration, credentials, state databases and transcripts out of Git.

## CLI

```sh
./curated --help
./curated shell
```

The shell opens the OE, MD and DC sessions once. For example:

```text
sessions
markets --apps Maple MATIC
snapshot btc_usdt
subscribe btc_usdt eth_usdt --name crypto
watch --seconds 10 --session MD
unsubscribe crypto
orders
quit
```

A single subscription can include the entire catalog: `subscribe --name all42`. Market data is subscribed, rather than automatically delivered for every market at Logon. Manual trading commands include `order`, `status`, `replace`, `cancel`, `oco` and `mass-cancel`; use `help COMMAND` for their arguments. Manual orders can remain open after the CLI exits or disconnects.

```sh
# Read-only connected checks; do not run alongside another owner of the same session.
./curated smoke
./curated script examples/readonly.commands

# Record structured output to a new transcript.
./curated --json --output results-001.jsonl script examples/readonly.commands
```

The optional `smoke --orders` mode places and cancels a bounded test pair; it requires explicit opt-in, a suitable book and an initially empty account. See [CLI usage](docs/cli.md) for order examples, conditional orders, session/tag mappings and smoke-test constraints.

`./curated maker` and `all_markets.py` retain an earlier maker with separate inventory, dedicated-account and reconciliation requirements. They are **not** the GUI's every-tick scheduler. See [Legacy maker](docs/legacy-maker.md). The `max_open_orders` value in the legacy configuration applies to that older maker; it does not cap GUI maker orders.

## Markets

The bundled [catalog](markets.catalog.json) contains **42 unique markets** across six curated apps. Runtime discovery verifies market identifiers, tick and lot sizes, minimum notional, fees and availability against the connected server. The catalog is a snapshot, not automatic discovery of future website listings.

| App | Listed markets |
| --- | --- |
| NStand | US1M, US3M, US6M, US2Y, US5Y, US10Y and US30Y, each against USDT and USDC: 14. |
| Maple | BTC, ETH, BNB, SOL and XRP against USDT: 5. |
| Covalent | SUI, TIA, AVAX, SEI, DOT and NEAR against USDT: 6. |
| Wallet Hub | DOGE, SHIB, PEPE, TRX, ADA, BCH and LTC against USDT: 7. |
| ATrade | EUR against USD, JPY, GBP, CHF, CNY, HKD and AUD: 7. |
| MATIC | BTC, ETH and BNB against USDT and USDC: 6. |

There are 45 app listings; the three overlapping Maple/MATIC pairs are deduplicated. App membership does not create a separate FIX market or order-routing field.

For the **main 40-market selection**, choose all markets in the GUI, uncheck **SHIB/USDT** and **PEPE/USDT**, then save a named profile. A fresh checkout has no saved account profiles. All 42 markets remain available individually.

## GUI trading and funding

- **Trade:** inspect books; submit limit orders; cancel orders; distinguish manual, script and other-client ownership.
- **Funds:** inspect trading balances and wallet holdings; preview and confirm wallet-to-account deposits or account-to-wallet withdrawals.
- **Market maker:** configure percentage bands, preview funding and price sources, save profiles, start and manage jobs.
- **Activity** shows full-run ACK statistics and interval charts above the operation history. Inspect individual results and reconcile uncertain outcomes here.

Funding uses the Desk and chain interfaces because the FIX profile has no balance or transfer API. Amounts are handled as exact decimal quantities. Transfer submission, chain finality and trading-account credit are distinct steps; an accepted pending withdrawal is not a completed transfer.

ACK latency is measured from the local outbound QuickFIX callback to the correlated business response. It excludes local queueing before that callback and browser rendering; it is not a matching-engine-only measurement. Rejections retain their timing. See [GUI guide](docs/gui.md).

Open **Activity → ACKs since run start** to compare cumulative mean, median, P95 and response count with four interval charts. Select a run, request type and outcome. **All responses** includes timed rejects. Choose **Accepted only** to exclude them. The panel reads full history, including earlier runs saved before the upgrade. See [ACK charts and the read-only viewer](docs/gui.md#ack-charts).

## Every-tick market maker

The default cumulative depth requirements are:

| Distance from the external reference | Bid minimum | Ask minimum |
| --- | ---: | ---: |
| Within 0.1% | 10,000 | 10,000 |
| Within 0.5% | 50,000 | 50,000 |
| Within 2% | 100,000 | 100,000 |

Targets use each market's **quote currency**: 10,000 JPY is not 10,000 USD. The outer target includes the inner targets. Depth counts only this job's acknowledged, open remaining quantity multiplied by price; other owners' orders and unacknowledged requests do not count.

The planner covers every eligible native price tick inside the bands. Tick size, lot size, minimum notional and post-only constraints still apply. An inner band can be unattainable if it contains no legal tick; feasible outer ticks can still be quoted, with the missing target shown explicitly. Minimum lot/notional requirements can make the necessary funding substantially exceed the nominal depth targets.

An acknowledged empty or one-sided book can be seeded from a valid external reference. OE execution reports trigger replenishment promptly, including repairs at partially filled ticks. The safety-review interval controls periodic reference and safety checks; it is not a delay imposed after every fill or full-market sweep.

The preview is informational: a valid run can start while some selected markets are temporarily offline, unfunded or waiting for a reference. Static settings and market ownership must still be valid. Maker jobs run continuously until explicitly stopped. Elapsed time, cumulative fills and reference-price movements do not end a run. Per-market cumulative buy-plus-sell filled notional remains visible for reporting, in that market's quote currency. A market waiting for funds, a usable reference or an eligible tick does not prevent other eligible markets from progressing.

Before submission, the maker checks known opposing account orders and pending submissions, including at the final send step after queueing. A conflicting tick waits until the old order has a confirmed terminal state—cancelled, filled, expired or rejected; unrelated markets can continue. This prevents crossing known live or pending orders during repricing, but does not provide a server-wide guarantee against orders from other clients that this process has not yet observed.

### Concurrent submission

**In-flight request limit** defaults to **0**. The maker keeps sending new orders and individual cancellations without a local cap on the number awaiting replies. A positive integer sets an optional cap for that run. The GUI shows current and peak counts. Each response is matched to its request.

Saved profiles keep their `max_in_flight` value, including previous settings of 32. To switch one to uncapped submission, load it, set the limit to **0** and save it. Profiles without this setting use the new default. After upgrading, restart the GUI server and reload the page to enable the new default. A server still running the previous version requires a positive value.

In the shared FIX configuration, `max_application_messages_per_second: 0` disables local send pacing. A positive value enables optional pacing. Venue throttling still applies; the supplied specification does not publish a numeric account rate. With local pacing disabled, the preview does not invent a placement-time estimate from an assumed messages-per-second limit.

There is **no local GUI order-count cap**. Preview counts cover the full eligible grid even when only a small sample of planned orders is displayed. Available funding is still checked. Full-grid arithmetic does not establish sustainable exchange throughput or a completion-time guarantee.

### External references

| Markets | Reference policy |
| --- | --- |
| 21 crypto pairs | Exact Binance spot pair midpoint; USDT and USDC pairs are not substituted for each other. |
| Six EUR pairs other than EUR/CNY | Swissquote indicative bid/ask midpoint with timestamp checks. |
| EUR/CNY | ECB daily reference, only when **Allow daily EUR/CNY benchmark** is enabled. It is not a live quote. |
| 14 Treasury pairs | Valid dynamic secondary clean price when available; otherwise the newer original timestamp of the retained secondary price and latest eligible auction price. |

Treasury calculations assume **one test token represents USD 100 face value**, use clean prices without accrued interest, and convert USD prices into each quote token using a current stablecoin reference. Dynamic Treasury access requires a configured provider key and suitable feed coverage. A price-provider key is separate from your account master key and can be supplied through `price_sources.pyth_api_key_file` in a private GUI configuration. Missing dynamic access does not turn an auction fallback into a live market quote. The GUI displays the selected source, price type, timestamps and reasons for fallback or unavailability.

### Manage a run

Both stop actions appear only on active maker cards, including waiting and paused jobs. Ended jobs retain the restart options. Interrupted jobs and those awaiting cleanup also show **Clean up owned orders**.

| Action | Effect |
| --- | --- |
| Pause quoting | Stop launching new requests, settle in-flight work and retain existing orders. |
| Resume | Continue the same paused job after current-state checks. |
| Cancel owned orders | Use individual cancels for this job's orders; leave the job paused. |
| Stop & cancel | End the job and clean up its own orders. |
| Stop & mass cancel | Review and confirm server cancellation of **all account orders in the job's selected markets**, including manual and other-client orders. |
| Mass cancel & run again | Perform the reviewed mass cancel, verify the scope is empty and uncertain submissions are resolved, then start a new job with the selected run's saved settings. |
| Run again | On an ended job, load its settings into the form for editing; this action alone places no orders. |

Pause, Resume and Stop remain available during a disconnect. Resume waits for connection recovery and reconciliation. Stop prevents new quoting, but cancellation may still need attention; a `cleanup_required` result is not confirmation that orders are cancelled.

Mass cancellation uses FIX **MsgType (35)=q** and its report **MsgType (35)=r**. The preview ticket expires after 90 seconds and binds the scope and restart choice. An accepted report may precede final cancellation reports, so verification allows up to 10 seconds of read-only inventory checks. It does not resend the cancellation or fall back to individual cancels. Persistent orders, unknown submissions and failed verification remain reconcilable. If cancellation succeeds but starting the new job fails, those outcomes are reported separately.

While the GUI server is running, jobs wait through a FIX disconnect. The server attempts reconnection, refreshes market metadata and subscriptions, and reconciles open orders before allowing new submissions. Uncertain order and cancellation requests are checked with read-only order-status and inventory queries; a matching, settled server response is required before the affected market can continue. Other eligible markets can continue when the uncertain request has a known market. If its market cannot be determined safely, new submissions wait globally. The terminal never blindly resends an uncertain order, cancellation or mass cancellation.

Closing the browser does not stop server jobs. Graceful server shutdown attempts cleanup; abrupt termination or connection loss cannot guarantee cancellations. A process restart is different from a recoverable connection loss: historical jobs are marked interrupted and are not automatically resumed. Login connects sessions without starting trading; reconcile recorded state before starting another run.

## Persistence and logs

- `state/gui/gui-state.sqlite3`: GUI operations, jobs, profiles, ownership, orders and bounded logs. SQLite uses WAL and full synchronization, with incremental changed-record writes. Existing `gui-state.json` is imported once and retained with a migration backup.
- `state/gui/fix/`: separate per-connection FIX journals and QuickFIX state. CLI runs use fresh journals under `state/` unless `--state-dir` is supplied. A journal that passes 512 MB continues in `<name>.part2.sqlite3`, `<name>.part3.sqlite3` and so on. Finished parts can be archived or deleted during the run; the program never deletes them.
- Optional CLI JSONL transcripts: structured output for inspection.

The application journals contain parsed inbound business messages as **`RX`** and outbound request intents as **`TX_INTENT`**. A request intent is recorded before sending and is **not proof of transmission or acceptance**. These are not complete bidirectional raw FIX captures. Do not rely on raw QuickFIX `*.messages.log` files: they can be empty with the current adapter. Complete raw wire logging is not provided by this terminal.

The order and activity tables show a recent subset. The ACK charts cover the full saved run. SQLite retains historical payloads. The terminal keeps ID indexes, open orders, unresolved operations and recent rows in memory and fetches older records on demand. Large runs still require disk space and memory for indexes and live orders.

## Tests

```sh
. .venv/bin/activate
python -m unittest discover -v
node --check gui_assets/app.js
node test_gui_controls.js
```

These tests use deterministic responses and local test gateways; they do not require a live trading account. Coverage includes FIX correlation, concurrent submission, depth planning, partial fills, funding reservations, self-cross checks, lifecycle controls, scoped mass cancellation, delayed settlement, SQLite migration/restart durability, local credential login and browser control polling races. Live testnet smoke tests are separate, explicit commands.

## Scope and limitations

- A valid reference price is not guaranteed executable liquidity. Daily and auction fallbacks must be assessed as those price types, and provider availability can change.
- The self-cross guard uses the account state visible to this process. It cannot guarantee prevention against unobserved activity from other clients or replace a venue-enforced self-trade-prevention policy.
- Large every-tick plans can require very large inventories and order counts. Planner tests and bounded live runs do not constitute a million-order execution benchmark.
- Maker runs continue until explicitly stopped. Elapsed time, cumulative filled notional and reference-price movements do not end a run. Old saved-profile fields `duration_seconds`, `max_filled_quote` and `max_mid_move_bps` are ignored. Existing orders may execute before cancellation completes; depth targets are not loss limits.
- Connection recovery and read-only reconciliation operate while the server process remains running. Missing, mismatched or transitional status replies keep uncertain requests blocked; they are not evidence that an order was never placed. Mass-cancel outcomes remain reviewable through Activity → Reconcile.
- Testnet endpoints, deployed funding formats and the bundled market catalog must be reviewed when the venue changes. This checkout does not advertise mainnet support.

## Documentation and source layout

| Path | Purpose |
| --- | --- |
| [CLI guide](docs/cli.md) | Commands, examples and FIX field/session mappings. |
| [GUI guide](docs/gui.md) | Trading, funding, references, maker settings and lifecycle details. |
| [Legacy maker guide](docs/legacy-maker.md) | Earlier standalone maker and its separate requirements. |
| [FIX 4.4 specification](upstream/docs/fix44-spec.html) | Bundled venue specification. Open locally or serve as static HTML. |
| `cli.py`, `curated` | Interactive and scripted CLI. |
| `gui.py`, `gui_core.py`, `gui_assets/` | Local HTTP service, shared connections and browser interface. |
| `event_maker.py`, `dense_grid.py`, `gui_strategies.py`, `scripts/` | Every-tick planning, execution and job management. |
| `gui_mass_cancel.py`, `gui_store.py` | Reviewed mass cancellation and incremental durable state. |
| `external_prices.py`, `treasury_prices.py`, `gui_funds.py` | Price sources and funding. |
| `upstream/` | Vendored SDK, dictionary, certificate, funding helpers and provenance. |

The upstream snapshots are identified in [FIX source provenance](upstream/SOURCE.json) and [Desk source provenance](upstream/mm-desk-cli/SOURCE.json). This snapshot does not specify a project license; no redistribution permission should be inferred from the presence of vendored files. Third-party dependencies retain their respective licensing terms.
