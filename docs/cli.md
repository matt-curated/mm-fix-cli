# Curated FIX CLI

A testnet command line for the 42 markets in the Curated app catalog. It uses the bundled, unmodified `curated_fix` SDK and QuickFIX dictionary. It supports an interactive shell, individual commands and command files.

## Quick start

Complete the account setup in [the main README](../README.md), then run:

```bash
cd mm-fix-cli
./curated doctor
./curated shell
```

Inside the shell:

```text
help
sessions
ping DC
markets --apps Maple MATIC
snapshot btc_usdt
subscribe btc_usdt eth_usdt --name crypto
watch --seconds 10 --session MD
unsubscribe crypto
orders
quit
```

`shell` opens DC, MD and OE once. A single subscription can contain all 42 markets: `subscribe --name all42`. Omit symbols on `snapshot` to request every catalog market. The six app names are `NStand`, `Maple`, `Covalent`, `Wallet Hub`, `ATrade` and `MATIC`; quote names containing spaces.

Manual orders can execute and **remain live after `quit`, Ctrl-C or disconnection**. The CLI does not enable account-wide CancelOnDisconnect (21000). Use `cancel`, or the bounded `smoke --orders` test, which cancels only the orders it creates. Starting another CLI with the same CompID/session role while one is already connected can disrupt the existing session; use one shell at a time.

## One automatic order test

```bash
# Read-only: DC metadata, AF order check, 42 MD snapshots.
./curated smoke

# Also log on OE; place a small post-only bid and offer, then cancel both.
./curated smoke --orders --symbol btc_usdt --quantity 0.0001 --max-notional 10
```

The order test derives passive prices from the current book, checks tick/lot/minimum notional, verifies OE and DC reports and MD level updates, and checks final open orders. It requires an initially empty account and a fresh two-sided book. `10` is a cap in the selected market's **quote currency**, not a universal USD conversion. Interrupting the test attempts cleanup and writes an interrupted result; unconfirmed cancellation IDs are reported explicitly.

## Manual order lifecycle

First inspect `snapshot btc_usdt`. These prices illustrate syntax; choose the price you intend to test. The post-only flag prevents this limit order from taking liquidity on entry. It can still be filled later.

```text
order btc_usdt buy 0.0001 --price 40000 --post-only --max-notional 10 --name bid
status bid
replace bid --quantity 0.0001 --price 39999
status bid
cancel bid
orders
events --session DC --type 8 --limit 10
```

`last` always names the newest submitted order or OCO group. Named aliases exist only in the current shell or command file. `replace --quantity` sets the **new total OrderQty (38), including already filled quantity**, not the remaining quantity. Replacements generate a new ClOrdID (11) and update the alias after a successful response.

To act on an order from a previous run, use its full ClOrdID (11) or OrderID (37), with the exact symbol and side:

```text
status ORDER_ID_OR_CLORDID --symbol btc_usdt --side buy
cancel ORDER_ID_OR_CLORDID --symbol btc_usdt --side buy
replace ORDER_ID_OR_CLORDID --symbol btc_usdt --side buy --quantity 0.0001 --price 39998
```

`orders` queries current account orders and prints these identifiers. An uncertain timeout is not retried: query account/order state before resubmitting. UUIDs and the durable per-run journal allow requests to be identified across restarts.

## Other order types

Run `help order`, `help replace` or `help oco` for all flags. Prices below are syntax examples, not pricing recommendations. Conditional orders can execute when their triggers are reached.

```text
# Limit orders with explicit TimeInForce (59).
order btc_usdt buy 0.0001 --price 40000 --tif ioc
order btc_usdt buy 0.0001 --price 40000 --tif fok

# Stop-limit: OrdType (40)=4; StopPx (99) and Price (44).
order btc_usdt buy 0.0001 --type stop-limit --stop 60000 --price 60010 --direction U --name stopbid
cancel stopbid

# Stop-market: OrdType (40)=3; no Price (44).
order btc_usdt buy 0.0001 --type stop --stop 60000 --name stopmarket
cancel stopmarket

# Market-if-touched: OrdType (40)=J; no Price (44).
order btc_usdt buy 0.0001 --type mit --stop 30000 --name touched
cancel touched

# Limit parent with TP/SL templates. Child orders are created after parent fills.
order btc_usdt buy 0.0001 --price 40000 --post-only --tp-trigger 60000 --tp-price 59990 --sl-trigger 30000 --name parent
cancel parent

# OCO sell: stop-limit TP and stop-market SL.
oco btc_usdt sell 0.0001 --tp-trigger 60000 --tp-price 59990 --sl-trigger 30000 --name bracket
orders --symbol btc_usdt
cancel bracket
```

`cancel bracket` uses the OCO ListID (66). To query or replace one OCO leg, use the leg's ClOrdID (11), printed by `oco`; do not use the group alias for `status`/`replace`. For stop replacements, provide the existing `--type` when the order is not known to the shell. TP/SL children that have already been created are separate orders: query `orders` and cancel their IDs as necessary. Cancelling a filled parent does not undo fills or implicitly cancel its children.

An optional `--max-notional` on `order` caps quantity × **limit price** in quote units. It is unavailable for stop-market/MIT because a trigger price cannot cap execution price. All numeric values use exact decimal strings; positive values and market tick/lot alignment are checked before submission. The exchange remains authoritative for balances, minimum notional, trigger validity and order acceptance.

## Bulk cancellation

```text
mass-cancel --symbol btc_usdt
mass-cancel --symbol btc_usdt --type stop
mass-cancel --all
orders
```

These commands affect **all account orders in the specified scope**, including those created outside this CLI. Scope is mandatory; a bare `mass-cancel` is rejected locally. A successful OrderMassCancelReport (35=r) acknowledges the request; use `orders` to check final state while per-order ExecutionReports (35=8) arrive.

## Command / session / FIX mapping

Every message identifier in this table is a **MsgType (35) value**.

| Command | Session | Request → response |
| --- | --- | --- |
| `connect`, `quit` | OE / MD / DC | Logon `A`, Logout `5` managed by QuickFIX |
| `ping ROLE` | Selected role | TestRequest `1` → Heartbeat `0`, matching TestReqID (112) |
| `markets` | DC | SecurityListRequest `x` → all SecurityList `y` fragments |
| `orders` | DC | OrderMassStatusRequest `AF` → ExecutionReport `8`, through LastRptRequested (912)=Y |
| `status` | DC | OrderStatusRequest `H` → ExecutionReport `8`, matching OrdStatusReqID (790) |
| `snapshot` | MD | MarketDataRequest `V`, SubscriptionRequestType (263)=0 → Snapshot `W` per market |
| `subscribe` | MD | `V`, SubscriptionRequestType (263)=1 → `W`, then IncrementalRefresh `X` |
| `unsubscribe` | MD | `V`, SubscriptionRequestType (263)=2; **no server ACK** |
| `order` | OE | NewOrderSingle `D` → ExecutionReport `8` |
| `replace` | OE | OrderCancelReplaceRequest `G` → ExecutionReport `8` or CancelReject `9` |
| `cancel` | OE | OrderCancelRequest `F` → ExecutionReport `8`, CancelReject `9`, or OCO ListStatus `N` |
| `mass-cancel` | OE | OrderMassCancelRequest `q` → OrderMassCancelReport `r`, then per-order reports |
| `oco` | OE | NewOrderList `E` → ListStatus `N` plus leg reports |
| `watch`, `events` | Filterable | Inspect received messages without issuing an application request |

`watch --type X` filters MsgType (35)=X; `orders --type stop` filters OrderTypeFilter (21030)=2. `order --type stop` sets OrdType (40)=3. These flags intentionally refer to different fields; the command help and output identify the tags.

`subscribe --entries bid offer trade` selects MDEntryType (269)=0/1/2. Depth is MarketDepth (264): 0 means the gateway maximum of 500 levels; valid explicit depths are 1–500. One subscription may cover many symbols; at most 20 active subscription requests are allowed. Use `watch` in the same shell to inspect subsequent updates, or `events` for the last 1,000 buffered messages. Subscription aliases disappear at disconnect; a standalone `subscribe` command obtains initial snapshots then closes its session.

## Individual commands, command files and JSON

```bash
./curated catalog --apps Maple MATIC
./curated markets --symbol btc_usdt
./curated snapshot btc_usdt --depth 1
./curated orders
./curated script examples/readonly.commands
./curated --json --output results-001.jsonl script examples/readonly.commands
./curated --json --output shell-001.jsonl shell
```

Global options go **before** the command. `--output` creates a new JSON Lines transcript and refuses to overwrite it. `--json` uses JSON Lines on stdout as well; each FIX field is an ordered `{tag, name, value}` object, preserving repeating groups. Help text remains ordinary terminal text.

Command files use the same commands as the shell, one per line, with shell-style quoting and `#` comments. They are not shell programs: no variable expansion or external command execution. A file stops on its first error. Earlier accepted manual orders remain live if a later command fails; the CLI prints known nonterminal orders and uncertain request IDs on exit.

Every connected run creates `state/<UTC>-<unique ID>.sqlite3` and a separate QuickFIX state directory. SQLite contains complete received application messages and outbound request intents even when they are not printed during `watch`. Authentication values are not included in CLI transcripts. `--state-dir` changes the journal directory. Old journals are never reused. Session gaps/disconnections stop the run; automatic reconnect and application retries are disabled.

Exit status: 0 = completed command, 1 = validation/connection/rejection/timeout or failed smoke test, 130 = interrupted. Command success means the corresponding FIX response was received; it does not imply a fill or successful long-running trading strategy.

The FIX profile has no balance query. This CLI does not fabricate balances from order reports. Full maker mode still requires the fresh reconciled balance/cursor configuration described in [the legacy maker guide](legacy-maker.md).

## Maker and offline simulation

```bash
./curated demo
./curated maker --mode demo --apps Maple
./curated maker --mode discover
./curated maker --mode live --apps Maple
```

`maker --mode live` trades on **testnet**, retains the existing dedicated-account and fresh-balance checks, and uses the maker's **account-wide COD**, unlike manual CLI commands. It will reject the unfilled example configuration. `demo` needs no account, key or network and uses explicitly synthetic prices.

## Installation and logs

Follow [the main README](../README.md) for dependencies and private CLI
configuration outside the checkout. Global `--config` or `CURATED_CONFIG`
selects that configuration; `CURATED_PYTHON` selects the interpreter.

The SQLite journal records parsed inbound business messages (`RX`) and outbound
request intents (`TX_INTENT`). An intent is not proof of transmission or server
acceptance. Raw QuickFIX `*.messages.log` files can be empty with the current
adapter; complete bidirectional raw wire logging is not provided.

A journal that passes 512 MB continues in `<name>.part2.sqlite3`,
`<name>.part3.sqlite3` and so on. Finished parts can be archived or deleted
during the run; the program never deletes them.

Use `./curated --help` and `./curated COMMAND --help` for the complete flags.
