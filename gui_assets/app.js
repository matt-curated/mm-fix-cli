'use strict';
const $=id=>document.getElementById(id), esc=x=>String(x??'').replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
let state={markets:[],balances:[],orders:[],operations:[],jobs:[],profiles:{},logs:[]},csrf='',selected='btc_usdt',side='buy',direction='deposit',marketKey='',assetKey='',profileKey='',page='trade',polling=false,orderBusy=false,toastTimer;
const pending=new Map(), selectedMarkets=new Set(['btc_usdt']), jobRequests=new Set();
let massPreview=null,massExpireTimer;
let jobsMarkup=null,jobInteraction=null,jobsRenderPending=false,jobInteractionTimer;
const terminal=new Set(['2','4','8','C']), activeJobs=new Set(['starting','running','waiting','pausing','paused','cancelling','mass_cancelling','stopping']);
const quotingJobs=new Set(['starting','running','waiting']);
const statuses={'0':'New','1':'Part filled','2':'Filled','4':'Cancelled','8':'Rejected','A':'Pending','6':'Cancelling','C':'Expired'};
function number(x,max=8){if(x===null||x===undefined||x==='')return '—';const parts=String(x).split('.');if(Number(parts[0])===0&&parts[1]&&/^0+[^0]/.test(parts[1]))max=Math.min(18,Math.max(max,parts[1].search(/[1-9]/)+4));return parts[0].replace(/\B(?=(\d{3})+(?!\d))/g,',')+(parts[1]?'.'+parts[1].slice(0,max).replace(/0+$/,''):'').replace(/\.$/,'');}
const short=x=>x?String(x).slice(0,8)+'…'+String(x).slice(-6):'—';
const localTime=x=>x?new Date(x).toLocaleTimeString('en-GB',{hour12:false}):'—';
const pair=s=>String(s||'').toUpperCase().replace('_',' / ');
const ms=x=>x===null||x===undefined?'—':number(Number(x).toFixed(2),2)+' ms';
const badge=(text,kind='')=>`<span class="badge ${kind}">${esc(text)}</span>`;
const opBadge=o=>badge(o.phase==='rejected'?'Rejected':o.status,o.status==='completed'?'good':['failed','unknown'].includes(o.status)?'bad':['queued','running'].includes(o.status)?'wait':'');
function toast(text,error=false){$('toast').textContent=text;$('toast').className=error?'error':'';$('toast').hidden=false;clearTimeout(toastTimer);toastTimer=setTimeout(()=>$('toast').hidden=true,error?10000:5000);}
function navigate(name){page=name;location.hash=name;document.querySelectorAll('.page').forEach(x=>x.classList.toggle('active',x.id==='page-'+name));document.querySelectorAll('.nav').forEach(x=>x.classList.toggle('active',x.dataset.page===name));syncAckPanel();}
function renderLogin(){const required=!!state.login_required;$('login-panel').hidden=!required;$('workspace').hidden=required;$('main-navigation').hidden=required;if(required){$('connect').disabled=true;$('connect').textContent='Sign in';$('account').textContent='Not signed in';$('refresh').disabled=true;$('connection-note').textContent='Sign in with your master key.';$('footer-status').textContent='Local login required.';}return required;}
function clearLoginSecrets(){$('login-master-key').value='';}
async function submitLogin(){
 const button=$('login-submit');if(button.disabled)return;button.disabled=true;button.textContent='Connecting…';$('login-error').textContent='';
 let payload;
 try{
  payload={master_key:$('login-master-key').value.trim()};
  clearLoginSecrets();
  const response=await fetch('/api/login',{method:'POST',headers:{'Content-Type':'application/json','X-CSRF-Token':csrf},body:JSON.stringify(payload)});
  const result=await response.json();
  if(!response.ok)throw Error(result.error||'Local login could not be completed.');
  $('login-form').reset();await refresh();toast('Account verified. Connecting sessions and loading account data.');
 }catch(error){$('login-error').textContent=error.message||'Local login could not be completed. Re-enter your master key to try again.';}
 finally{if(payload)delete payload.master_key;clearLoginSecrets();button.disabled=false;button.textContent='Sign in & connect';}
}
async function request(kind,payload={}){const id=crypto.randomUUID();let response;try{response=await fetch('/api/action',{method:'POST',headers:{'Content-Type':'application/json','X-CSRF-Token':csrf},body:JSON.stringify({request_id:id,kind,payload})});}catch(e){toast('Request delivery is uncertain. Inspect Activity before submitting again.',true);throw e;}
 const result=await response.json();if(!response.ok)throw Error(result.error||response.statusText);
 return new Promise((resolve,reject)=>{pending.set(id,{resolve,reject});refresh();});}
async function guarded(fn){try{return await fn();}catch(e){toast(e.message||String(e),true);}}
async function refresh(){if(polling)return;polling=true;try{const r=await fetch('/api/state');if(!r.ok)throw Error('Local server is unavailable. Reload this page to reconnect.');state=await r.json();render();for(const [id,p]of pending){const op=state.operations.find(o=>o.id===id);if(op&&!['queued','running'].includes(op.status)){pending.delete(id);if(op.status==='completed')p.resolve(op);else p.reject(Error(op.error||op.status));}}}catch(e){$('footer-status').textContent=e.message;}finally{polling=false;}}
function chooseMarket(symbol){selected=symbol;$('order-symbol').value=symbol;renderMarkets();renderBook();updateOrderEstimate();}
function render(){syncAckPanel();if(renderLogin())return;const connected=!!state.connected;$('connect').textContent=connected?'Connected':'Connect';$('connect').disabled=connected||state.operations.some(o=>o.kind==='connect'&&['queued','running'].includes(o.status));$('refresh').disabled=!connected;$('account').textContent=state.account?((state.account.sender_comp_id||'Configured account')+' / #'+(state.account.mm_id??'—')):'Not signed in';$('wallet-address').textContent=state.account?.evm||'—';$('sessions').innerHTML=['OE','MD','DC'].map(x=>`<span><i class="dot ${state.sessions?.[x]?'':'off'}"></i>${x}</span>`).join('');$('connection-note').textContent=state.error||state.refresh_error||(connected?'Authenticated · Shared FIX session':'Your keys stay on this computer.');$('connection-note').classList.toggle('red',!!(state.error||state.refresh_error));$('footer-status').textContent=state.last_refresh?'Account refreshed '+localTime(state.last_refresh):'Ready when you are.';
 const key=state.markets.map(m=>m.symbol).join('|');if(key!==marketKey){marketKey=key;const apps=[...new Set(state.markets.flatMap(m=>m.apps))].sort();for(const id of ['app-filter','strategy-app']){const value=$(id).value;$(id).innerHTML='<option value="">All Curated apps</option>'+apps.map(a=>`<option>${esc(a)}</option>`).join('');$(id).value=value;}$('order-symbol').innerHTML=state.markets.map(m=>`<option value="${esc(m.symbol)}">${esc(pair(m.symbol))}</option>`).join('');if(!state.markets.some(m=>m.symbol===selected)&&state.markets.length)selected=state.markets[0].symbol;$('order-symbol').value=selected;renderStrategyMarkets();}
 const ak=state.balances.map(b=>b.token).join('|');if(ak!==assetKey){assetKey=ak;const value=$('transfer-token').value;$('transfer-token').innerHTML=state.balances.map(b=>`<option value="${esc(b.token)}">${esc(b.symbol)}</option>`).join('');$('transfer-token').value=state.balances.some(b=>b.token===value)?value:state.balances.find(b=>b.symbol==='EUR')?.token||state.balances[0]?.token||'';}
 const pk=Object.keys(state.profiles).join('|');if(pk!==profileKey){profileKey=pk;$('profile-select').innerHTML='<option value="">Saved profiles</option>'+Object.keys(state.profiles).map(x=>`<option>${esc(x)}</option>`).join('');}
 $('place-order').disabled=orderBusy||!connected||state.operations.some(o=>o.kind==='order'&&['queued','running','unknown'].includes(o.status));renderMarkets();renderBook();renderOrders();renderAssets();renderTransfers();renderJobs();renderSources();renderActivity();updateTransferAvailable();
 const acks=state.operations.filter(o=>o.kind==='order'&&o.ack_ms!=null),latest=acks.at(-1);
 $('latest-latency').innerHTML=latest?`${number(latest.ack_ms.toFixed(2),2)}<small> ms</small>`:'—<small> ms</small>';
 // The history strip covers recent account orders, independent of the run charts.
 const values=acks.map(o=>o.ack_ms).sort((a,b)=>a-b),n=values.length;
 $('metric-last').textContent=ms(latest?.ack_ms);
 $('metric-p50').textContent=ms(n?(values[Math.floor((n-1)/2)]+values[Math.floor(n/2)])/2:null);
 $('metric-p95').textContent=ms(n?values[Math.ceil(n*.95)-1]:null);
 $('metric-count').textContent=number(n,0);
}
function renderMarkets(){const search=$('market-search').value.toLowerCase(),app=$('app-filter').value;const rows=state.markets.filter(m=>(!app||m.apps.includes(app))&&m.symbol.includes(search.replace('/','_').replace(/ /g,'')));$('market-count').textContent=rows.length;$('market-list').innerHTML=rows.map(m=>`<button class="market-row ${m.symbol===selected?'active':''}" data-market="${esc(m.symbol)}"><span><strong>${esc(pair(m.symbol))}</strong><small>${esc(m.apps.join(' · '))}</small></span><span class="market-bid">${esc(number(m.bid,6))}</span></button>`).join('')||'<div class="empty">No markets to show.</div>';}
function renderBook(){const m=state.markets.find(x=>x.symbol===selected);if(!m)return;$('selected-pair').textContent=pair(m.symbol);$('market-meta').textContent=`Tick ${m.tick} · Lot ${m.lot} · ${m.apps.join(' / ')}`;$('book-freshness').textContent=m.book_age_ms==null?'No feed':m.book_age_ms<20000?'● Live':'Stale';$('price-unit').textContent=m.quote_symbol;$('quantity-unit').textContent=m.base_symbol;const render=(rows,id,reverse)=>{const max=Math.max(...rows.map(x=>Number(x[1])),1);const list=reverse?[...rows].reverse():rows;$(id).innerHTML=list.length?list.map(([p,q])=>`<div class="book-row" data-price="${esc(p)}"><i class="bar" data-width="${Math.round(Number(q)/max*80)}"></i><span>${esc(number(p,8))}</span><span>${esc(number(q,8))}</span><span>${esc(number((Number(p)*Number(q)).toFixed(2),2))}</span></div>`).join(''):'<div class="empty">No resting orders</div>';$(id).querySelectorAll('[data-width]').forEach(x=>x.style.width=x.dataset.width+'%');};render(m.asks,'asks',true);render(m.bids,'bids',false);if(m.bid&&m.ask){const mid=(Number(m.bid)+Number(m.ask))/2;$('mid').textContent=number(mid.toFixed(8),8);$('spread').textContent=`Spread ${((Number(m.ask)-Number(m.bid))/mid*10000).toFixed(1)} bps`;}else{$('mid').textContent='—';$('spread').textContent='No two-sided book';}}
function ownerLabel(o){if(o.owner==='manual')return 'Manual';if(!o.owner||o.owner==='external')return 'Other client';return state.jobs.find(j=>j.id===o.owner)?.name||'Script';}
function renderOrders(){const active=state.orders.filter(o=>!terminal.has(o.status)&&o.listed_open!==false);$('open-count').textContent=number(state.open_orders_total??active.length,0)+' open';const note=$('order-view-note');note.hidden=!(state.open_orders_truncated||$('order-filter').value==='all'&&state.orders_truncated);note.textContent=state.open_orders_truncated?'Showing '+number(active.length,0)+' of '+number(state.open_orders_total,0)+' open orders. Filters apply to the displayed subset.':$('order-filter').value==='all'&&state.orders_truncated?'Showing '+number(state.orders.length,0)+' of '+number(state.orders_total,0)+' recorded orders, with open orders prioritised. Filters apply to this subset.':'';const owner=$('owner-filter').value;const rows=($('order-filter').value==='open'?active:state.orders).filter(o=>owner==='all'||owner==='manual'&&o.owner==='manual'||owner==='scripts'&&o.owner!=='manual'&&o.owner!=='external').slice().reverse();$('orders-body').innerHTML=rows.map(o=>{const op=state.operations.find(x=>x.kind==='order'&&x.cl_ord_id===o.cl_ord_id);const isOpen=!terminal.has(o.status)&&o.listed_open!==false;return `<tr><td><strong>${esc(pair(o.symbol))}</strong><div class="sub" title="${esc(o.order_id)}">${esc(short(o.order_id))}</div></td><td>${badge(o.side==='1'?'Buy':'Sell',o.side==='1'?'good':'bad')}</td><td class="number">${esc(number(o.price))}</td><td class="number">${esc(number(o.quantity))}<div class="sub">${esc(number(o.filled||'0'))} filled</div></td><td>${esc(ownerLabel(o))}</td><td>${badge(statuses[o.status]||o.status,o.status==='8'?'bad':o.status==='0'?'good':'')}</td><td class="latency">${esc(ms(op?.ack_ms))}</td><td>${isOpen?`<button class="danger" data-cancel="${esc(o.order_id)}">Cancel</button>`:''}</td></tr>`;}).join('')||'<tr><td colspan="8"><div class="empty">No orders in this view.</div></td></tr>';}
function renderAssets(){const query=$('asset-search').value.toUpperCase();$('assets-body').innerHTML=state.balances.filter(b=>b.symbol.includes(query)).map(b=>`<tr><td><div class="asset-symbol"><span class="coin">${esc(b.symbol.slice(0,3))}</span><strong>${esc(b.symbol)}</strong></div></td><td class="number" title="${esc(b.available)}">${esc(number(b.available))}</td><td class="number">${esc(number(b.reserved))}</td><td class="number">${esc(number(b.wallet))}</td><td><button class="link" data-asset="${esc(b.token)}">Transfer ↗</button></td></tr>`).join('')||'<tr><td colspan="5"><div class="empty">Connect to view balances.</div></td></tr>';}
function updateTransferAvailable(){const asset=state.balances.find(x=>x.token===$('transfer-token').value);$('transfer-available').textContent='Available: '+(asset?number(asset[direction==='deposit'?'wallet':'available'])+' '+asset.symbol:'—');}
function renderTransfers(){$('transfers-body').innerHTML=state.operations.filter(o=>o.kind==='transfer').slice().reverse().map(o=>`<tr><td>${localTime(o.created_at)}</td><td>${esc(o.transfer?.direction||'Transfer')}</td><td>${esc(o.transfer?.symbol||'—')} <span class="number">${esc(number(o.transfer?.amount))}</span></td><td>${opBadge(o)}<div class="sub">${esc(o.phase||'')}</div></td><td class="number" title="${esc(o.txhash||'')}">${esc(o.txhash?short(o.txhash):o.pool_request_id||'—')}</td><td><button class="link" data-detail="${esc(o.id)}">Details</button>${o.status==='unknown'?` · <button class="link" data-reconcile="${esc(o.id)}">Reconcile</button>`:''}</td></tr>`).join('')||'<tr><td colspan="6"><div class="empty">No GUI transfers yet. Earlier funding is reflected in your balances.</div></td></tr>';}
function renderStrategyMarkets(){const app=$('strategy-app').value;$('strategy-markets').innerHTML=state.markets.filter(m=>!app||m.apps.includes(app)).map(m=>`<label><input type="checkbox" value="${esc(m.symbol)}" ${selectedMarkets.has(m.symbol)?'checked':''}>${esc(pair(m.symbol))}</label>`).join('')||'<span class="muted">Connect to select markets.</span>';}
const defaultBands=[{percent:'0.1',bid_target:'10000',ask_target:'10000'},{percent:'0.5',bid_target:'50000',ask_target:'50000'},{percent:'2',bid_target:'100000',ask_target:'100000'}];
function readBands(){return [...$('depth-bands').querySelectorAll('.band-row')].map(row=>Object.fromEntries([...row.querySelectorAll('input')].map(x=>[x.dataset.field,x.value])));}
function renderBands(bands){$('depth-bands').innerHTML=bands.map((b,i)=>`<div class="band-row"><input aria-label="Band ${i+1} distance percent" data-field="percent" inputmode="decimal" value="${esc(b.percent)}" required><input aria-label="Band ${i+1} bid target" data-field="bid_target" inputmode="decimal" value="${esc(b.bid_target)}" required><input aria-label="Band ${i+1} ask target" data-field="ask_target" inputmode="decimal" value="${esc(b.ask_target)}" required><button type="button" class="link remove-band" aria-label="Remove band ${i+1}" data-remove-band="${i}">×</button></div>`).join('');updateTarget();}
// A running older Python server can serve newer static files before it restarts.
let defaultInFlight=0;
function configureMakerWindow(bootstrap){
 const uncapped=bootstrap.uncapped_maker===true;
 defaultInFlight=uncapped?0:32;
 const input=$('max-in-flight'),hint=$('in-flight-hint')||input.nextElementSibling;
 input.min=uncapped?'0':'1';
 input.value=defaultInFlight;
 if(hint)hint.textContent=uncapped?'0 removes the local limit on orders and cancels awaiting a reply. Enter a positive number to set a limit. Venue rate limits still apply.':'This server requires a positive limit. Restart the updated server and reload to use 0.';
}
function inFlightLimit(value){return value>0?Number(value):defaultInFlight;}
function settings(){return {script:$('script').value,name:$('strategy-name').value,symbols:[...selectedMarkets],bands:readBands(),depth_model:'every_tick_bands_v2',reference_mode:'external',allow_daily_reference:$('allow-daily').checked,refresh_seconds:Number($('refresh-seconds').value),max_in_flight:Number($('max-in-flight').value)};}
function loadSettings(p){if(!p.bands||p.reference_mode!=='external'){toast('Legacy profile: its level-based depth and book/fixed prices have not been loaded. Configure percentage bands and save a new profile.',true);return false;}invalidatePreview();for(const [id,key]of [['script','script'],['refresh-seconds','refresh_seconds']])if(p[key]!=null)$(id).value=p[key];$('max-in-flight').value=inFlightLimit(p.max_in_flight);selectedMarkets.clear();p.symbols.forEach(s=>selectedMarkets.add(s));$('allow-daily').checked=!!p.allow_daily_reference;renderBands(p.bands);renderStrategyMarkets();renderSources();return true;}
function updateTarget(){const b=readBands().at(-1);$('depth-target').textContent=b?'Outer minimum per market: bid '+number(b.bid_target,2)+' / ask '+number(b.ask_target,2)+' · quote currency':'';}
function bandTable(bands,planned=false,neutral=false){
 const tickCounts=bands.some(b=>b.bid_full_ticks!=null||b.ask_full_ticks!=null);
 return `<div class="table-wrap"><table class="band-results"><thead><tr><th>Band</th><th>Bid ${planned?'planned':'actual'} / target</th><th>Ask ${planned?'planned':'actual'} / target</th>${tickCounts?'<th>Eligible ticks · bid / ask</th>':''}</tr></thead><tbody>${bands.map(b=>`<tr><td>±${esc(b.percent)}%</td><td class="${neutral?'muted':b.bid_met?'green':'red'}">${number(b.bid_actual,2)} / ${number(b.bid_target,2)} ${b.bid_met?'✓':''}</td><td class="${neutral?'muted':b.ask_met?'green':'red'}">${number(b.ask_actual,2)} / ${number(b.ask_target,2)} ${b.ask_met?'✓':''}</td>${tickCounts?`<td title="${esc([b.bid_blocked_reason,b.ask_blocked_reason].filter(Boolean).join('; '))}">${esc(number(b.bid_feasible_ticks,0))} / ${esc(number(b.ask_feasible_ticks,0))}${b.bid_blocked_reason||b.ask_blocked_reason?' · constrained':''}</td>`:''}</tr>`).join('')}</tbody></table></div>`;
}

function renderSources(){const rows=(state.external_prices||[]).map(r=>r.reference_kind==='daily'?{...r,eligible:r.status==='daily_reference'&&$('allow-daily').checked}:r),filter=$('source-filter').value;const ready=rows.filter(r=>r.eligible).length,live=rows.filter(r=>r.eligible&&r.status==='ready').length,auction=rows.filter(r=>r.eligible&&r.status==='auction_fallback').length,daily=rows.filter(r=>r.eligible&&r.status==='daily_reference').length,secondary=rows.filter(r=>r.eligible&&r.status==='secondary_fallback').length;$('source-summary').textContent=ready+' / '+rows.length+' usable · '+live+' live · '+secondary+' last secondary · '+auction+' auction · '+daily+' daily';$('price-sources').innerHTML=rows.filter(r=>filter==='all'||filter==='selected'&&selectedMarkets.has(r.symbol)||filter==='blocked'&&!r.eligible).map(r=>`<div class="source-row"><div class="source-top"><strong>${esc(pair(r.symbol))}</strong>${badge(r.status.replaceAll('_',' '),r.eligible&&r.status==='ready'?'good':'wait')}</div><div class="source-price">${esc(number(r.price))}<small>${esc(r.symbol.split('_')[1].toUpperCase())} per ${esc(r.symbol.split('_')[0].toUpperCase())}</small></div><a class="link source-link" href="${esc(r.source_url)}" target="_blank" rel="noreferrer">${esc(r.provider)} ↗</a><div class="sub">${esc(r.cadence)}${r.asof_date?' · '+esc(r.asof_date):r.published_at?' · quoted '+localTime(r.published_at):r.received_at?' · received '+localTime(r.received_at):''}</div>${r.cusip?`<div class="sub">CUSIP ${esc(r.cusip)} · issued ${esc(r.issue_date)} · matures ${esc(r.maturity_date)}</div>`:''}${r.usd_price?`<div class="sub">$${esc(number(r.usd_price,6))} per $100 face · ${esc(r.price_convention)}</div><div class="sub">${esc(r.conversion_source||'')} · USD/${esc(r.symbol.split('_')[1].toUpperCase())} ${esc(r.usd_per_quote_token||'—')}</div>`:''}${r.candidate_times?`<div class="sub">Last secondary: ${r.candidate_times.last_secondary?new Date(r.candidate_times.last_secondary).toISOString().replace('T',' ').replace('.000Z',' UTC'):'not available'} · Auction: ${r.candidate_times.auction?new Date(r.candidate_times.auction).toISOString().replace('T',' ').replace('.000Z',' UTC'):'not available'}</div>`:''}${r.identity_note?`<div class="sub">${esc(r.identity_note)}</div>`:''}${r.reason?`<p class="source-reason">${esc(r.reason)}</p>`:''}</div>`).join('')||'<div class="empty">Select markets to inspect their price sources.</div>';}

const marketStateLabels={queued:'Queued for initial depth',building:'Building tick coverage',maintaining:'Maintaining depth',replenishing:'Replenishing from OE',blocked:'Price constraints',reference_unavailable:'Reference unavailable',funding_wait:'Waiting for funds',partial:'Some band targets unavailable',paused:'Paused — orders retained',pausing:'Pausing',cancelling:'Cancelling script orders',stopped:'Stopped',interrupted:'Interrupted',waiting:'Waiting'};
function marketDepthCard(job,symbol,d){
 const ended=!activeJobs.has(job.status),status=ended?job.status:d.status||(d.all_met?'maintaining':d.source?.eligible?'queued':'reference_unavailable');
 const lifecycle={paused:job.pause_reason==='cancelled'?'Paused — orders cleared':'Paused — orders retained',pausing:'Pausing',cancelling:'Cancelling script orders',mass_cancelling:'Mass cancelling selected markets',stopping:'Stopping'}[job.status];
 const label=lifecycle||(ended?'Run '+job.status:d.all_met?'Depth & ticks met':marketStateLabels[status]||status.replaceAll('_',' '));
 const ticks=d.ticks;
 return `<div class="market-depth"><div class="source-top"><strong>${esc(pair(symbol))}</strong>${badge(label,ended?'':lifecycle?'wait':d.all_met?'good':['blocked','funding_wait'].includes(status)?'bad':'wait')}</div><div class="sub">Reference ${esc(number(d.reference))} · depth in ${esc(d.quote_currency)}</div>${d.filled_quote!=null?`<div class="sub">Cumulative fills (buy + sell): <strong>${esc(number(d.filled_quote,2))} ${esc(d.quote_currency)}</strong> · reporting only</div>`:''}${ticks?`<div class="tick-coverage"><span>Covered ticks <strong>${esc(number(ticks.covered,0))} / ${esc(number(ticks.required,0))}</strong></span>${Number(ticks.blocked)>0?`<span>${esc(number(ticks.blocked,0))} blocked by post-only constraints</span>`:''}</div>`:''}${!ended&&d.reason?`<p class="market-reason">${esc(d.reason)}</p>`:''}${ended?'<p class="sub">This run is no longer maintaining depth.</p>':''}${bandTable(d.bands||[],false,ended)}</div>`;
}
function jobControls(job){
 const id=esc(job.id),active=activeJobs.has(job.status),stateBusy=['pausing','cancelling','mass_cancelling','stopping'].includes(job.status),busy=stateBusy||jobRequests.has(job.id),connected=!!state.connected;
 if(job.settings.script==='market_monitor')return active?`<div class="job-controls"><button class="secondary small" data-stop-job="${id}" ${busy?'disabled':''}>${job.status==='stopping'?'Stopping…':'Stop monitor'}</button></div>`:'';
 const restart=`<button class="danger mass-cancel-button" data-mass-restart-job="${id}" title="Review server mass cancellation in this script’s markets, then start a new run with the same settings after verification." ${connected&&!busy?'':'disabled'}>Mass cancel &amp; run again</button>`;
 if(!active){
  const cleanup=['interrupted','cleanup_required'].includes(job.status)
   ?`<button class="danger" data-cleanup-job="${id}" ${busy||!connected?'disabled':''}>Clean up owned orders</button>`:'';
  return `<div class="job-controls">
   <button class="secondary small" data-run-again-job="${id}">Run again</button>
   ${restart}${cleanup}
  </div><p class="job-control-help">Run again loads settings for editing. Mass cancel &amp; run again cancels all account orders in these markets after confirmation, then starts a new run.</p>`;
 }
 const modern=job.settings.depth_model==='every_tick_bands_v2';
 const canPause=modern&&quotingJobs.has(job.status)&&!busy,canResume=modern&&job.status==='paused'&&!busy;
 const pauseWhy=job.status==='paused'?'This run is already paused.':!modern?'Pause is supported by event-driven runs. Stop this legacy run first.':busy?'Wait for the current control to finish.':'Pause new quoting and retain existing orders.';
 const resumeWhy=job.status!=='paused'?'Pause this run before resuming it.':busy?'Wait for the current control to finish.':!connected?'Resume this run once the connection recovers and reconciliation completes.':'Continue the paused run from current OE state.';
 return `<div class="job-controls">
  <button class="secondary small" data-pause-job="${id}" title="${esc(pauseWhy)}" ${canPause?'':'disabled'}>${job.status==='pausing'?'Pausing…':'Pause quoting'}</button>
  <button class="secondary small" data-resume-job="${id}" title="${esc(resumeWhy)}" ${canResume?'':'disabled'}>Resume</button>
  <button class="danger" data-stop-job="${id}" title="Stop new quoting and cancel only this run’s orders. Cleanup needs a working connection." ${busy?'disabled':''}>${job.status==='stopping'?'Stopping…':'Stop & cancel'}</button>
  <button class="danger mass-cancel-button" data-mass-cancel-job="${id}" title="Review cancellation of all account orders in this script’s markets, including manual orders." ${connected&&!busy?'':'disabled'}>${job.status==='mass_cancelling'?'Mass cancelling…':'Stop & mass cancel'}</button>
  ${restart}
  <button class="link owned-cancel-button" data-cancel-job-orders="${id}" title="Per-order cancellation: remove only this script’s orders and leave quoting paused." ${connected&&!busy?'':'disabled'}>${job.status==='cancelling'?'Cancelling…':'Cancel owned orders'}</button>
 </div><p class="job-control-help">Pause keeps orders. Pause, Resume and Stop remain available while disconnected. Resume waits for recovery, and Stop may still require order cleanup. Mass cancel reviews all account orders in the selected markets, including manual and other-client orders. Mass cancel &amp; run again starts a new run with the same settings after verification. Cancel owned orders uses per-order cancellation and leaves this run paused.</p>`;
}

async function runJobAction(kind,jobId){
 if(jobRequests.has(jobId))return;
 jobRequests.add(jobId);renderJobs();
 try{
  const op=await request(kind,{job_id:jobId}),status=op.result?.status;
  const needsCleanup=['script_stop','script_cleanup'].includes(kind)&&status!=='stopped';
  toast(needsCleanup?'New quoting has stopped; order cleanup still requires attention. Inspect the run status before assuming orders are cancelled.':{script_pause:'Quoting paused. Existing orders were retained.',script_resume:status==='waiting'?'Resume accepted. Waiting for connection recovery or reconciliation.':'Script resumed. OE reports drive replenishment.',script_cancel_all:'Script orders cancelled; quoting remains paused.',script_stop:'Script stopped; owned orders cleaned up.',script_cleanup:'Script cleanup finished.'}[kind]||'Script updated.',needsCleanup);
 }finally{jobRequests.delete(jobId);renderJobs();}
}
function focusedJobControl(){
 const active=document.activeElement,box=$('jobs-list');
 if(!active||!box.contains(active))return null;
 for(const attr of ['data-pause-job','data-resume-job','data-cancel-job-orders','data-stop-job','data-mass-cancel-job','data-mass-restart-job','data-run-again-job','data-cleanup-job','data-load-job','data-job-logs','data-job-detail']){
  if(active.hasAttribute(attr))return {attr,value:active.getAttribute(attr)};
 }
 if(active.tagName==='SUMMARY'&&active.parentElement?.dataset.jobMarkets)return {summary:active.parentElement.dataset.jobMarkets};
 return null;
}
function commitJobsMarkup(markup){
 if(jobInteraction){jobsRenderPending=true;return;}
 if(markup===jobsMarkup){jobsRenderPending=false;return;}
 const focused=focusedJobControl(),box=$('jobs-list');
 box.innerHTML=markup;jobsMarkup=markup;jobsRenderPending=false;
 if(focused){
  const target=focused.summary?[...box.querySelectorAll('details[data-job-markets]')].find(e=>e.dataset.jobMarkets===focused.summary)?.querySelector('summary'):[...box.querySelectorAll('button')].find(e=>e.getAttribute(focused.attr)===focused.value);
  if(target&&!target.disabled)target.focus({preventScroll:true});
 }
}
function beginJobInteraction(event){
 const target=event.target.closest?.('button,summary');
 if(!target||!$('jobs-list').contains(target))return;
 if(event.type==='keydown'&&!['Enter',' ','Spacebar'].includes(event.key))return;
 clearTimeout(jobInteractionTimer);jobInteraction={type:event.type==='keydown'?'key':'pointer'};
}
function endJobInteraction(event){
 if(!jobInteraction)return;
 if(event.type==='keyup'&&(!['Enter',' ','Spacebar'].includes(event.key)||jobInteraction.type!=='key'))return;
 if(event.type.startsWith('pointer')&&jobInteraction.type!=='pointer')return;
 // pointerup/keyup precede the browser's click event. Re-render on the next
 // task so the original control remains attached until activation finishes.
 clearTimeout(jobInteractionTimer);
 jobInteractionTimer=setTimeout(()=>{jobInteraction=null;if(jobsRenderPending)renderJobs();},0);
}
function jobRequestStats(j){
 if(j.settings.script!=='depth_maker')return '';
 const limit=inFlightLimit(j.settings.max_in_flight);
 return `<div title="Order and cancel requests awaiting a response."><span>IN FLIGHT${limit>0?'':' · NO LOCAL CAP'}</span><strong>${esc(number(j.in_flight_count,0))}${limit>0?' / '+esc(number(limit,0)):''}</strong></div><div title="Highest number of requests awaiting responses during this run."><span>PEAK IN FLIGHT</span><strong>${esc(number(j.peak_in_flight,0))}</strong></div>`;
}
function activeMaker(jobId){
 return state.jobs.some(job=>job.id===jobId&&job.settings.script==='depth_maker'&&activeJobs.has(job.status));
}
function renderJobs(){
 if(massPreview?.after==='stop'&&!activeMaker(massPreview.job_id))closeMassPreview();
 const expanded=new Set([...$('jobs-list').querySelectorAll('details[data-job-markets][open]')].map(e=>e.dataset.jobMarkets));
 const jobs=state.jobs.slice().reverse();$('running-count').textContent=jobs.filter(j=>quotingJobs.has(j.status)).length;$('job-count').textContent=jobs.length+' runs';
 const markup=jobs.map(j=>{
  const entries=Object.entries(j.depth||{}),met=entries.filter(([,d])=>d.all_met).length,active=activeJobs.has(j.status);
  const leading=active?entries.slice(0,3):[],remaining=active?entries.slice(3):entries;
  const depth=leading.map(([symbol,d])=>marketDepthCard(j,symbol,d)).join('')+(remaining.length?`<details class="all-market-depth" data-job-markets="${esc(j.id)}" ${expanded.has(j.id)?'open':''}><summary>${active?'Show '+remaining.length+' more markets':'View '+remaining.length+' markets from this run'}</summary>${remaining.map(([symbol,d])=>marketDepthCard(j,symbol,d)).join('')}</details>`:'');
  return `<div class="job-card"><div class="job-top"><div><h3>${esc(j.name)}</h3><div class="job-script">${esc(j.script_file)} · ${esc(j.id.slice(0,8))}</div></div>${badge(j.status,j.status==='running'?'good':['failed','cleanup_required','interrupted'].includes(j.status)?'bad':'wait')}</div><div class="job-stats"><div><span>MARKETS</span><strong>${j.settings.symbols.length}</strong></div><div><span>BANDS</span><strong>${j.settings.script==='market_monitor'?'—':j.settings.bands?.length||'Legacy'}</strong></div><div><span>LAST ACK</span><strong>${esc(ms(j.last_ack_ms))}</strong></div><div><span>${j.settings.depth_model==='every_tick_bands_v2'?'UPDATES':'CYCLES'}</span><strong>${j.cycles??0}</strong></div>${jobRequestStats(j)}</div>${jobControls(j)}<div class="job-actions"><span><button class="link" data-job-logs="${esc(j.id)}">View logs</button> · <button class="link" data-job-detail="${esc(j.id)}">Run details</button></span><button class="link" data-load-job="${esc(j.id)}">Load settings</button></div><p class="job-description">${esc(j.message)}</p>${j.settings.depth_model==='every_tick_bands_v2'&&active?'<p class="sub">OE execution reports trigger replenishment. Every eligible native tick is part of the grid.</p>':''}${j.legacy_depth?'<p class="muted small-text">Historical level-based run. Configure percentage bands for new runs.</p>':''}${entries.length&&active?`<div class="depth-progress">${met} / ${entries.length} markets meet both depth and tick coverage</div>`:''}${depth}</div>`;
 }).join('')||'<div class="empty big">No scripts yet.<br><small>Configure depth and start your first run.</small></div>';
 commitJobsMarkup(markup);
 const value=$('log-job').value;const options='<option value="">All scripts</option>'+jobs.map(j=>`<option value="${esc(j.id)}">${esc(j.name)}</option>`).join('');if($('log-job').innerHTML!==options){$('log-job').innerHTML=options;$('log-job').value=value;}renderLogs();
}
function discardMassPreview(){massPreview=null;clearTimeout(massExpireTimer);}
function closeMassPreview(){discardMassPreview();$('mass-cancel-dialog').close();}
async function previewMassCancel(jobId,after='stop'){
 if(jobRequests.has(jobId)||(after==='stop'&&!activeMaker(jobId)))return;
 jobRequests.add(jobId);renderJobs();
 try{
  const op=await request('script_mass_cancel_preview',{job_id:jobId,after}),p=op.result;
  if(after==='stop'&&!activeMaker(jobId))return;
  if(!p?.ticket||!Array.isArray(p.markets)||!p.markets.length)throw Error('The server did not return a valid market scope for mass cancellation.');
  if((p.after||'stop')!==after)throw Error('The server did not confirm the requested action after mass cancellation.');
  discardMassPreview();massPreview={ticket:p.ticket,job_id:jobId,after};
  const markets=p.markets||[],job=state.jobs.find(j=>j.id===jobId),seconds=Number(p.expires_in_seconds)||90;
  const restarting=after==='restart';
  $('mass-cancel-title').textContent=restarting?'Review mass cancel & run again':'Review stop & mass cancel';
  $('confirm-mass-cancel').textContent=restarting?'Confirm mass cancel & run again':'Confirm stop & mass cancel';
  $('mass-cancel-body').innerHTML=`<p><strong>${esc(job?.name||'Selected script')}</strong></p><div class="mass-cancel-scope"><strong>All account orders in these ${markets.length} markets will be cancelled.</strong><p>This includes this script’s orders, manual orders and orders from other scripts or clients in the same markets. Other markets are outside this request.${activeMaker(jobId)?' The selected script will stop.':''}</p>${restarting?'<p><strong>Only after the server verifies that these markets have no remaining account orders, a new run will start with this script’s same saved settings.</strong> It will place new orders. Other affected local makers remain paused.</p>':''}</div><div class="mass-cancel-counts"><div><span>Orders in scope</span><strong>${esc(number(p.total_orders,0))}</strong></div><div><span>This script</span><strong>${esc(number(p.script_orders,0))}</strong></div><div><span>Manual / other orders</span><strong>${esc(number(p.other_orders,0))}</strong></div></div><div class="mass-cancel-markets">${markets.map(m=>`<span>${esc(pair(m))}</span>`).join('')}</div>${p.scope_description?`<p class="sub">${esc(p.scope_description)}</p>`:''}<p class="sub">Server mass cancellation uses FIX MsgType (35)=q. Counts reflect the preview; orders in these markets may change before confirmation.</p>`;
  $('mass-cancel-status').textContent='Review expires in '+seconds+' seconds.';
  $('confirm-mass-cancel').disabled=false;$('keep-mass-cancel').textContent='Keep orders';
  $('mass-cancel-dialog').showModal();
  const ticket=p.ticket;
  massExpireTimer=setTimeout(()=>{if(massPreview?.ticket===ticket){massPreview=null;$('confirm-mass-cancel').disabled=true;$('mass-cancel-status').textContent='Review expired. Close this dialog and request a new preview.';}},seconds*1000);
 }finally{jobRequests.delete(jobId);renderJobs();}
}
async function confirmMassCancel(){
 if(!massPreview)return;
 if(massPreview.after==='stop'&&!activeMaker(massPreview.job_id))return closeMassPreview();
 const p=massPreview;discardMassPreview();jobRequests.add(p.job_id);renderJobs();
 $('confirm-mass-cancel').disabled=true;$('keep-mass-cancel').textContent='Close';$('mass-cancel-status').textContent=p.after==='restart'?'Stopping the script and verifying server mass cancellation before starting a new run…':'Stopping the script and waiting for server cancellation acknowledgements…';
 try{
  const op=await request('script_mass_cancel',{ticket:p.ticket}),result=op.result||{};
  if(p.after==='restart'){
   if(result.restart_error){const message='Mass cancellation was verified, but the new run could not start: '+result.restart_error;$('mass-cancel-status').textContent=message;toast(message,true);return;}
   if(!result.new_job_id){const message='Mass cancellation completed, but no new run was confirmed. Inspect Activity and Script manager before starting again.';$('mass-cancel-status').textContent=message;toast(message,true);return;}
   $('log-job').value=result.new_job_id;$('mass-cancel-dialog').close();toast('Mass cancellation verified; a new run started with the same settings.');
  }else{$('mass-cancel-dialog').close();toast('Script stopped; mass cancellation completed in the reviewed markets.');}
 }catch(error){
  $('mass-cancel-status').textContent='Cancellation was not confirmed. Inspect Activity and the script status before retrying.';
  throw error;
 }finally{jobRequests.delete(p.job_id);renderJobs();}
}
function loadRunAgain(jobId){
 const job=state.jobs.find(j=>j.id===jobId);if(!job||!loadSettings(job.settings))return;
 $('strategy-name').value=job.name;navigate('maker');$('strategy-form').scrollIntoView({behavior:'smooth',block:'start'});$('strategy-name').focus();
 toast('Settings loaded. Review them, then use Run script to start a new run.');
}

function invalidatePreview(){$('strategy-preview').hidden=true;$('run-script').disabled=false;}
function durationText(seconds){const n=Number(seconds);if(!Number.isFinite(n)||n<0)return '—';if(n>=86400)return number((n/86400).toFixed(1),1)+' days';if(n>=3600)return number((n/3600).toFixed(1),1)+' hours';if(n>=60)return number((n/60).toFixed(1),1)+' minutes';return Math.ceil(n)+' seconds';}
function previewMarket(m){
 const count=m.quote_count??m.grid?.order_count??m.quotes?.length??0,partial=m.status==='partial';
 if(!['ready','partial'].includes(m.status))return `<div class="preview-market"><div class="source-top"><strong>${esc(pair(m.symbol))}</strong>${badge('Waiting','wait')}</div><p class="market-reason">${esc(m.reason||'Reference or market data unavailable')}</p></div>`;
 const sample=m.quotes||[],limited=!!m.quotes_truncated||sample.length<count;
 return `<div class="preview-market"><div class="source-top"><strong>${esc(pair(m.symbol))}</strong>${badge(partial?'Partial band feasibility':'Grid ready',partial?'wait':'good')}</div><div class="preview-grid-count">${esc(number(count,0))} orders · every eligible native tick</div><div class="sub">External reference ${esc(number(m.reference))} · ${esc(m.source?.provider)} · amounts in ${esc(m.symbol.split('_')[1].toUpperCase())}</div>${m.grid?.full_tick_count!=null?`<div class="sub">${esc(number(m.grid.full_tick_count,0))} ticks in the requested range${Number(m.grid.blocked_tick_count)>0?' · '+esc(number(m.grid.blocked_tick_count,0))+' blocked by post-only constraints':''}</div>`:''}${m.reason?`<p class="market-reason">${esc(m.reason)}</p>`:''}${bandTable(m.planned_depth||[],true)}${sample.length?`<details><summary>${limited?'Sample '+sample.length+' of '+number(count,0)+' planned orders':'Planned orders ('+number(count,0)+')'}</summary>${sample.map(q=>`<div>${esc(q.side)} ${esc(q.quantity)} @ ${esc(q.price)}</div>`).join('')}${limited?'<p class="sub">The preview is abbreviated. Execution covers the full eligible tick grid.</p>':''}</details>`:''}</div>`;
}
function previewSendPolicy(p){
 const inFlight=p.max_in_flight??Number($('max-in-flight').value),rate=p.application_messages_per_second;
 const concurrency=inFlight>0?`up to ${esc(number(inFlight,0))} requests awaiting responses`:'no local cap on requests awaiting responses';
 const pacing=rate===0?'No local send-rate cap':rate>0?`Local send rate of ${esc(number(rate,2))} messages/sec`:'Concurrent submission';
 const policy=(rate===0&&inFlight===0?'No local limits on send rate or requests awaiting responses':`${pacing} · ${concurrency}`)+'. Venue rate limits still apply.';
 return `<p class="sub">${policy}</p>`+(rate>0&&p.estimated_build_seconds!=null?`<p class="sub">Minimum initial placement time: ${esc(durationText(p.estimated_build_seconds))}. Response latency, other requests and repricing can add time.</p>`:'');
}
function renderDepthPreview(p){
 const box=$('strategy-preview'),funded=p.all_funded!==false;
 box.hidden=false;box.className='preview-box';
 const count=p.total_orders??p.markets.reduce((n,m)=>n+(m.quote_count??m.grid?.order_count??m.quotes?.length??0),0);
 box.innerHTML=`<h3>Every-tick depth preview · ${p.ready_count}/${p.markets.length} markets fully feasible</h3><div class="grid-size"><span>Planned open orders</span><strong>${esc(number(count,0))}</strong></div>${previewSendPolicy(p)}<p>Cumulative minimum depth before submission. Lot size and per-order minimums can increase funding above the targets. An empty book can be seeded from the external reference.</p>`+p.markets.map(previewMarket).join('<hr>')+'<hr><h3>Funding for the full eligible grid</h3>'+(p.budgets||[]).map(b=>`<div class="${b.sufficient?'green':'red'}">${esc(b.symbol)} required ${esc(number(b.required))} · available ${esc(number(b.available))}</div>`).join('')+(!funded?'<p class="market-reason"><strong>Available balances cannot fund this grid.</strong> You can start the run; affected markets wait for funding while other eligible markets continue.</p>':'');
 $('run-script').disabled=false;
}

function renderLogs(){const filter=$('log-job').value;const rows=state.logs.filter(x=>!filter||x.job_id===filter).slice(-80);const box=$('job-logs'),atBottom=box.scrollHeight-box.scrollTop-box.clientHeight<30;box.innerHTML=rows.map(x=>`<div class="log-line ${x.level==='error'?'log-error':''}"><span class="log-time">${localTime(x.at)}</span>${esc(x.message)}</div>`).join('')||'<span class="log-time">Waiting for script events…</span>';if(atBottom)box.scrollTop=box.scrollHeight;}
function renderActivity(){const filter=$('activity-filter').value;const rows=state.operations.filter(o=>filter==='all'||filter==='scripts'&&o.kind.startsWith('script')||o.kind===filter).slice().reverse();$('activity-body').innerHTML=rows.map(o=>`<tr><td>${esc(o.kind.replaceAll('_',' '))}<div class="sub">${localTime(o.created_at)}</div></td><td>${esc(o.payload.symbol?pair(o.payload.symbol):(o.transfer?.symbol||(o.payload.symbols?o.payload.symbols.length+' markets':'—')))}</td><td>${opBadge(o)}</td><td class="latency">${esc(ms(o.ack_ms))}</td><td class="number">${esc(ms(o.request_ms))}</td><td><span class="sub" title="${esc(o.error||o.fix_response?.text||'')}">${esc((o.error||o.fix_response?.text||o.phase||'').slice(0,70))}</span></td><td><button class="link" data-detail="${esc(o.id)}">Details</button>${(o.status==='unknown'||o.kind==='script_mass_cancel'&&o.mass_cancel?.requires_reconciliation===true)?` · <button class="link" data-reconcile="${esc(o.id)}">Reconcile</button>`:''}</td></tr>`).join('')||'<tr><td colspan="7"><div class="empty">Operations will appear here.</div></td></tr>';}
function updateOrderEstimate(){const market=state.markets.find(m=>m.symbol===selected),n=Number($('order-price').value)*Number($('order-quantity').value);$('order-notional').textContent=Number.isFinite(n)&&n>0?number(n.toFixed(8),8)+' '+(market?.quote_symbol||''):'—';}
function setSide(value){side=value;document.querySelectorAll('[data-side]').forEach(b=>b.classList.toggle('selected',b.dataset.side===side));$('place-order').textContent='Place '+side+' order';$('place-order').classList.toggle('sell-button',side==='sell');}
function setDirection(value){direction=value;document.querySelectorAll('[data-direction]').forEach(b=>b.classList.toggle('selected',b.dataset.direction===value));$('transfer-from').textContent=value==='deposit'?'Wallet':'Trading account';$('transfer-to').textContent=value==='deposit'?'Trading account':'Wallet';$('transfer-preview').hidden=true;updateTransferAvailable();}
// ACKs are aggregated by the service. Never derive run totals from chart points
// or from the dashboard's bounded list of operations.
const ackMetrics={mean_ms:'Mean latency',median_ms:'Median latency',p95_ms:'P95 latency',count:'Total ACKs'};
const ackDefinitions={
 all:'Each timed FIX response counts once, including rejects.',
 accepted:'Charts count only timed FIX responses that accepted a request.',
 rejected:'Charts count only timed FIX responses that rejected a request.',
};
const ackStamp=new Intl.DateTimeFormat('en-GB',{day:'2-digit',month:'short',hour:'2-digit',minute:'2-digit',second:'2-digit'});
const ackScaleLabel=new Intl.NumberFormat('en-US',{notation:'compact',maximumSignificantDigits:3});
let ackEnabled=false,ackViewer=false,ackOptions='',ackQuery='',ackRequest,ackTimer,ackSeries,ackCursor;

function setupAckPanel(bootstrap){
 if(bootstrap.ack_stats!==true)return;
 ackEnabled=true;
 $('ack-panel').hidden=false;
 $('ack-charts').innerHTML=Object.entries(ackMetrics).map(([metric,label])=>
  '<div class="ack-card"><h3>'+label+'</h3><strong id="ack-total-'+metric+'"></strong>'+
  '<div class="ack-plot"><div class="ack-scale" aria-hidden="true"></div>'+
  '<canvas id="ack-'+metric+'" tabindex="0" aria-label="'+label+' per interval" aria-describedby="ack-readout"></canvas>'+
  '<i hidden></i></div><div class="ack-axis" aria-hidden="true"></div></div>'
 ).join('');
 for(const metric of Object.keys(ackMetrics)){
  const canvas=$('ack-'+metric);
  canvas.onpointermove=canvas.onpointerdown=e=>{
   if(!ackSeries)return;
   const box=canvas.getBoundingClientRect();
   showAckBucket(Math.floor((e.clientX-box.left)/box.width*ackSeries.span/ackSeries.step));
  };
  canvas.onpointerleave=e=>{if(e.pointerType!=='touch')showAckBucket(null);};
  canvas.onblur=()=>showAckBucket(null);
  canvas.onkeydown=e=>{
   if(!ackSeries)return;
   const last=ackSeries.last,index=ackCursor??last;
   const targets={ArrowLeft:index-1,ArrowRight:index+1,Home:0,End:last,Escape:null};
   if(Object.hasOwn(targets,e.key)){e.preventDefault();showAckBucket(targets[e.key]);}
  };
 }
 for(const id of ['ack-job','ack-scope','ack-outcome','ack-interval'])$(id).onchange=syncAckPanel;
 $('ack-refresh').onclick=()=>{
  if(ackViewer)refreshAckJobs();
  ackQuery='';
  syncAckPanel();
 };
 document.addEventListener('visibilitychange',syncAckPanel);
 if(typeof ResizeObserver!=='undefined')new ResizeObserver(drawAckCharts).observe($('ack-charts'));
 else window.addEventListener('resize',drawAckCharts);
}

function ackStatus(message){
 $('ack-status').textContent=message;
 $('ack-status').hidden=!message;
}
function syncAckPanel(){
 if(!ackEnabled)return;
 const visible=page==='activity'&&!document.hidden&&!state.login_required;
 const runs=visible?state.jobs.filter(j=>ackViewer||j.settings?.script==='depth_maker').reverse():[];
 const jobSelect=$('ack-job');
 if(visible){
  const latest=runs.find(j=>quotingJobs.has(j.status))||runs.find(j=>activeJobs.has(j.status))||runs[0];
  const label=j=>esc(j.name)+' · '+esc(j.id.slice(0,8))+' · '+esc(j.status);
  const options=latest?'<option value="">Follow latest · '+label(latest)+'</option>'+
   runs.map(j=>'<option value="'+esc(j.id)+'">'+label(j)+'</option>').join(''):'<option value="">No maker runs</option>';
  if(options!==ackOptions){
   const selected=jobSelect.value;
   jobSelect.innerHTML=ackOptions=options;
   jobSelect.value=runs.some(j=>j.id===selected)?selected:'';
   jobSelect.disabled=!latest;
  }
  const job=runs.find(j=>j.id===jobSelect.value)||latest;
  if(job){
   const active=activeJobs.has(job.status);
   const params=new URLSearchParams({job_id:job.id,scope:$('ack-scope').value,outcome:$('ack-outcome').value,interval:$('ack-interval').value});
   const key=params.toString()+'|'+active;
   if(key===ackQuery)return;
   resetAckPanel();
   ackQuery=key;
   ackStatus('Loading run statistics…');
   return fetchAckStats(params,active);
  }
  ackStatus(ackViewer?'No saved maker runs.':'Start a maker run to track FIX acknowledgements.');
 }
 if(ackQuery)resetAckPanel();
}
function resetAckPanel(){
 clearTimeout(ackTimer);
 ackRequest?.abort();
 ackRequest=ackSeries=ackCursor=null;
 ackQuery='';
 $('ack-refresh').disabled=false;
 $('ack-range').textContent='';
 $('ack-breakdown').hidden=$('ack-charts').hidden=$('ack-foot').hidden=true;
}

async function fetchAckStats(params,active){
 if(page!=='activity'||document.hidden||state.login_required)return;
 const request=ackRequest=new AbortController();
 $('ack-refresh').disabled=true;
 const timeout=setTimeout(()=>request.abort(),30000);
 let retry=active;
 try{
  const response=await fetch('/api/ack-stats?'+params,{signal:request.signal,cache:'no-store'});
  if(response.status===400){
   const error=await response.json();
   if(request!==ackRequest)return;
   ackStatus(error.error||'Statistics unavailable for this selection.');
   retry=false;
   return;
  }
  if(!response.ok)throw Error();
  const stats=await response.json();
  if(request!==ackRequest)return;
  if(stats.job_id!==params.get('job_id')||stats.scope!==params.get('scope')||(stats.outcome??'all')!==params.get('outcome'))throw Error();
  displayAckStats(stats);
  retry=active&&!stats.ended_at;
 }catch{
  if(request!==ackRequest)return;
  ackStatus(ackSeries?'Refresh failed. Showing the last snapshot while retrying.':'Run statistics unavailable. Retrying…');
  retry=true;
 }finally{
  clearTimeout(timeout);
  if(request===ackRequest){
   $('ack-refresh').disabled=false;
   if(retry)ackTimer=setTimeout(()=>fetchAckStats(params,active),5000);
  }
 }
}

function prepareAckSeries(stats){
 const start=Date.parse(stats.started_at),end=Date.parse(stats.ended_at||stats.as_of);
 const step=stats.interval_seconds*1000,span=Math.max(1,end-start);
 if(!Number.isFinite(span)||!(step>0))throw Error('Invalid ACK time range');
 const peaks={mean_ms:0,median_ms:0,p95_ms:0,count:0},points=new Map();
 for(const bucket of stats.buckets){
  if(!bucket.count)continue;
  const index=Math.round((Date.parse(bucket.start)-start)/step);
  points.set(index,bucket);
  for(const metric in peaks)peaks[metric]=Math.max(peaks[metric],bucket[metric]);
 }
 return {start,end,step,span,last:Math.ceil(span/step)-1,points,peaks};
}

function displayAckStats(stats){
 const previous=ackSeries;
 ackSeries=prepareAckSeries(stats);
 const {start,end,step}=ackSeries;
 if(ackCursor!=null&&previous)ackCursor=Math.floor(ackCursor*previous.step/step);
 const duration=step%3600000===0?step/3600000+'h':step%60000===0?step/60000+'m':step/1000+'s';
 $('ack-range').textContent=ackStamp.format(start)+' – '+ackStamp.format(end)+' local · '+duration+' intervals';
 // The server breaks down all responses for the request type. The summary
 // and time series below are scoped to the selected outcome.
 $('ack-breakdown').hidden=!stats.breakdown;
 if(stats.breakdown){
  for(const key of ['accepted','rejected','unclassified'])$('ack-'+key).textContent=number(stats.breakdown[key]);
  $('ack-unclassified-label').hidden=!stats.breakdown.unclassified;
 }
 $('ack-definition').textContent=ackDefinitions[stats.outcome??'all'];
 for(const metric in ackMetrics){
  $('ack-total-'+metric).textContent=metric==='count'?number(stats.summary.count):ms(stats.summary[metric]);
 }
 $('ack-charts').hidden=$('ack-foot').hidden=false;
 ackStatus(stats.summary.count?'':'No timed responses for this selection.');
 drawAckCharts();
 showAckBucket(ackCursor);
}

// Plot each bucket over its actual time span. Empty intervals have no latency,
// and therefore break the line, even when the server omits long empty stretches.
function drawAckCharts(){
 if(!ackSeries||document.hidden||page!=='activity')return;
 const {start,end,step,span,points,peaks}=ackSeries;
 const clock=t=>span>=86400000?ackStamp.format(t).slice(0,13):localTime(t);
 for(const metric in ackMetrics){
  const canvas=$('ack-'+metric),plot=canvas.parentElement;
  const width=canvas.clientWidth,height=canvas.clientHeight;
  if(!width||!height)continue;
  const ratio=window.devicePixelRatio||1;
  canvas.width=Math.round(width*ratio);
  canvas.height=Math.round(height*ratio);
  const ctx=canvas.getContext('2d');
  ctx.scale(ratio,ratio);
  const color=getComputedStyle(canvas).color,bars=metric==='count';
  const peak=peaks[metric],ceiling=peak||1;
  plot.firstElementChild.innerHTML=peak?[peak,bars&&peak%2?'':peak/2,0].map(n=>'<span>'+(n===''?'':ackScaleLabel.format(n))+'</span>').join(''):'';
  const ticks=width>230&&span<86400000?[start,start+span/2,end]:[start,end];
  plot.nextElementSibling.innerHTML=ticks.map(t=>'<span>'+clock(t)+'</span>').join('');
  if(!points.size){
   ctx.fillStyle='#687680';ctx.font='11px sans-serif';ctx.textAlign='center';
   ctx.fillText('No samples',width/2,height/2);
   continue;
  }
  ctx.fillStyle=ctx.strokeStyle=color;
  ctx.lineWidth=1.7;ctx.lineJoin=ctx.lineCap='round';
  ctx.beginPath();
  let previous=-2;
  for(const [index,bucket] of points){
   const value=bucket[metric];
   if(value==null)continue;
   const x=index*step/span*width,right=Math.min(width,(index+1)*step/span*width);
   const y=height-1-value/ceiling*(height-2);
   if(bars){
    const gap=Math.min(1,(right-x)*.07);
    ctx.fillRect(x+gap,y,Math.max(1,right-x-2*gap),height-y);
   }else{
    if(index===previous+1)ctx.lineTo(x,y);
    else ctx.moveTo(x,y);
    ctx.lineTo(right,y);
    previous=index;
   }
  }
  if(!bars)ctx.stroke();
 }
}
function showAckBucket(index){
 if(!ackSeries)return;
 const {points,start,end,step,span,last}=ackSeries;
 ackCursor=index==null?null:Math.max(0,Math.min(index,last));
 const from=start+ackCursor*step,to=Math.min(end,from+step);
 for(const metric in ackMetrics){
  const marker=$('ack-'+metric).nextElementSibling;
  marker.hidden=ackCursor===null;
  if(!marker.hidden)marker.style.left=((from-start+(to-from)/2)/span*100)+'%';
 }
 const row=points.get(ackCursor);
 $('ack-readout').textContent=ackCursor===null?'Hover a plot or use ← → to inspect an interval.':
  ackStamp.format(from)+' – '+ackStamp.format(to)+' · Mean '+ms(row?.mean_ms)+' · Median '+ms(row?.median_ms)+
  ' · P95 '+ms(row?.p95_ms)+' · '+number(row?.count??0)+(row?.count===1?' ACK':' ACKs');
}

// A statistics-only server deliberately exposes no terminal or login endpoints.
// Reuse the chart panel, remove all terminal forms and skip their event handlers.
function openAckViewer(){
 ackViewer=true;
 $('ack-saved').hidden=false;
 page='activity';
 document.title='Curated · ACK performance';
 const header=document.querySelector('header');
 const label=document.createElement('strong');
 label.className='badge';
 label.textContent='Read-only';
 header.replaceChildren(document.querySelector('.brand'),label);
 $('workspace').replaceChildren($('ack-panel'));
 document.body.replaceChildren(header,$('workspace'),$('toast'));
 document.body.className='ack-viewer';
 document.addEventListener('visibilitychange',refreshAckJobs);
 setInterval(refreshAckJobs,5000);
 refreshAckJobs();
}
async function refreshAckJobs(){
 if(polling||document.hidden)return;
 polling=true;
 try{
  const response=await fetch('/api/state',{cache:'no-store'});
  if(!response.ok)throw Error();
  const data=await response.json();
  if(!Array.isArray(data.jobs))throw Error();
  state.jobs=data.jobs;
  $('ack-jobs-error').hidden=true;
  syncAckPanel();
 }catch{
  $('ack-jobs-error').hidden=false;
 }finally{polling=false;}
}

function bindTerminalControls(){
document.querySelectorAll('[data-page]').forEach(b=>b.addEventListener('click',()=>navigate(b.dataset.page)));
document.querySelectorAll('[data-side]').forEach(b=>b.addEventListener('click',()=>setSide(b.dataset.side)));
document.querySelectorAll('[data-direction]').forEach(b=>b.addEventListener('click',()=>setDirection(b.dataset.direction)));
$('login-form').onsubmit=e=>{e.preventDefault();submitLogin();};
$('connect').onclick=()=>guarded(async()=>{await request('connect');toast('Connected to testnet.');});$('refresh').onclick=()=>guarded(async()=>{await request('refresh');toast('Balances, orders and books refreshed.');});
$('market-search').oninput=renderMarkets;$('app-filter').onchange=renderMarkets;$('order-symbol').onchange=()=>chooseMarket($('order-symbol').value);$('order-price').oninput=updateOrderEstimate;$('order-quantity').oninput=updateOrderEstimate;$('order-filter').onchange=renderOrders;$('owner-filter').onchange=renderOrders;$('asset-search').oninput=renderAssets;$('activity-filter').onchange=renderActivity;
$('order-tif').onchange=()=>{const gtc=$('order-tif').value==='gtc';$('post-only').disabled=!gtc;if(!gtc)$('post-only').checked=false;};
$('order-form').onsubmit=e=>{e.preventDefault();if(orderBusy)return;orderBusy=true;$('place-order').disabled=true;guarded(async()=>{try{const o=await request('order',{symbol:$('order-symbol').value,side,quantity:$('order-quantity').value,price:$('order-price').value,tif:$('order-tif').value,post_only:$('post-only').checked});toast('Order acknowledged · '+ms(o.ack_ms));}finally{orderBusy=false;render();}});};
$('transfer-token').onchange=()=>{$('transfer-preview').hidden=true;updateTransferAvailable();};$('transfer-amount').oninput=()=>{$('transfer-preview').hidden=true;};$('transfer-max').onclick=()=>{const b=state.balances.find(x=>x.token===$('transfer-token').value);if(b)$('transfer-amount').value=b[direction==='deposit'?'wallet':'available'];$('transfer-preview').hidden=true;};
$('transfer-form').onsubmit=e=>{e.preventDefault();guarded(async()=>{const op=await request('transfer_preview',{direction,token:$('transfer-token').value,amount:$('transfer-amount').value}),p=op.result;const box=$('transfer-preview');box.className='preview-box';box.hidden=false;box.innerHTML=`<h3>Review ${esc(p.direction)}</h3><div><strong>${esc(number(p.amount))} ${esc(p.symbol)}</strong></div><div>Wallet ⇄ Account #${p.mm_id} · Testnet</div><div>${p.simulation==='passed'?'✓ On-chain simulation passed':'Withdrawal request preview · finality follows submission'}</div><code>${esc(p.evm_address)}</code><button class="primary full" id="confirm-transfer">Confirm ${esc(p.direction)}</button><p class="fine-print">This preview expires in 90 seconds.</p>`;$('confirm-transfer').onclick=()=>guarded(async()=>{$('confirm-transfer').disabled=true;const done=await request('transfer',{ticket:p.ticket});box.hidden=true;toast('Transfer '+done.phase+'.');});});};
$('strategy-app').onchange=renderStrategyMarkets;$('strategy-markets').onchange=e=>{if(e.target.type==='checkbox'){if(e.target.checked)selectedMarkets.add(e.target.value);else selectedMarkets.delete(e.target.value);renderSources();}};$('select-markets').onclick=()=>{const app=$('strategy-app').value;state.markets.filter(m=>!app||m.apps.includes(app)).forEach(m=>selectedMarkets.add(m.symbol));renderStrategyMarkets();renderSources();invalidatePreview();};$('clear-markets').onclick=()=>{selectedMarkets.clear();renderStrategyMarkets();renderSources();invalidatePreview();};$('log-job').onchange=renderLogs;$('source-filter').onchange=renderSources;$('allow-daily').onchange=renderSources;
$('depth-bands').oninput=updateTarget;$('depth-bands').onclick=e=>{const b=e.target.closest('[data-remove-band]');if(b){const bands=readBands();if(bands.length>1){bands.splice(Number(b.dataset.removeBand),1);renderBands(bands);invalidatePreview();}}};$('add-band').onclick=()=>{const b=readBands();if(b.length>=5)return toast('At most 5 bands.',true);b.push({percent:'',bid_target:b.at(-1)?.bid_target||'10000',ask_target:b.at(-1)?.ask_target||'10000'});renderBands(b);invalidatePreview();};
$('strategy-form').addEventListener('input',invalidatePreview);$('strategy-form').addEventListener('change',invalidatePreview);
$('strategy-form').onsubmit=e=>{e.preventDefault();guarded(async()=>{const op=await request('script_start',settings());$('log-job').value=op.result.job_id;toast('Script started. Watch depth and logs in Script manager.');});};
$('preview-strategy').onclick=()=>guarded(async()=>{const input=settings();$('preview-strategy').disabled=true;try{const op=await request('script_preview',input);if(JSON.stringify(input)===JSON.stringify(settings()))renderDepthPreview(op.result);else toast('Settings changed during preview. Preview the current settings again.',true);}finally{$('preview-strategy').disabled=false;}});
$('save-profile').onclick=()=>guarded(async()=>{const name=$('strategy-name').value.trim();if(!name)throw Error('Enter a run name to save this profile.');await request('profile_save',{name,settings:settings()});toast('Profile saved.');});$('profile-select').onchange=()=>{const p=state.profiles[$('profile-select').value];if(p&&loadSettings(p))$('strategy-name').value=$('profile-select').value;};
$('close-dialog').onclick=()=>$('detail-dialog').close();
$('close-mass-cancel').onclick=closeMassPreview;$('keep-mass-cancel').onclick=closeMassPreview;$('mass-cancel-dialog').onclose=discardMassPreview;$('confirm-mass-cancel').onclick=()=>guarded(confirmMassCancel);
window.addEventListener('blur',endJobInteraction);document.addEventListener('pointerdown',beginJobInteraction,true);document.addEventListener('pointerup',endJobInteraction,true);document.addEventListener('pointercancel',endJobInteraction,true);document.addEventListener('keydown',beginJobInteraction,true);document.addEventListener('keyup',endJobInteraction,true);
document.addEventListener('click',e=>{const b=e.target.closest('button,[data-price]');if(!b)return;if(b.dataset.market)chooseMarket(b.dataset.market);if(b.dataset.price){$('order-price').value=b.dataset.price;updateOrderEstimate();}if(b.dataset.asset){$('transfer-token').value=b.dataset.asset;updateTransferAvailable();$('transfer-amount').focus();}if(b.dataset.cancel)guarded(async()=>{b.disabled=true;const o=await request('cancel',{order_id:b.dataset.cancel});toast('Cancel acknowledged · '+ms(o.ack_ms));});if(b.dataset.detail){$('detail-json').textContent=JSON.stringify(state.operations.find(x=>x.id===b.dataset.detail),null,2);$('detail-dialog').showModal();}if(b.dataset.reconcile)guarded(async()=>{await request('reconcile',{operation_id:b.dataset.reconcile});toast('Outcome reconciled.');});if(b.dataset.runAgainJob)loadRunAgain(b.dataset.runAgainJob);if(b.dataset.massCancelJob)guarded(()=>previewMassCancel(b.dataset.massCancelJob));if(b.dataset.massRestartJob)guarded(()=>previewMassCancel(b.dataset.massRestartJob,'restart'));if(b.dataset.pauseJob)guarded(()=>runJobAction('script_pause',b.dataset.pauseJob));if(b.dataset.resumeJob)guarded(()=>runJobAction('script_resume',b.dataset.resumeJob));if(b.dataset.cancelJobOrders)guarded(()=>runJobAction('script_cancel_all',b.dataset.cancelJobOrders));if(b.dataset.stopJob||b.dataset.cleanupJob)guarded(()=>runJobAction(b.dataset.stopJob?'script_stop':'script_cleanup',b.dataset.stopJob||b.dataset.cleanupJob));if(b.dataset.jobDetail){$('detail-json').textContent=JSON.stringify(state.jobs.find(x=>x.id===b.dataset.jobDetail),null,2);$('detail-dialog').showModal();}if(b.dataset.jobLogs){$('log-job').value=b.dataset.jobLogs;renderLogs();}if(b.dataset.loadJob){const j=state.jobs.find(x=>x.id===b.dataset.loadJob);if(loadSettings(j.settings))$('strategy-name').value=j.name;}});
renderBands(defaultBands);
}
(async()=>{
 try{
  const r=await fetch('/api/bootstrap');
  if(!r.ok)throw Error('Reload the local terminal to establish your session.');
  const b=await r.json();
  setupAckPanel(b);
  if(b.analytics_only===true)return openAckViewer();
  bindTerminalControls();
  csrf=b.csrf;configureMakerWindow(b);state.login_required=!!b.login_required;renderLogin();
  $('allow-daily').checked=!!b.defaults?.allow_daily_reference;
  navigate(['trade','funds','maker','activity'].includes(location.hash.slice(1))?location.hash.slice(1):'trade');
  document.body.classList.remove('booting');
  await refresh();
  setInterval(refresh,1200);
 }catch(e){toast(e.message,true);}
})();
