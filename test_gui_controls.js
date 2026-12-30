'use strict';
// Run with: node test_gui_controls.js
// Source-level DOM stub checks; real browser click/lifecycle checks run separately.
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const vm = require('node:vm');

const source = fs.readFileSync(path.join(__dirname, 'gui_assets/app.js'), 'utf8');
const bootstrap = source.indexOf("function bindTerminalControls(){");
assert(bootstrap > 0, 'UI bootstrap boundary must exist');
let replacements = 0, nextTimer = 0;
const timers = new Map(), elements = new Map();
const document = {activeElement:null};

function element(id) {
  if (elements.has(id)) return elements.get(id);
  let html = '', buttons = [];
  const node = {
    value:'', hidden:false, disabled:false,
    showModal() { this.open = true; },
    close() { this.open = false; },
    contains:target => buttons.includes(target) && target.isConnected,
    querySelectorAll:selector => selector === 'button' ? buttons : [],
  };
  Object.defineProperty(node, 'innerHTML', {
    get:() => html,
    set:value => {
      html = value;
      if (id !== 'jobs-list') return;
      replacements++;
      buttons.forEach(button => {button.isConnected = false;});
      buttons = [...value.matchAll(/<button\b([^>]*)>/g)].map(match => {
        const attrs = Object.fromEntries([...match[1].matchAll(/([\w:-]+)="([^"]*)"/g)].map(x => [x[1], x[2]]));
        return {
          tagName:'BUTTON', isConnected:true, disabled:/(?:^|\s)disabled(?:\s|$)/.test(match[1]),
          hasAttribute:name => name in attrs, getAttribute:name => attrs[name] ?? null,
          closest() { return this; },
          focus() { document.activeElement = this; },
          click(callback) { if (this.isConnected && !this.disabled) callback(); },
        };
      });
    },
  });
  elements.set(id, node);
  return node;
}
document.getElementById = element;
const context = vm.createContext({
  document, console,
  setTimeout:callback => { const id = ++nextTimer; timers.set(id, callback); return id; },
  clearTimeout:id => timers.delete(id),
});
const run = code => vm.runInContext(code, context);
function flushTimers() {
  for (const [id, callback] of [...timers]) { timers.delete(id); callback(); }
}
function button(attribute) {
  return element('jobs-list').querySelectorAll('button').find(x => x.getAttribute(attribute) === 'job');
}
run(source.slice(0, bootstrap));
run("state.connected=true;state.jobs=[{id:'job',name:'Test run',status:'paused',settings:{script:'depth_maker',symbols:['aaa_usdt'],bands:[],depth_model:'every_tick_bands_v2'},depth:{},cycles:1,message:'Paused'}];renderJobs()");

// Polling an identical snapshot must retain the actual control node.
const original = button('data-resume-job');
run('renderJobs();renderJobs()');
assert.equal(replacements, 1);
assert.equal(button('data-resume-job'), original);

// Reproduce the lost-click race: a fresh poll arrives between pointerdown and
// pointerup. A detached original node cannot dispatch its click in this stub.
context.event = {type:'pointerdown', target:original};
run("beginJobInteraction(event);state.jobs[0].message='Updated during press';renderJobs()");
assert.equal(replacements, 1);
context.event = {type:'pointerup', target:original};
run('endJobInteraction(event)');
assert.equal(replacements, 1, 'pointerup precedes click; the target must remain attached');
let clicks = 0;
original.click(() => { clicks++; run("state.jobs[0].cycles=2;renderJobs()"); });
assert.equal(clicks, 1, 'The original Resume target must receive exactly one click');
assert.equal(replacements, 1, 'Click-handler updates also wait until dispatch finishes');
flushTimers();
assert.equal(replacements, 2);
assert(element('jobs-list').innerHTML.includes('Updated during press'));
assert(!original.isConnected);

// Space activates on keyup; Enter activates on keydown. Both retain their
// control while a changing snapshot arrives, then apply the newest snapshot.
for (const key of [' ', 'Enter']) {
  const target = button('data-resume-job'), before = replacements;
  context.event = {type:'keydown', key, target};
  run('beginJobInteraction(event);state.jobs[0].cycles++;renderJobs()');
  if (key === 'Enter') target.click(() => { clicks++; });
  context.event = {type:'keyup', key, target};
  run('endJobInteraction(event)');
  if (key === ' ') target.click(() => { clicks++; });
  assert.equal(replacements, before);
  flushTimers();
  assert.equal(replacements, before + 1);
}
assert.equal(clicks, 3);

// Necessary updates preserve focus on the same still-enabled action.
document.activeElement = button('data-resume-job');
const oldFocused = document.activeElement;
run('state.jobs[0].cycles++;renderJobs()');
assert(!oldFocused.isConnected);
assert.equal(document.activeElement, button('data-resume-job'));
assert(document.activeElement.isConnected);

// A live maker must not make an old card's market-wide Stop action available.
const inactive = ['ended', 'stopped', 'failed', 'interrupted', 'cleanup_required'];
const live = ['starting', 'running', 'waiting', 'paused'];
context.mixedJobStatuses = [...inactive, ...live];
run("state.jobs.push(...mixedJobStatuses.map(status=>({...state.jobs[0],id:status,status})));renderJobs()");
const controls = element('jobs-list').querySelectorAll('button');
const control = (id, action) => controls.find(b => b.getAttribute('data-' + action) === id);
for (const status of inactive) {
  for (const action of ['stop-job','mass-cancel-job','pause-job','resume-job','cancel-job-orders']) {
    assert(!control(status,action), status + ' should hide ' + action);
  }
  for (const action of ['mass-restart-job','run-again-job']) {
    assert.equal(control(status,action)?.disabled, false, status + ' should allow ' + action);
  }
  assert.equal(!!control(status,'cleanup-job'), ['interrupted','cleanup_required'].includes(status));
}
for (const status of live) {
  for (const action of ['stop-job','mass-cancel-job','mass-restart-job','cancel-job-orders']) {
    assert.equal(control(status,action)?.disabled, false, status + ' should allow ' + action);
  }
  assert.equal(control(status,'pause-job')?.disabled, status === 'paused');
  assert.equal(control(status,'resume-job')?.disabled, status !== 'paused');
}
run('state.jobs.splice(1);renderJobs()');
// Transition actions are locked, and a monitor has no maker mass cancellation.
for (const status of ['pausing','cancelling','mass_cancelling','stopping']) {
  const html = run(`jobControls({id:'job',status:'${status}',settings:{script:'depth_maker',depth_model:'every_tick_bands_v2'}})`);
  assert.equal((html.match(/disabled/g) || []).length, 6);
}
assert(!run("jobControls({id:'monitor',status:'running',settings:{script:'market_monitor'}})").includes('mass-cancel'));

// Local lifecycle intent remains usable while FIX is disconnected. Only actions
// that need an immediate exchange cancellation preview stay network-dependent.
run('state.connected=false');
for (const status of ['running', 'waiting', 'paused']) {
  const html = run(`jobControls({id:'job',status:'${status}',settings:{script:'depth_maker',depth_model:'every_tick_bands_v2'}})`);
  const disabled = action => {
    const tag = html.match(new RegExp('<button\\b[^>]*data-' + action + '="job"[^>]*>'))?.[0];
    assert(tag, action + ' must be visible');
    return /\sdisabled(?:\s|>)/.test(tag);
  };
  assert.equal(disabled('stop-job'), false);
  assert.equal(disabled('pause-job'), status === 'paused');
  assert.equal(disabled('resume-job'), status !== 'paused');
  for (const action of ['mass-cancel-job', 'mass-restart-job', 'cancel-job-orders']) assert(disabled(action));
}
run('state.connected=true');

// Failed partial mass cancellation remains actionable for reconciliation.
element('activity-filter').value = 'all';
run("state.operations=[{id:'partial',kind:'script_mass_cancel',status:'failed',phase:'partial',mass_cancel:{requires_reconciliation:true},payload:{}},{id:'resolved',kind:'script_mass_cancel',status:'failed',phase:'partial',mass_cancel:{requires_reconciliation:false},payload:{}},{id:'unknown',kind:'order',status:'unknown',payload:{}}];renderActivity()");
const activity = element('activity-body').innerHTML;
assert(activity.includes('data-reconcile="partial"'));
assert(!activity.includes('data-reconcile="resolved"'));
assert(activity.includes('data-reconcile="unknown"'));

// In-flight flow control persists independently from total resting orders.
const pageSource = fs.readFileSync(path.join(__dirname, 'gui_assets/index.html'), 'utf8');
// During a rolling update the old process may serve the new assets from disk.
run('configureMakerWindow({})');
assert.equal(element('max-in-flight').min, '1');
assert.equal(run('settings().max_in_flight'), 32);
assert(element('in-flight-hint').textContent.includes('Restart the updated server'));
assert(run("loadSettings({script:'depth_maker',reference_mode:'external',bands:[],symbols:['aaa_usdt'],max_in_flight:96})"));
assert.equal(run('settings().max_in_flight'), 96);
assert(run("loadSettings({script:'depth_maker',reference_mode:'external',bands:[],symbols:['aaa_usdt']})"));
assert.equal(run('settings().max_in_flight'), 32);
assert(run("jobRequestStats({settings:{script:'depth_maker'},in_flight_count:3})").includes('<strong>3 / 32</strong>'));
assert(run("previewSendPolicy({application_messages_per_second:0})").includes('up to 32 requests'));
run('configureMakerWindow({uncapped_maker:true})');
assert.equal(element('max-in-flight').min, '0');
assert.equal(run('settings().max_in_flight'), 0);
assert(element('in-flight-hint').textContent.includes('0 removes the local limit'));
assert(run("previewSendPolicy({application_messages_per_second:0})").includes('No local limits on send rate or requests awaiting responses'));
for (const field of ['fill-limit', 'run-duration', 'max-move']) {
  assert(!pageSource.includes('id="' + field + '"'), 'Automatic stop thresholds must not appear in the form');
}
for (const legacyLimit of [0, 100, 'invalid']) {
  context.legacyLimit = legacyLimit;
  assert(run("loadSettings({script:'depth_maker',reference_mode:'external',bands:[],symbols:['aaa_usdt'],max_filled_quote:legacyLimit,duration_seconds:legacyLimit,max_mid_move_bps:legacyLimit,refresh_seconds:15,max_in_flight:64})"));
  for (const field of ['max_filled_quote', 'duration_seconds', 'max_mid_move_bps']) {
    assert(!run(JSON.stringify(field) + ' in settings()'), 'Obsolete profile stop thresholds must not be resubmitted');
  }
  assert.equal(run('settings().refresh_seconds'), 15, 'Reference-review interval is unchanged');
  assert.equal(run('settings().max_in_flight'), 64, 'Concurrency control is unchanged');
}
const inFlightInput = pageSource.match(/<input\b[^>]*id="max-in-flight"[^>]*>/)?.[0];
assert(inFlightInput, 'Concurrency setting is visible');
assert(inFlightInput.includes('value="0"'));
assert(inFlightInput.includes('min="0"'));
assert(inFlightInput.includes('step="1"'));
assert(!/\bmax=/.test(inFlightInput), 'There must be no hidden local concurrency ceiling');
assert(run("loadSettings({script:'depth_maker',reference_mode:'external',bands:[],symbols:['aaa_usdt'],max_in_flight:128})"));
assert.equal(run('settings().max_in_flight'), 128);
assert(run("loadSettings({script:'depth_maker',reference_mode:'external',bands:[],symbols:['aaa_usdt'],max_open_orders:2})"));
assert.equal(run('settings().max_in_flight'), 0, 'Missing settings clear the preceding profile’s positive window');
assert(!run("'max_open_orders' in settings()"), 'Legacy open-order caps are ignored');
element('max-in-flight').value = '1000000';
assert.equal(run('settings().max_in_flight'), 1000000);
assert(run("loadSettings({script:'depth_maker',reference_mode:'external',bands:[],symbols:['aaa_usdt'],max_in_flight:0})"));
assert.equal(run('settings().max_in_flight'), 0, 'Explicitly uncapped profiles restore zero');
for (const setting of ['', ',max_in_flight:0']) {
  const stats = run(`jobRequestStats({settings:{script:'depth_maker'${setting}},in_flight_count:75,peak_in_flight:91})`);
  assert(stats.includes('IN FLIGHT · NO LOCAL CAP'));
  assert(stats.includes('<strong>75</strong>'));
  assert(stats.includes('<strong>91</strong>'));
  assert(!stats.includes(' / 0'));
}
const requestStats = run("jobRequestStats({settings:{script:'depth_maker',max_in_flight:32},in_flight_count:7,peak_in_flight:21})");
assert(requestStats.includes('<strong>7 / 32</strong>'));
assert(requestStats.includes('<strong>21</strong>'));
assert.equal(run("jobRequestStats({settings:{script:'market_monitor'}})"), '');
const filledDepth = run("marketDepthCard({status:'running'},'aaa_usdt',{filled_quote:'1234567.89',quote_currency:'USDT',reference:'10',bands:[]})");
assert(filledDepth.includes('Cumulative fills (buy + sell):'));
assert(filledDepth.includes('1,234,567.89 USDT'));
assert(filledDepth.includes('reporting only'));
assert(!filledDepth.includes('limit'), 'Reported fills must not imply a stopping threshold');
assert(!run("marketDepthCard({status:'stopped'},'aaa_usdt',{quote_currency:'USDT',bands:[]})").includes('Cumulative fills'), 'Legacy history must not invent missing fill totals');

// No pacing means no count/rate build-time estimate. Preview is informational:
// temporarily unfunded or unavailable markets can wait in a continuous run.
element('max-in-flight').value = '32';
const uncapped = run("previewSendPolicy({max_in_flight:0,application_messages_per_second:0,estimated_build_seconds:250000})");
assert(uncapped.includes('No local limits on send rate or requests awaiting responses. Venue rate limits still apply.'));
assert(!uncapped.includes('Minimum initial placement time'));
const paced = run("previewSendPolicy({max_in_flight:0,application_messages_per_second:4,estimated_build_seconds:250000})");
assert(paced.includes('no local cap on requests awaiting responses'));
assert(paced.includes('Minimum initial placement time'));
assert(paced.includes('Venue rate limits still apply.'));
run("renderDepthPreview({markets:[],ready_count:0,total_orders:1000000,max_in_flight:32,application_messages_per_second:0,estimated_build_seconds:250000,all_funded:true})");
const preview = element('strategy-preview').innerHTML;
assert(preview.includes('No local send-rate cap · up to 32 requests awaiting responses. Venue rate limits still apply.'));
assert(preview.includes('<strong>1,000,000</strong>'));
assert(!preview.includes('Minimum initial placement time'));
assert.equal(element('run-script').disabled, false);
assert(run("previewSendPolicy({max_in_flight:32,application_messages_per_second:4,estimated_build_seconds:250000})").includes('Minimum initial placement time'));
run("renderDepthPreview({markets:[],ready_count:0,total_orders:1,max_in_flight:32,application_messages_per_second:0,all_funded:false})");
assert.equal(element('run-script').disabled, false, 'Insufficient funding must not prevent starting a waiting job');
assert(element('strategy-preview').innerHTML.includes('affected markets wait for funding'));
assert(!source.includes('previewGate'), 'No stale preview result may gate submission');

async function testControlOutcomes() {
  run('request=async ()=>controlResult');
  context.controlResult = {result:{status:'cleanup_required'}};
  await run("runJobAction('script_stop','job')");
  assert(element('toast').textContent.includes('order cleanup still requires attention'));
  assert(!element('toast').textContent.includes('owned orders cleaned up'));
  assert.equal(element('toast').className, 'error');
  context.controlResult = {result:{status:'waiting'}};
  await run("runJobAction('script_resume','job')");
  assert(element('toast').textContent.includes('Waiting for connection recovery or reconciliation'));
  context.controlResult = {result:{status:'stopped'}};
  await run("runJobAction('script_stop','job')");
  assert.equal(element('toast').textContent, 'Script stopped; owned orders cleaned up.');
}

async function testMassRestart() {
  context.requestLog = [];
  context.previewResult = {ticket:'restart-ticket',after:'restart',markets:['aaa_usdt'],total_orders:12,script_orders:10,other_orders:2,expires_in_seconds:90};
  run("request=async (kind,payload)=>{requestLog.push({kind,payload});return {result:kind==='script_mass_cancel_preview'?previewResult:confirmResult};}");
  await run("previewMassCancel('job','restart')");
  assert.equal(JSON.stringify(context.requestLog[0]), JSON.stringify({kind:'script_mass_cancel_preview',payload:{job_id:'job',after:'restart'}}));
  assert.equal(element('mass-cancel-title').textContent, 'Review mass cancel & run again');
  const modal = element('mass-cancel-body').innerHTML;
  assert(modal.includes('manual orders and orders from other scripts or clients'));
  assert(modal.includes('Only after the server verifies'));
  assert(modal.includes('same saved settings'));
  assert(modal.includes('It will place new orders.'));
  context.confirmResult = {new_job_id:'new-run'};
  await run('confirmMassCancel()');
  assert.equal(JSON.stringify(context.requestLog[1]), JSON.stringify({kind:'script_mass_cancel',payload:{ticket:'restart-ticket'}}));
  assert.equal(element('log-job').value, 'new-run');
  assert.equal(element('mass-cancel-dialog').open, false);
  assert(element('toast').textContent.includes('new run started'));

  await run("previewMassCancel('job','restart')");
  context.confirmResult = {restart_error:'Insufficient funding'};
  await run('confirmMassCancel()');
  assert.equal(element('mass-cancel-dialog').open, true);
  assert(element('mass-cancel-status').textContent.includes('Mass cancellation was verified, but the new run could not start: Insufficient funding'));
  assert.equal(element('toast').className, 'error');
  assert.equal(element('confirm-mass-cancel').disabled, true);

  context.previewResult = {...context.previewResult,after:'stop'};
  await assert.rejects(run("previewMassCancel('job','restart')"), /did not confirm the requested action/);
  await run("previewMassCancel('job')");
  assert.equal(element('mass-cancel-title').textContent, 'Review stop & mass cancel');
  assert(!element('mass-cancel-body').innerHTML.includes('It will place new orders.'));
  context.confirmResult = {};
  await run('confirmMassCancel()');
  assert.equal(element('toast').textContent, 'Script stopped; mass cancellation completed in the reviewed markets.');

  // The selected maker can finish while its stop confirmation is open.
  context.requestLog.length = 0;
  context.previewResult = {...context.previewResult,ticket:'stale-stop'};
  await run("previewMassCancel('job')");
  assert.equal(element('mass-cancel-dialog').open, true);
  run("state.jobs.push({...state.jobs[0],id:'other',status:'waiting'});state.jobs[0].status='stopped';renderJobs()");
  assert.equal(element('mass-cancel-dialog').open, false, 'Polling closes an obsolete stop confirmation');
  assert.equal(run('massPreview'), null);
  // If the status changes before the next render, confirmation must also check it.
  await run("state.jobs[0].status='waiting';previewMassCancel('job')");
  assert.equal(element('mass-cancel-dialog').open, true);
  run("state.jobs[0].status='interrupted'");
  await run('confirmMassCancel()');
  assert.equal(context.requestLog.length, 2, 'Do not submit a stop ticket for a now-inactive run');
  assert.equal(run('massPreview'), null);
  assert.equal(element('mass-cancel-dialog').open, false);
  context.requestLog.length = 0;
  for (const status of inactive) {
    context.endedStatus = status;
    await run("state.jobs[0].status=endedStatus;previewMassCancel('job')");
  }
  assert.equal(context.requestLog.length, 0, 'A stale button cannot preview a stop for an inactive run');
  const pendingStop=run("state.jobs[0].status='running';previewMassCancel('job')");
  run("state.jobs[0].status='stopped'");
  await pendingStop;
  assert.equal(context.requestLog.length, 1);
  assert.equal(run('massPreview'), null, 'Discard stop previews returned after the run ended');
  assert.equal(element('mass-cancel-dialog').open, false);

  // A separately requested restart still works on a historical card.
  context.previewResult = {...context.previewResult,ticket:'restart-ended',after:'restart'};
  context.confirmResult = {new_job_id:'restarted'};
  await run("state.jobs[0].status='stopped';previewMassCancel('job','restart')");
  await run('confirmMassCancel()');
  assert.equal(context.requestLog.length, 3);
  assert.equal(context.requestLog[1].payload.after, 'restart');
  assert.equal(context.requestLog[2].payload.ticket, 'restart-ended');
  assert.equal(element('log-job').value, 'restarted');
}
async function testAckStats() {
  // Both the charts and the operations table belong to Activity, even when
  // the chart panel itself is a nested section.
  const sections=[], panelPages=[], tablePages=[];
  for (const [tag] of pageSource.matchAll(/<section\b[^>]*>|<\/section>|<tbody\b[^>]*>/g)) {
    if (tag === '</section>') { sections.pop(); continue; }
    const id = tag.match(/\bid="([^"]+)"/)?.[1] || '';
    if (id === 'ack-panel') panelPages.push(sections.find(x=>x.startsWith('page-')));
    if (id === 'activity-body') tablePages.push(sections.find(x=>x.startsWith('page-')));
    if (tag.startsWith('<section')) sections.push(id);
  }
  assert.deepEqual(panelPages,['page-activity'],'Place the ACK panel only on Activity');
  assert.deepEqual(tablePages,['page-activity'],'Keep the operations table in Activity');

  // Keep ACK requests separate from /api/state polling, including during tab switches.
  Object.assign(context,{URLSearchParams,AbortController,location:{},window:{addEventListener(){}},getComputedStyle:()=>({color:'#176c60'})});
  const calls = [], draws = [], listeners = {};
  document.querySelectorAll = () => [];
  document.addEventListener = (type,callback) => { listeners[type] = callback; };
  context.fetch = (url,opts) => new Promise(resolve => calls.push({url,opts,resolve}));
  element('ack-scope').value='all';
  element('ack-outcome').value='all';
  element('ack-interval').value='auto';
  element('ack-panel').hidden=true;
  run("page='activity';setupAckPanel({});syncAckPanel()");
  assert.equal(element('ack-panel').hidden,true);
  assert.equal(calls.length,0,'Legacy servers have no stats endpoint');
  run("page='trade';setupAckPanel({ack_stats:true});syncAckPanel()");
  assert.equal(calls.length,0);
  assert.equal((element('ack-charts').innerHTML.match(/<canvas /g)||[]).length,4);
  for(const metric of ['mean_ms','median_ms','p95_ms','count']){
    const canvas=element('ack-'+metric);
    canvas.nextElementSibling={style:{}};
    canvas.parentElement={firstElementChild:{},nextElementSibling:{}};
    canvas.clientWidth=350;
    canvas.clientHeight=100;
    canvas.getContext=()=>({
      scale(){},beginPath(){},stroke(){},fillText(){},
      moveTo(x){draws.push([metric,'move',x]);},
      lineTo(x){draws.push([metric,'line',x]);},
      fillRect(x){draws.push([metric,'bar',x]);},
    });
  }
  run("state.jobs=[{id:'monitor',settings:{script:'market_monitor'}}];navigate('activity')");
  assert.equal(calls.length,0);
  assert(element('ack-status').textContent.includes('Start a maker run'));
  run("state.jobs.push({id:'old',name:'old',status:'stopped',settings:{script:'depth_maker'}},{id:'run & 2',name:'<b>x</b>',status:'running',settings:{script:'depth_maker'}})");
  run("navigate('maker');syncAckPanel();navigate('trade');navigate('funds')");
  assert.equal(calls.length,0,'Maker, Trade and Funds never fetch chart data');
  const pending=run("page='activity';syncAckPanel()");
  assert.match(calls[0].url,/^\/api\/ack-stats\?job_id=run\+%26\+2&scope=all&outcome=all&interval=auto$/);
  assert(!element('ack-job').innerHTML.includes('<b>x</b>'));
  run('syncAckPanel();syncAckPanel()');
  assert.equal(calls.length,1);
  element('ack-scope').value='order';
  element('ack-interval').value='10';
  const updated=run('syncAckPanel()');
  assert(calls[0].opts.signal.aborted);
  assert(calls[1].url.endsWith('scope=order&outcome=all&interval=10'));

  const stats={
    job_id:'run & 2',scope:'order',interval_seconds:10,
    outcome:'all',breakdown:{accepted:3,rejected:1,unclassified:0},
    started_at:'2026-01-01T00:00:00Z',as_of:'2026-01-01T00:00:35Z',
    summary:{mean_ms:5,median_ms:2,p95_ms:14,count:4},
    buckets:[
      {start:'2026-01-01T00:00:00Z',count:3,mean_ms:2,median_ms:2,p95_ms:2},
      {start:'2026-01-01T00:00:10Z',count:0,mean_ms:null,median_ms:null,p95_ms:null},
      // One omitted empty interval plus a five-second partial interval.
      {start:'2026-01-01T00:00:30Z',count:1,mean_ms:14,median_ms:14,p95_ms:14},
    ],
  };
  const result=data=>({ok:true,json:async()=>data});
  calls[1].resolve(result(stats));
  await updated;
  calls[0].resolve(result({...stats,scope:'all',summary:{count:9000}}));
  await pending;
  assert.equal(element('ack-total-count').textContent,'4','Late result cannot replace a newer selection');
  assert.equal(element('ack-accepted').textContent,'3');
  assert.equal(element('ack-rejected').textContent,'1');
  assert(element('ack-unclassified-label').hidden);
  assert(element('ack-definition').textContent.includes('including rejects'));
  assert.equal(element('ack-total-mean_ms').textContent,'5 ms','Use the run summary even with unequal bucket weights');
  assert.equal(element('ack-total-median_ms').textContent,'2 ms');
  assert.equal(element('ack-total-p95_ms').textContent,'14 ms');
  assert.deepEqual(draws.filter(([metric])=>metric==='mean_ms'),[
    ['mean_ms','move',0],['mean_ms','line',100],['mean_ms','move',300],['mean_ms','line',350],
  ],'Preserve elapsed time and break latency lines across empty intervals');
  assert.equal(draws.filter(([,op])=>op==='bar').length,2);
  run('showAckBucket(2)');
  assert(element('ack-readout').textContent.includes('P95 — · 0 ACKs'));
  element('ack-count').onkeydown({key:'ArrowRight',preventDefault(){}});
  assert(element('ack-readout').textContent.includes('P95 14 ms · 1 ACK'));
  assert.equal(run('ackCursor'),3);
  assert(timers.has(run('ackTimer')),'A live run refreshes without another state request');
  document.hidden=true;
  listeners.visibilitychange();
  assert(!timers.has(run('ackTimer')),'Hidden tabs do not refresh the chart');
  run('syncAckPanel()');
  assert.equal(calls.length,2);

  document.hidden=false;
  element('ack-job').value='old';
  element('ack-outcome').value='accepted';
  const historical=run('syncAckPanel()');
  assert(calls[2].url.includes('job_id=old&scope=order&outcome=accepted'));
  const oldStats={...stats,job_id:'old',ended_at:stats.as_of,breakdown:{accepted:0,rejected:3001,unclassified:2}};
  calls[2].resolve(result({...oldStats,outcome:'accepted',summary:{count:0},buckets:[]}));
  await historical;
  assert(!timers.has(run('ackTimer')),'A finished run does not need recurring requests');
  assert.equal(element('ack-total-count').textContent,'0');
  assert.equal(element('ack-total-p95_ms').textContent,'—');
  assert(element('ack-status').textContent.includes('No timed responses'));
  assert.equal(element('ack-rejected').textContent,'3,001','Breakdown remains visible for an empty filtered series');
  assert.equal(element('ack-unclassified').textContent,'2');
  assert(!element('ack-unclassified-label').hidden);
  element('ack-outcome').value='rejected';
  const rejects=element('ack-outcome').onchange();
  assert(calls[3].url.includes('outcome=rejected'));
  assert(element('ack-breakdown').hidden,'Clear old counts while changing filters');
  const rejected={count:3001,mean_ms:7,median_ms:7,p95_ms:7};
  calls[3].resolve(result({...oldStats,outcome:'rejected',summary:rejected,buckets:[{start:stats.started_at,...rejected}]}));
  await rejects;
  assert.equal(element('ack-total-count').textContent,'3,001');
  assert.equal(element('ack-total-p95_ms').textContent,'7 ms');
  assert(element('ack-definition').textContent.includes('rejected'));
  element('ack-scope').value='mass_cancel';
  const failed=run('syncAckPanel()');
  calls[4].resolve({ok:false});
  await failed;
  assert(element('ack-status').textContent.includes('Retrying'));
  assert(timers.has(run('ackTimer')));
  run("navigate('maker');syncAckPanel()");
  assert(!timers.has(run('ackTimer')),'Leaving Activity cancels retries');
  assert.equal(calls.length,5);
  run("navigate('activity')");
  assert.equal(calls.length,6,'Returning to Activity requests the selected series again');
  assert.equal(calls[5].url,calls[4].url);
  run("navigate('funds')");
  assert(calls[5].opts.signal.aborted,'Leaving Activity cancels an in-flight request');
  calls[5].resolve({ok:false});
  await new Promise(resolve=>setImmediate(resolve));
  assert(!timers.has(run('ackTimer')),'Late errors do not restart polling off Activity');
}

async function testAckViewer(){
  const replacement = function(...children){this.children=children;};
  const header={replaceChildren:replacement},brand={};
  document.querySelector=selector=>selector==='header'?header:brand;
  document.body={replaceChildren:replacement};
  document.createElement=()=>({});
  element('workspace').replaceChildren=replacement;
  context.setInterval=()=>{};
  const urls=[];
  context.fetch=async url=>{
    urls.push(url);
    return {ok:true,json:async()=>({jobs:[{id:'only',name:'Run',status:'running'}]})};
  };
  run('openAckViewer()');
  await new Promise(resolve=>setImmediate(resolve));
  assert.deepEqual(urls.slice(0,2),['/api/state','/api/ack-stats?job_id=only&scope=mass_cancel&outcome=rejected&interval=10']);
  assert.equal(header.children[0],brand);
  assert.equal(header.children[1].textContent,'Read-only');
  assert.deepEqual(document.body.children,[header,element('workspace'),element('toast')]);
  assert.deepEqual(element('workspace').children,[element('ack-panel')]);
  document.hidden=true;
  await run('refreshAckJobs()');
  assert.equal(urls.length,2,'Hidden viewer polls neither state nor analytics');
  run('resetAckPanel()');
}
testControlOutcomes().then(testMassRestart).then(testAckStats).then(testAckViewer).then(() => {
  console.log('GUI regressions passed: stable controls, continuous runs, offline lifecycle, informational previews, scoped mass cancel/restart, partial reconciliation, ACK charts and read-only viewer.');
}).catch(error => { console.error(error); process.exitCode = 1; });
