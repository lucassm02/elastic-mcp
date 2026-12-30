import assert from 'node:assert/strict';
import {mockCluster, mcpServer} from './mock.mjs';

const GB = 1024 ** 3;
const node = (extra = {}) => ({name:'n1', roles:['data_hot','master'], jvm:{uptime_in_millis:9e8, mem:{heap_used_percent:50}, gc:{collectors:{old:{collection_time_in_millis:100}}}},
  os:{cpu:{percent:20}, cgroup:{cpu:{stat:{number_of_elapsed_periods:1000, number_of_times_throttled:0}}}}, fs:{total:{total_in_bytes:1000, available_in_bytes:600}},
  thread_pool:{write:{queue:0, rejected:0}, search:{queue:0, rejected:0}}, breakers:{parent:{tripped:0}}, indexing_pressure:{memory:{current:{all_in_bytes:0}, limit_in_bytes:100, total:{coordinating_rejections:0, primary_rejections:0, replica_rejections:0}}},
  ingest:{pipelines:{demo:{count:1000, failed:0, time_in_millis:500, processors:[{set:{stats:{failed:0}}}]}}}, indices:{search:{query_total:100, query_time_in_millis:1000}, indexing:{index_total:100, index_time_in_millis:100}, merges:{current:0}}, ...extra});
const healthy = () => ({
  health:{cluster_name:'demo', status:'green', number_of_nodes:1, number_of_data_nodes:1, active_shards:1}, status:{}, readings:[{a:node()}, {a:node({jvm:{...node().jvm, uptime_in_millis:9e8 + 2000}})}],
  report:{status:'green', indicators:{disk:{status:'green', symptom:'ok'}, shards_availability:{status:'green', symptom:'ok'}}},
  shards:[{index:'demo', shard:'0', prirep:'p', state:'STARTED', store:'1000', node:'n1'}], ilm:{}, slm:{daily:{last_success:{time:Date.now() - 3600000}}},
  tasks:[], pending:[], kibana:{version:{number:'9.0.0'}, status:{overall:{level:'available'}, core:{}, plugins:{}}, metrics:{process:{uptime_in_millis:9e8, memory:{heap:{used_in_bytes:400, size_limit:1000}}}}}
});
let state, reading;
const cluster = await mockCluster(({method, path, params, body}) => {
  for (const [pattern, status] of Object.entries(state.status)) if (path.includes(pattern)) return {status, json:{error:{type:'security_exception', reason:'denied'}}};
  if (path === '/_cluster/health') return state.health;
  if (path.startsWith('/_nodes/stats')) return {nodes:state.readings[Math.min(reading++, 1)]};
  if (path === '/_health_report') return state.report;
  // Elasticsearch refuses unknown parameters.
  if (path === '/_cat/shards') return [...params.keys()].every(k => ['format','bytes','h'].includes(k)) ? state.shards : {status:400, json:{error:'unrecognized parameter'}};
  if (path === '/_cluster/allocation/explain' && method === 'POST') return {unassigned_info:{at:'2026-01-01T00:00:00Z'}, allocate_explanation:'cannot allocate ' + body.index,
    node_allocation_decisions:[{deciders:[{decision:'NO', explanation:'a copy of this shard is already allocated to this node'}, {decision:'YES', explanation:'fine'}]}]};
  if (path === '/*/_ilm/explain') return {indices:state.ilm};
  if (path === '/_slm/policy') return state.slm;
  if (path === '/_tasks') return {tasks:state.tasks};
  if (path === '/_cluster/pending_tasks') return {tasks:state.pending};
  if (path === '/api/status') return state.kibana;
  return {status:500, json:{error:'unexpected ' + method + ' ' + path}};
});
process.env.KIBANA_URL = cluster.url;
const {analyzeHealth} = await import('../health.mjs');
const run = async change => { state = healthy(); reading = 0; change?.(state); return analyzeHealth({intervalSeconds:2}); };
const find = (result, pattern) => result.findings.find(f => pattern.test(f.finding));
try {
  // The scenarios share one mock, so they run in sequence, each with the shortest interval.
  const good = await run();
  assert.equal(good.verdict, 'healthy', JSON.stringify(good.findings) + JSON.stringify(good.notChecked));
  assert.deepEqual(good.findings, []);
  assert.ok(good.intervalSeconds >= 2);
  assert.ok(cluster.calls.every(c => c.method === 'GET'));

  // Counters that grow between readings are current. Old ones are only information.
  const past = await run(s => {
    for (const r of s.readings) { r.a.thread_pool.search.rejected = 7; r.a.breakers.parent.tripped = 2; r.a.indexing_pressure.memory.total.primary_rejections = 3; r.a.ingest.pipelines.demo.failed = 1; }
  });
  assert.equal(past.verdict, 'healthy');
  assert.deepEqual(past.counts, {critical:0, warning:0, info:4});
  assert.ok(past.findings.every(f => !f.current));
  const now = await run(s => {
    const n = s.readings[1].a;
    n.thread_pool.write.rejected = 5; n.breakers.parent.tripped = 1; n.indexing_pressure.memory.total.coordinating_rejections = 4;
    n.ingest.pipelines.demo = {count:1100, failed:50, time_in_millis:900, processors:[{set:{stats:{failed:0}}}, {'json:parse':{stats:{failed:50}}}]};
    n.os.cgroup.cpu.stat = {number_of_elapsed_periods:1100, number_of_times_throttled:50};
    n.jvm.gc.collectors.old.collection_time_in_millis = 5000;
    n.indices.search = {query_total:120, query_time_in_millis:1400};
    for (const r of s.readings) { r.a.jvm.mem.heap_used_percent = 97; r.a.os.cpu.percent = 95; r.a.thread_pool.search.queue = 150; }
  });
  assert.equal(now.verdict, 'critical');
  assert.equal(find(now, /pool write is refusing/).evidence.rejected, 5);
  assert.deepEqual(find(now, /pipeline demo/).evidence.processors, [{processor:'1:json:parse', failed:50}]);
  for (const pattern of [/breaker parent is refusing/, /Writes are being refused/, /limits the CPU/, /old garbage/, /Heap stays high/, /CPU stays high/, /long queue/]) assert.equal(find(now, pattern)?.current, true, String(pattern));
  assert.equal(now.checks.nodes[0].msPerSearch, 20);
  assert.ok(now.findings.findIndex(f => f.severity === 'warning') > now.findings.findLastIndex(f => f.severity === 'critical'));
  // One high heap reading is normal between collections.
  assert.equal((await run(s => { s.readings[0].a.jvm.mem.heap_used_percent = 97; })).findings.length, 0);
  // A restart resets the counters and must not show negative rates.
  const restarted = await run(s => { s.readings[0].a.thread_pool.write.rejected = 90; s.readings[1].a.jvm.uptime_in_millis = 500; s.readings[1].a.indices.search.query_total = 1; });
  assert.ok(find(restarted, /joined or restarted/));
  assert.ok(restarted.checks.nodes[0].searchesPerSecond >= 0);

  // Shards: the own explanation replaces the generic one, and a missing primary is critical.
  const replica = {index:'demo', shard:'0', prirep:'r', state:'UNASSIGNED', store:null, node:null, 'unassigned.reason':'INDEX_CREATED'};
  const report = {status:'yellow', indicators:{shards_availability:{status:'yellow', symptom:'1 replica', diagnosis:[]}, ilm:{status:'yellow', symptom:'stuck', impacts:[{description:'grows'}], diagnosis:[{cause:'c', action:'do it'}]}, disk:{status:'green'}}};
  const shards = await run(s => { s.health.status = 'yellow'; s.report = report; s.shards.push(replica, {index:'big', shard:'0', prirep:'p', state:'STARTED', store:String(60 * GB), node:'n1'}); });
  assert.equal(shards.verdict, 'warning', JSON.stringify(shards.findings));
  const lost = find(shards, /1 replica is not allocated/);
  assert.deepEqual(lost.evidence.examples[0].deciders, ['a copy of this shard is already allocated to this node']);
  assert.match(lost.action, /number_of_replicas to 0/);
  assert.ok(!find(shards, /shards_availability/) && find(shards, /^ilm: stuck/).action === 'do it' && find(shards, /larger than 50 GB/));
  assert.equal(find(await run(s => { s.shards.push({...replica, prirep:'p'}); }), /primary shard is not available/).severity, 'critical');

  // Lifecycle, snapshots, tasks and Kibana.
  const rest = await run(s => {
    s.ilm = {x:{index:'x', policy:'p', failed_step:'rollover', step_info:{reason:'bad alias'}}};
    s.slm = {daily:{last_success:{time:Date.now() - 5 * 86400000}, last_failure:{time:Date.now(), details:'denied'}}};
    s.tasks = [{node:'a', id:1, action:'indices:data/write/delete/byquery', running_time_in_nanos:7e11, start_time_in_millis:1}];
    s.pending = [{time_in_queue_millis:40000}];
    s.kibana.status = {overall:{level:'unavailable'}, core:{elasticsearch:{level:'unavailable', summary:'down'}}}; s.kibana.metrics.process = {uptime_in_millis:1000, memory:{heap:{used_in_bytes:900, size_limit:1000}}};
  });
  for (const pattern of [/ILM error/, /latest snapshot .* failed/, /last 3 days/, /more than 10 minutes/, /more than 30 seconds/, /Kibana reports unavailable/, /most of its memory/, /Kibana started/]) assert.ok(find(rest, pattern), String(pattern));
  assert.ok(find(await run(s => { s.slm = {}; }), /No snapshot policy/));

  // A refused check is reported and never counts as healthy.
  const partial = await run(s => { s.status = {'/_health_report':403, '/_slm':403}; for (const r of s.readings) r.a.fs.total.available_in_bytes = 80; });
  assert.equal(partial.complete, false);
  assert.deepEqual(partial.notChecked.map(c => c.check).sort(), ['healthReport','snapshots']);
  assert.match(find(partial, /Disk is filling/).severity, /critical/);
  assert.equal((await run(s => { s.status = {'/_slm':403}; })).verdict, 'incomplete');
  assert.equal((await run(s => { s.status = {'/_nodes/stats':403}; })).verdict, 'incomplete');
  await assert.rejects(analyzeHealth({intervalSeconds:1}), /between 2 and 60/);

  state = healthy(); reading = 0;
  const server = mcpServer({...cluster.env, KIBANA_URL:cluster.url});
  try { assert.equal((await server.call('analyzeHealth', {intervalSeconds:2})).data.verdict, 'healthy'); }
  finally { server.close(); }
  console.log('OK: health verdict, current and past counters, shards, lifecycle, snapshots, Kibana and partial access.');
} finally { cluster.close(); }
