import {es, kibana, setting} from './elastic.mjs';
import {inspect, listTasks, percent} from './diagnostics.mjs';

const levels = ['critical','warning','info'];
const clip = (value, max = 400) => typeof value === 'string' && value.length > max ? value.slice(0, max) + '…' : value;
const sum = (rows, key) => rows.reduce((n, row) => n + (row[key] ?? 0), 0);
const round = n => Math.round(n * 100) / 100;
const plural = (n, one, many) => n + ' ' + (n === 1 ? one : many);
const gigabyte = 1024 ** 3;

// Counters start with the node, so a total alone cannot tell a past problem from a current one.
const statsPath = '/_nodes/stats/os,jvm,fs,thread_pool,breaker,indexing_pressure,ingest,indices/search,indexing,merge';
function readNode(n) {
  const old = n.jvm?.gc?.collectors?.old, throttle = n.os?.cgroup?.cpu?.stat, pressure = n.indexing_pressure?.memory;
  return {name:n.name, data:(n.roles ?? []).some(r => r.startsWith('data')), upMs:n.jvm?.uptime_in_millis ?? 0,
    cpu:n.os?.cpu?.percent, heap:n.jvm?.mem?.heap_used_percent, oldGcMs:old?.collection_time_in_millis ?? 0,
    diskUsed:n.fs?.total?.total_in_bytes ? percent(n.fs.total.total_in_bytes - n.fs.total.available_in_bytes, n.fs.total.total_in_bytes) : null,
    throttledPeriods:throttle?.number_of_times_throttled, periods:throttle?.number_of_elapsed_periods,
    pools:n.thread_pool ?? {}, breakers:n.breakers ?? {}, pipelines:n.ingest?.pipelines ?? {},
    pressure:pressure && {current:pressure.current?.all_in_bytes, limit:pressure.limit_in_bytes,
      rejections:(pressure.total?.coordinating_rejections ?? 0) + (pressure.total?.primary_rejections ?? 0) + (pressure.total?.replica_rejections ?? 0)},
    searches:n.indices?.search?.query_total ?? 0, searchMs:n.indices?.search?.query_time_in_millis ?? 0,
    indexed:n.indices?.indexing?.index_total ?? 0, indexMs:n.indices?.indexing?.index_time_in_millis ?? 0, mergesRunning:n.indices?.merges?.current ?? 0};
}
const readNodes = async () => new Map(Object.entries((await es('GET', statsPath)).nodes ?? {}).map(([id, n]) => [id, readNode(n)]));

// Adds pipeline counters of every node and names the processors that fail.
function pipelineTotals(nodes) {
  const totals = new Map();
  for (const node of nodes.values()) for (const [name, p] of Object.entries(node.pipelines)) {
    const row = totals.get(name) ?? {pipeline:name, documents:0, failed:0, ms:0, processors:new Map()};
    row.documents += p.count ?? 0; row.failed += p.failed ?? 0; row.ms += p.time_in_millis ?? 0;
    for (const [i, entry] of (p.processors ?? []).entries()) for (const [label, {stats}] of Object.entries(entry)) {
      if (stats?.failed) row.processors.set(i + ':' + label, (row.processors.get(i + ':' + label) ?? 0) + stats.failed);
    }
    totals.set(name, row);
  }
  return totals;
}

function checkNodes(before, after, seconds, add) {
  const rows = [];
  for (const [id, now] of after) {
    const then = before.get(id), restarted = !then || now.upMs < then.upMs;
    if (restarted) add('critical', 'nodes', 'Node ' + now.name + ' joined or restarted during the measurement', {upSeconds:Math.round(now.upMs / 1000)}, 'Check the node logs and memory limits.', true);
    const first = restarted ? now : then, grew = key => now[key] - first[key];
    const up = round(now.upMs / 3600000) + ' h';
    // Heap rises and falls between collections, so the lower reading is the fairer one.
    const heap = Math.min(first.heap ?? 0, now.heap ?? 0), cpu = Math.min(first.cpu ?? 0, now.cpu ?? 0);
    if (heap >= 85) add(heap >= 95 ? 'critical' : 'warning', 'memory', 'Heap stays high on ' + now.name, {heapPercent:[first.heap, now.heap]}, 'Look for heavy aggregations and too many shards, or give the node more memory.', true);
    if (grew('oldGcMs') > seconds * 100) add('critical', 'memory', 'Node ' + now.name + ' spends much of its time in old garbage collection', {oldGcMs:grew('oldGcMs'), seconds}, 'The heap is too small for the current load.', true);
    if (cpu >= 90) add('warning', 'cpu', 'CPU stays high on ' + now.name, {cpuPercent:[first.cpu, now.cpu]}, 'Use inspect with resource tasks to find long searches, merges or deletions.', true);
    if (now.periods > first.periods && grew('throttledPeriods') / grew('periods') > 0.1) add('warning', 'cpu', 'The container limits the CPU of ' + now.name, {throttledPercent:percent(grew('throttledPeriods'), grew('periods'))}, 'The node wants more CPU than its size allows.', true);
    for (const [pool, p] of Object.entries(now.pools)) {
      const rejected = (p.rejected ?? 0) - (first.pools[pool]?.rejected ?? 0);
      if (rejected > 0) add('critical', 'queues', 'Thread pool ' + pool + ' is refusing requests on ' + now.name, {rejected, seconds, queue:p.queue}, 'Reduce concurrent requests of this kind, or add capacity.', true);
      else if (p.rejected) add('info', 'queues', 'Thread pool ' + pool + ' refused requests in the past on ' + now.name, {rejected:p.rejected, sinceNodeStart:up}, 'Not happening now. Compare again during peak hours.');
      if (p.queue >= 100 && (first.pools[pool]?.queue ?? 0) >= 100) add('warning', 'queues', 'Thread pool ' + pool + ' has a long queue on ' + now.name, {queue:[first.pools[pool].queue, p.queue]}, 'Requests arrive faster than the node handles them.', true);
    }
    for (const [name, b] of Object.entries(now.breakers)) {
      const tripped = (b.tripped ?? 0) - (first.breakers[name]?.tripped ?? 0);
      if (tripped > 0) add('critical', 'memory', 'Circuit breaker ' + name + ' is refusing requests on ' + now.name, {tripped, seconds}, 'Requests ask for more memory than allowed. Reduce aggregation sizes or concurrency.', true);
      else if (b.tripped) add('info', 'memory', 'Circuit breaker ' + name + ' refused requests in the past on ' + now.name, {tripped:b.tripped, sinceNodeStart:up}, 'Not happening now. Compare again during peak hours.');
    }
    if (now.pressure) {
      const rejected = now.pressure.rejections - (first.pressure?.rejections ?? 0);
      if (rejected > 0) add('critical', 'indexing', 'Writes are being refused on ' + now.name + ' because of indexing pressure', {rejected, seconds}, 'Send smaller or fewer bulk requests.', true);
      else if (now.pressure.rejections) add('info', 'indexing', 'Writes were refused in the past on ' + now.name + ' because of indexing pressure', {rejected:now.pressure.rejections, sinceNodeStart:up}, 'Not happening now. Clients that do not retry lost documents.');
    }
    if (!restarted && now.upMs < 3600000) add('info', 'nodes', 'Node ' + now.name + ' started less than an hour ago', {upSeconds:Math.round(now.upMs / 1000)}, 'Confirm that the restart was planned. Counters cover only this period.');
    const searches = grew('searches'), indexed = grew('indexed');
    rows.push({node:now.name, upHours:round(now.upMs / 3600000), cpuPercent:now.cpu, heapPercent:now.heap, diskUsedPercent:now.diskUsed,
      searchesPerSecond:round(searches / seconds), msPerSearch:searches ? round(grew('searchMs') / searches) : null,
      indexedPerSecond:round(indexed / seconds), msPerIndexedDocument:indexed ? round(grew('indexMs') / indexed) : null, mergesRunning:now.mergesRunning});
  }
  for (const [id, node] of before) if (!after.has(id)) add('critical', 'nodes', 'Node ' + node.name + ' left the cluster during the measurement', {}, 'Check whether the node is still running.', true);
  return rows;
}

function checkPipelines(before, after, seconds, add) {
  const earlier = pipelineTotals(before), rows = [...pipelineTotals(after).values()];
  for (const row of rows) {
    if (!row.failed) continue;
    const recent = row.failed - (earlier.get(row.pipeline)?.failed ?? 0), rate = percent(row.failed, row.documents);
    const evidence = {failed:row.failed, documents:row.documents, failedPercent:rate, ...(recent > 0 && {failedDuringMeasurement:recent, seconds}),
      processors:[...row.processors].sort((a, b) => b[1] - a[1]).slice(0, 5).map(([processor, failed]) => ({processor, failed}))};
    // Handled failures count too, so a failure does not always mean a lost document.
    if (recent > 0 || rate >= 1) add('warning', 'ingest', 'Ingest pipeline ' + row.pipeline + ' has failing documents', evidence, 'Read the pipeline with inspect and test a fix with prepareMaintenance. Documents are lost only when the failure is not handled.', recent > 0);
    else add('info', 'ingest', 'Ingest pipeline ' + row.pipeline + ' had a few failures', evidence, 'Usually isolated malformed documents.');
  }
  return rows.filter(r => r.documents).sort((a, b) => b.ms - a.ms).slice(0, 10).map(r => ({pipeline:r.pipeline, documents:r.documents, failed:r.failed, totalSeconds:round(r.ms / 1000), msPerDocument:round(r.ms / r.documents)}));
}

async function checkShards(add, dataNodes) {
  const rows = (await es('GET', '/_cat/shards?format=json&bytes=b&h=index,shard,prirep,state,store,node,unassigned.reason'))
    .map(r => ({index:r.index, shard:Number(r.shard), primary:r.prirep === 'p', state:r.state, bytes:Number(r.store ?? 0), node:r.node, reason:r['unassigned.reason']}));
  const lost = rows.filter(r => r.state === 'UNASSIGNED'), started = rows.filter(r => r.node && r.state !== 'UNASSIGNED');
  if (lost.length) {
    const examples = [];
    for (const row of [...lost].sort((a, b) => b.primary - a.primary).slice(0, 3)) {
      try {
        const found = await es('POST', '/_cluster/allocation/explain', {index:row.index, shard:row.shard, primary:row.primary});
        const why = [...new Set((found.node_allocation_decisions ?? []).flatMap(n => (n.deciders ?? []).filter(d => d.decision !== 'YES').map(d => clip(d.explanation, 250))))];
        examples.push({index:row.index, shard:row.shard, primary:row.primary, reason:row.reason, since:found.unassigned_info?.at, explanation:clip(found.allocate_explanation), deciders:why.slice(0, 4)});
      } catch (err) { examples.push({index:row.index, shard:row.shard, primary:row.primary, reason:row.reason, error:err.message}); }
    }
    const primaries = lost.filter(r => r.primary).length;
    if (primaries) add('critical', 'shards', plural(primaries, 'primary shard is', 'primary shards are') + ' not available', {examples}, 'Searches and writes on these indices fail or are incomplete. Follow the deciders, or restore from a snapshot.', true);
    else add('warning', 'shards', plural(lost.length, 'replica is', 'replicas are') + ' not allocated', {indices:[...new Set(lost.map(r => r.index))].slice(0, 20), examples},
      dataNodes === 1 ? 'With one data node a replica can never be allocated. Set number_of_replicas to 0 on these indices, or add a node.' : 'Data is available but has less redundancy. Follow the deciders.', true);
  }
  const large = started.filter(r => r.primary && r.bytes > 50 * gigabyte).sort((a, b) => b.bytes - a.bytes);
  if (large.length) add('warning', 'shards', plural(large.length, 'primary shard is', 'primary shards are') + ' larger than 50 GB', {examples:large.slice(0, 5).map(r => ({index:r.index, bytes:r.bytes}))}, 'Large shards recover and merge slowly. Roll over earlier through ILM.');
  const perNode = {};
  for (const r of started) perNode[r.node] = (perNode[r.node] ?? 0) + 1;
  const small = started.filter(r => r.bytes < gigabyte).length;
  if (started.length >= 500 && small / started.length > 0.8) add('info', 'shards', 'Most shards are smaller than 1 GB', {shards:started.length, small}, 'Each shard costs memory. Longer rollover periods would reduce the count.');
  return {total:rows.length, unassigned:lost.length, perNode, smallerThan1GB:small, largestBytes:Math.max(0, ...started.map(r => r.bytes))};
}

const indicatorLevel = {red:'critical', yellow:'warning', unknown:'info'};
async function checkReport(add) {
  const report = await es('GET', '/_health_report');
  const indicators = {};
  for (const [name, indicator] of Object.entries(report.indicators ?? {})) {
    indicators[name] = indicator.status;
    if (!indicatorLevel[indicator.status]) continue;
    add(indicatorLevel[indicator.status], 'elasticsearch', name + ': ' + clip(indicator.symptom), {impacts:(indicator.impacts ?? []).slice(0, 3).map(i => clip(i.description)),
      causes:(indicator.diagnosis ?? []).slice(0, 3).map(d => clip(d.cause))}, (indicator.diagnosis ?? []).slice(0, 2).map(d => clip(d.action)).join(' ') || undefined, true, name);
  }
  return {status:report.status, indicators};
}

async function checkLifecycle(add) {
  const found = await inspect({resource:'ilm_explain', onlyErrors:true, limit:20});
  if (found.total) add('warning', 'lifecycle', plural(found.total, 'index has', 'indices have') + ' an ILM error', {examples:found.indices.slice(0, 5).map(({index, policy, failedStep, retries, stepInfo}) => ({index, policy, failedStep, retries, reason:stepInfo?.reason}))}, 'Retention and rollover are stopped for these indices. Fix the cause and Elasticsearch retries.', true);
  return {errors:found.total};
}

async function checkSnapshots(add) {
  const policies = Object.entries(await es('GET', '/_slm/policy')).map(([id, p]) => ({id, lastSuccess:p.last_success?.time, lastFailure:p.last_failure?.time, details:clip(p.last_failure?.details), next:p.next_execution_millis}));
  if (!policies.length) add('warning', 'snapshots', 'No snapshot policy exists', {}, 'Confirm that something else takes snapshots. Without one, a deletion cannot be undone.');
  const iso = ms => ms ? new Date(ms).toISOString() : null;
  for (const p of policies) {
    if ((p.lastFailure ?? 0) > (p.lastSuccess ?? 0)) add('critical', 'snapshots', 'The latest snapshot of policy ' + p.id + ' failed', {lastFailure:iso(p.lastFailure), lastSuccess:iso(p.lastSuccess), details:p.details}, 'Check the repository and its credentials.', true);
  }
  const latest = Math.max(0, ...policies.map(p => p.lastSuccess ?? 0));
  if (policies.length && Date.now() - latest > 3 * 86400000) add('warning', 'snapshots', 'No successful snapshot in the last 3 days', {lastSuccess:iso(latest)}, 'Check the schedule and whether SLM is running.', true);
  return {policies:policies.length, lastSuccess:iso(latest)};
}

async function checkTasks(add) {
  const [{tasks, failures}, pending] = await Promise.all([listTasks('*search*,*byquery*,*forcemerge*,*reindex*'), es('GET', '/_cluster/pending_tasks')]);
  const long = tasks.filter(t => !t.parent && t.runningSeconds > 600 && !/persistent|\[c\]/.test(t.action));
  if (long.length) add('info', 'tasks', plural(long.length, 'operation has', 'operations have') + ' been running for more than 10 minutes', {examples:long.slice(0, 5).map(({id, action, runningSeconds}) => ({id, action, runningSeconds}))}, 'Confirm that they are expected.', true);
  const stuck = (pending.tasks ?? []).filter(t => t.time_in_queue_millis > 30000);
  if (stuck.length) add('warning', 'cluster', 'Cluster state changes have waited for more than 30 seconds', {waiting:stuck.length, oldestMs:Math.max(...stuck.map(t => t.time_in_queue_millis))}, 'The master node is overloaded. Look for frequent mapping updates or too many shards.', true);
  return {longRunning:long.length, pendingClusterTasks:pending.tasks?.length ?? 0, ...(failures.length && {nodesWithoutAnswer:failures.length})};
}

async function checkKibana(add) {
  const found = await kibana({resource:'status'}), level = found.status?.overall?.level, p = found.metrics?.process;
  const bad = Object.entries({...found.status?.core, ...found.status?.plugins}).filter(([, s]) => ['critical','unavailable','degraded'].includes(s.level)).map(([name, s]) => ({name, level:s.level, summary:clip(s.summary, 200)}));
  if (level && level !== 'available') add(level === 'degraded' ? 'warning' : 'critical', 'kibana', 'Kibana reports ' + level, {services:bad.slice(0, 5)}, 'Alert rules may not be running.', true);
  const heapPercent = percent(p?.memory?.heap?.used_in_bytes, p?.memory?.heap?.size_limit);
  if (heapPercent >= 85) add('warning', 'kibana', 'Kibana uses most of its memory', {heapPercent}, 'Large exports and reports can crash it. Give Kibana more memory.', true);
  if (p?.uptime_in_millis < 3600000) add('info', 'kibana', 'Kibana started less than an hour ago', {upSeconds:Math.round(p.uptime_in_millis / 1000)}, 'Confirm that the restart was planned.');
  return {level, version:found.version?.number, upHours:p?.uptime_in_millis && round(p.uptime_in_millis / 3600000), heapPercent, heapLimitBytes:p?.memory?.heap?.size_limit, eventLoopDelayMs:p?.event_loop_delay && round(p.event_loop_delay)};
}

export async function analyzeHealth({intervalSeconds = 10} = {}) {
  if (!Number.isInteger(intervalSeconds) || intervalSeconds < 2 || intervalSeconds > 60) throw Error('intervalSeconds must be between 2 and 60.');
  const findings = [], checks = {}, notChecked = [];
  const add = (severity, area, finding, evidence, action, current = false, indicator) => findings.push({severity, area, finding, current, evidence, action, indicator});
  // One check that fails must not hide the others, and must not look like good health.
  const check = async (name, run) => {
    try { return checks[name] = await run(); }
    catch (err) { notChecked.push({check:name, error:err.message}); }
  };
  const health = await es('GET', '/_cluster/health');
  // The wall clock can jump back, for example when WSL adjusts it, so the interval uses a monotonic one.
  const measuredAt = new Date().toISOString(), start = performance.now();
  const before = await readNodes().catch(err => { notChecked.push({check:'nodes', error:err.message}); });
  await Promise.all([
    check('healthReport', () => checkReport(add)), check('shards', () => checkShards(add, health.number_of_data_nodes)), check('lifecycle', () => checkLifecycle(add)),
    check('snapshots', () => checkSnapshots(add)), check('tasks', () => checkTasks(add)),
    setting('KIBANA_URL') ? check('kibana', () => checkKibana(add)) : notChecked.push({check:'kibana', error:'KIBANA_URL is not configured.'})
  ]);
  let seconds;
  if (before) {
    await new Promise(done => setTimeout(done, Math.max(0, intervalSeconds * 1000 - (performance.now() - start))));
    await check('nodes', async () => {
      const after = await readNodes();
      seconds = round((performance.now() - start) / 1000);
      const nodes = checkNodes(before, after, seconds, add);
      checks.slowestPipelines = checkPipelines(before, after, seconds, add);
      return nodes;
    });
  }
  // Elasticsearch knows its own disk limits and reasons, so its report wins. The own checks fill in when it is missing.
  const reported = checks.healthReport?.indicators ?? {};
  if (!reported.disk) for (const node of checks.nodes ?? []) if (node.diskUsedPercent >= 85) add(node.diskUsedPercent >= 90 ? 'critical' : 'warning', 'disk', 'Disk is filling up on ' + node.node, {usedPercent:node.diskUsedPercent}, 'Free space or extend the disk. Use analyzeStorage to see what takes it.', true);
  // The shard check explains the same symptom in more detail than the report.
  const kept = findings.filter(f => !(f.indicator === 'shards_availability' && findings.some(x => x.area === 'shards' && /not a(llocated|vailable)/.test(x.finding))))
    .map(({indicator, ...f}) => f).sort((a, b) => levels.indexOf(a.severity) - levels.indexOf(b.severity) || b.current - a.current);
  const counts = Object.fromEntries(levels.map(level => [level, kept.filter(f => f.severity === level).length]));
  return {verdict:counts.critical ? 'critical' : counts.warning ? 'warning' : notChecked.length ? 'incomplete' : 'healthy', complete:!notChecked.length, measuredAt, intervalSeconds:seconds,
    cluster:{name:health.cluster_name, status:health.status, nodes:health.number_of_nodes, dataNodes:health.number_of_data_nodes, activeShards:health.active_shards},
    counts, findings:kept, notChecked, checks,
    note:'current is true when the problem was seen now. Other findings come from counters that start with the node. A short measurement can miss problems that happen only at peak hours. Dead space and disk forecast are in analyzeStorage.'};
}
