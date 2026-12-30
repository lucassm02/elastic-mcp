import {es, indexPath} from './elastic.mjs';

// Policy, pipeline, repository and node names may hold dots and @, and reads accept wildcards.
export function resourceName(value, {wildcards = true} = {}) {
  const pattern = wildcards ? /^[a-zA-Z0-9.@_*+-]+$/ : /^[a-zA-Z0-9.@_+-]+$/;
  if (typeof value !== 'string' || value.length > 255 || !pattern.test(value) || ['.','..'].includes(value)) {
    throw Error('Invalid name. Use letters, digits and . @ _ + -' + (wildcards ? ', with * as a wildcard.' : ', without wildcards.'));
  }
  return encodeURIComponent(value);
}
export function taskPath(id) {
  if (typeof id !== 'string' || !/^[a-zA-Z0-9_-]+:\d+$/.test(id)) throw Error('Invalid task ID. Expected node:number.');
  return '/_tasks/' + encodeURIComponent(id);
}
function actionFilter(value) {
  if (typeof value !== 'string' || !/^[a-zA-Z0-9:/_*.,\[\]-]+$/.test(value)) throw Error('Invalid task action filter, for example *forcemerge*.');
  return encodeURIComponent(value);
}
function bounded(value, fallback, max) {
  const n = value ?? fallback;
  if (!Number.isInteger(n) || n < 1 || n > max) throw Error('limit must be between 1 and ' + max + '.');
  return n;
}
const number = value => value === null || value === undefined || value === '' ? null : Number(value);
const clip = (value, max = 500) => typeof value === 'string' && value.length > max ? value.slice(0, max) + '…' : value;
const iso = millis => Number.isFinite(millis) && millis > 0 ? new Date(millis).toISOString() : undefined;
export const percent = (part, whole) => whole > 0 ? Math.round(part / whole * 10000) / 100 : null;
const page = (rows, limit, key) => ({total:rows.length, returned:Math.min(rows.length, limit), truncated:rows.length > limit, [key]:rows.slice(0, limit)});
const matching = pattern => {
  const source = pattern.split('*').map(part => part.replace(/[.+]/g, '\\$&')).join('.*');
  return name => new RegExp('^' + source + '$').test(name);
};

const numericColumns = ['pri','rep','docs.count','docs.deleted','store.size','pri.store.size','dataset.size'];
const indexColumns = ['health','status','index','uuid',...numericColumns,'creation.date.string'];
const defaultColumns = ['index','health','status','pri','rep','docs.count','docs.deleted','store.size','pri.store.size'];
async function indices({index = '*', columns = defaultColumns, sort = 'store.size:desc', limit}) {
  const max = bounded(limit, 100, 5000);
  if (!Array.isArray(columns) || !columns.length || columns.some(c => !indexColumns.includes(c))) {
    throw Error('Choose columns from: ' + indexColumns.join(', '));
  }
  const [key, direction = 'asc', extra] = String(sort).split(':');
  if (!indexColumns.includes(key) || !['asc','desc'].includes(direction) || extra !== undefined) throw Error('Use sort as column:asc or column:desc.');
  const fetched = [...new Set([...columns, key])];
  const rows = (await es('GET', '/_cat/indices/' + indexPath(index) + '?format=json&bytes=b&h=' + fetched.join(',')))
    .map(row => Object.fromEntries(fetched.map(c => [c, numericColumns.includes(c) ? number(row[c]) : row[c] ?? null])));
  const sign = direction === 'desc' ? -1 : 1;
  // Closed indices report no sizes and stay at the end in both directions.
  rows.sort((a, b) => a[key] === null || b[key] === null ? (a[key] === null) - (b[key] === null)
    : sign * (typeof a[key] === 'number' ? a[key] - b[key] : a[key].localeCompare(b[key])));
  return {sizes:'bytes', sort:key + ':' + direction,
    ...page(rows.map(row => Object.fromEntries(columns.map(c => [c, row[c]]))), max, 'indices')};
}

export async function allocation() {
  const columns = ['node','node.role','shards','disk.indices','disk.used','disk.avail','disk.total','disk.percent'];
  const rows = await es('GET', '/_cat/allocation?format=json&bytes=b&h=' + columns.join(','));
  const nodes = [];
  let unassignedShards = 0;
  for (const row of rows) {
    if (row.node === 'UNASSIGNED') { unassignedShards += number(row.shards) ?? 0; continue; }
    nodes.push({node:row.node, roles:row['node.role'], shards:number(row.shards), indicesBytes:number(row['disk.indices']),
      usedBytes:number(row['disk.used']), availableBytes:number(row['disk.avail']), totalBytes:number(row['disk.total']),
      usedPercent:percent(number(row['disk.used']), number(row['disk.total'])) ?? number(row['disk.percent'])});
  }
  const sum = key => nodes.reduce((n, node) => n + (node[key] ?? 0), 0);
  const totals = {usedBytes:sum('usedBytes'), availableBytes:sum('availableBytes'), totalBytes:sum('totalBytes')};
  return {sizes:'bytes', totals:{...totals, usedPercent:percent(totals.usedBytes, totals.totalBytes)}, unassignedShards, nodes,
    note:'usedBytes covers everything on the disk, not only indices. Totals add all nodes, including frozen nodes, whose disk is a cache.'};
}

async function ilmPolicy({name, limit}) {
  const max = bounded(limit, 50, 500);
  const wildcard = name?.includes('*');
  const path = name && !wildcard ? '/' + resourceName(name) : '';
  if (wildcard) resourceName(name);
  const keep = wildcard ? matching(name) : () => true;
  const policies = Object.entries(await es('GET', '/_ilm/policy' + path)).filter(([key]) => keep(key)).map(([key, value]) => {
    const used = value.in_use_by ?? {};
    const users = kind => ({count:used[kind]?.length ?? 0, names:(used[kind] ?? []).slice(0, name && !wildcard ? 100 : 5)});
    return {name:key, version:value.version, modified:value.modified_date, managed:value.policy?._meta?.managed,
      deleteAfter:value.policy?.phases?.delete?.min_age ?? null, phases:value.policy?.phases,
      inUseBy:{indices:users('indices'), dataStreams:users('data_streams'), templates:users('composable_templates')}};
  });
  policies.sort((a, b) => b.inUseBy.indices.count - a.inUseBy.indices.count || a.name.localeCompare(b.name));
  return {note:'deleteAfter is counted from rollover when the policy rolls over, otherwise from index creation. null means the policy never deletes.',
    ...page(policies, max, 'policies')};
}
async function ilmExplain({index = '*', onlyErrors = false, onlyManaged = false, limit}) {
  const max = bounded(limit, 100, 2000);
  const response = await es('GET', '/' + indexPath(index) + '/_ilm/explain?expand_wildcards=open,hidden&only_errors=' + !!onlyErrors + '&only_managed=' + !!onlyManaged);
  const rows = Object.values(response.indices ?? {}).map(x => ({
    index:x.index, managed:x.managed, policy:x.policy, phase:x.phase, action:x.action, step:x.step, age:x.age,
    lifecycleDate:x.lifecycle_date ?? iso(x.lifecycle_date_millis), failedStep:x.failed_step, retries:x.failed_step_retry_count,
    stepInfo:x.step_info && {type:x.step_info.type, reason:clip(x.step_info.reason ?? x.step_info.message)}
  }));
  return page(rows, max, 'indices');
}

export function taskSummary(task, max = 500) {
  return {id:task.node + ':' + task.id, action:task.action, description:clip(task.description, max), startedAt:iso(task.start_time_in_millis),
    runningSeconds:Math.round(task.running_time_in_nanos / 1e6) / 1000, cancellable:task.cancellable, cancelled:task.cancelled,
    parent:task.parent_task_id, status:task.status};
}
export async function listTasks(actions) {
  const response = await es('GET', '/_tasks?detailed=true&group_by=none' + (actions ? '&actions=' + actionFilter(actions) : ''));
  const failures = [...(response.node_failures ?? []), ...(response.task_failures ?? [])];
  return {failures, tasks:(response.tasks ?? []).map(t => taskSummary(t, Infinity)).sort((a, b) => b.runningSeconds - a.runningSeconds)};
}
export async function readTask(id) {
  const {completed, task, response, error} = await es('GET', taskPath(id));
  return {completed, task:taskSummary(task), response, error};
}
async function tasks({id, actions, limit}) {
  const max = bounded(limit, 50, 1000);
  if (id !== undefined) return readTask(id);
  const found = await listTasks(actions);
  return {...page(found.tasks.map(t => ({...t, description:clip(t.description)})), max, 'tasks'), ...(found.failures.length && {incomplete:'Some nodes did not answer: ' + found.failures.length})};
}

async function segments({index, limit}) {
  if (index === undefined) throw Error('Supply index. Segment listings are large, so start with one index or data stream.');
  const max = bounded(limit, 20, 500);
  const response = await es('GET', '/' + indexPath(index) + '/_segments?expand_wildcards=open,hidden');
  const all = [], perIndex = [];
  for (const [name, value] of Object.entries(response.indices ?? {})) {
    const row = {index:name, primaryShards:0, segments:0, liveDocs:0, deletedDocs:0, sizeBytes:0};
    for (const [shard, copies] of Object.entries(value.shards)) for (const copy of copies) {
      if (!copy.routing?.primary) continue;
      row.primaryShards++;
      for (const [id, s] of Object.entries(copy.segments)) {
        row.segments++;
        row.liveDocs += s.num_docs;
        row.deletedDocs += s.deleted_docs;
        row.sizeBytes += s.size_in_bytes;
        all.push({index:name, shard:Number(shard), segment:id, liveDocs:s.num_docs, deletedDocs:s.deleted_docs,
          deletedPercent:percent(s.deleted_docs, s.num_docs + s.deleted_docs), sizeBytes:s.size_in_bytes});
      }
    }
    perIndex.push({...row, deletedPercent:percent(row.deletedDocs, row.liveDocs + row.deletedDocs)});
  }
  const bySize = (a, b) => b.sizeBytes - a.sizeBytes;
  return {scope:'primary shards', ...page(perIndex.sort(bySize), max, 'indices'), segmentCount:all.length, largestSegments:all.sort(bySize).slice(0, max)};
}

async function indexStats({index = '*', limit}) {
  const max = bounded(limit, 50, 2000);
  const response = await es('GET', '/' + indexPath(index) + '/_stats/docs,store,indexing,search,merge,segments?expand_wildcards=open,hidden');
  const shape = s => s && {liveDocs:s.docs?.count, deletedDocs:s.docs?.deleted, sizeBytes:s.store?.size_in_bytes, segments:s.segments?.count,
    indexed:s.indexing?.index_total, deletedOperations:s.indexing?.delete_total, searches:s.search?.query_total, searchMs:s.search?.query_time_in_millis,
    mergesRunning:s.merges?.current, merges:s.merges?.total, mergeMs:s.merges?.total_time_in_millis, mergedBytes:s.merges?.total_size_in_bytes};
  const rows = Object.entries(response.indices ?? {}).map(([name, value]) => ({index:name, primaries:shape(value.primaries), total:shape(value.total)}));
  rows.sort((a, b) => (b.total.sizeBytes ?? 0) - (a.total.sizeBytes ?? 0));
  return {note:'Operation counters start when each shard was allocated to its node.', all:{primaries:shape(response._all?.primaries), total:shape(response._all?.total)},
    ...page(rows, max, 'indices')};
}

async function nodeStats({name}) {
  const response = await es('GET', '/_nodes/' + (name ? resourceName(name) + '/' : '') + 'stats/os,jvm,fs,process');
  return {nodes:Object.entries(response.nodes ?? {}).map(([id, n]) => {
    const old = n.jvm?.gc?.collectors?.old, io = n.fs?.io_stats?.total;
    return {id, name:n.name, roles:n.roles, upSeconds:Math.round((n.jvm?.uptime_in_millis ?? 0) / 1000),
      cpu:{percent:n.os?.cpu?.percent, processPercent:n.process?.cpu?.percent, load:n.os?.cpu?.load_average}, memoryUsedPercent:n.os?.mem?.used_percent,
      heap:{usedPercent:n.jvm?.mem?.heap_used_percent, usedBytes:n.jvm?.mem?.heap_used_in_bytes, maxBytes:n.jvm?.mem?.heap_max_in_bytes,
        oldGcCount:old?.collection_count, oldGcMs:old?.collection_time_in_millis},
      filesystem:{totalBytes:n.fs?.total?.total_in_bytes, availableBytes:n.fs?.total?.available_in_bytes,
        usedPercent:n.fs?.total && percent(n.fs.total.total_in_bytes - n.fs.total.available_in_bytes, n.fs.total.total_in_bytes)},
      io:io && {operations:io.operations, readKilobytes:io.read_kilobytes, writeKilobytes:io.write_kilobytes, busyMs:io.io_time_in_millis}};
  }), note:'GC and I/O values are counters since the node started. Compare two readings to get a rate.'};
}

async function snapshots({name = '*', limit}) {
  const max = bounded(limit, 20, 200);
  const repository = resourceName(name);
  const settled = await Promise.allSettled([
    es('GET', '/_slm/policy'),
    es('GET', '/_snapshot/' + repository + '/_all?sort=start_time&order=desc&index_names=false&ignore_unavailable=true&size=' + max)
  ]);
  // One of the two privileges may be missing, and the other half is still useful.
  if (settled.every(r => r.status === 'rejected')) throw settled[0].reason;
  const [policies, latest] = settled.map(r => r.value);
  const last = x => x && {snapshot:x.snapshot_name, at:iso(x.time), details:clip(x.details)};
  return {
    policies:policies && Object.entries(policies).map(([id, p]) => ({id, schedule:p.policy?.schedule, repository:p.policy?.repository,
      retention:p.policy?.retention, nextExecution:iso(p.next_execution_millis) ?? p.next_execution,
      lastSuccess:last(p.last_success), lastFailure:last(p.last_failure)})),
    total:latest?.total, latest:latest && (latest.snapshots ?? []).map(s => ({snapshot:s.snapshot, repository:s.repository, state:s.state,
      startedAt:s.start_time, endedAt:s.end_time, durationMs:s.duration_in_millis, shards:s.shards, failures:s.failures?.length ?? 0})),
    ...(settled.some(r => r.status === 'rejected') && {errors:settled.filter(r => r.status === 'rejected').map(r => r.reason.message)})
  };
}

async function ingestPipelines({name, limit}) {
  const max = bounded(limit, 100, 2000);
  const exact = name !== undefined && !name.includes?.('*');
  const response = await es('GET', '/_ingest/pipeline' + (name === undefined ? '' : '/' + resourceName(name)));
  if (exact) return {pipelines:response};
  return {note:'Pass an exact name to read a full definition.', ...page(Object.entries(response).map(([id, p]) => ({name:id, description:clip(p.description, 200),
    version:p.version, managed:p._meta?.managed, processors:(p.processors ?? []).map(x => Object.keys(x)[0]), onFailure:p.on_failure?.length ?? 0})), max, 'pipelines')};
}

async function dataStreams({index = '*', limit}) {
  const max = bounded(limit, 100, 2000);
  const response = await es('GET', '/_data_stream/' + indexPath(index) + '?expand_wildcards=open,hidden');
  const single = response.data_streams.length === 1;
  return page(response.data_streams.map(d => ({name:d.name, status:d.status, template:d.template, ilmPolicy:d.ilm_policy, managedBy:d.next_generation_managed_by,
    lifecycle:d.lifecycle, generation:d.generation, hidden:d.hidden, backingIndices:d.indices.length, writeIndex:d.indices.at(-1)?.index_name,
    ...(single && {indices:d.indices.map(i => ({index:i.index_name, ilmPolicy:i.ilm_policy, managedBy:i.managed_by}))})})), max, 'dataStreams');
}

const direct = {
  health:() => '/_cluster/health', cluster_settings:() => '/_cluster/settings?flat_settings=true',
  mappings:index => '/' + index + '/_mapping', settings:index => '/' + index + '/_settings?flat_settings=true', resolve:index => '/_resolve/index/' + index
};
const shaped = {indices, allocation, ilm_policy:ilmPolicy, ilm_explain:ilmExplain, tasks, segments, index_stats:indexStats, node_stats:nodeStats,
  snapshots, ingest_pipelines:ingestPipelines, data_streams:dataStreams};
export const inspectResources = [...Object.keys(direct), ...Object.keys(shaped)];
export async function inspect({resource, ...options}) {
  if (Object.hasOwn(direct, resource)) return es('GET', direct[resource](indexPath(options.index ?? '*')));
  if (!Object.hasOwn(shaped, resource)) throw Error('Recurso de inspeção desconhecido.');
  return shaped[resource](options);
}
