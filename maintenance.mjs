import {createHash, randomUUID} from 'node:crypto';
import {es, indexPath, setting, activeConnection, clientId} from './elastic.mjs';
import {allocation, listTasks, percent, resourceName, taskPath, taskSummary} from './diagnostics.mjs';
import {resolveTargets, indexSizes} from './storage.mjs';
import {MASK, createMasker} from './masking.mjs';

export const operations = ['forcemerge','delete_by_query','put_pipeline','put_ilm_policy','put_data_stream','put_rollover_alias'];
const maxIndices = 20;
const tokenMinutes = 5;
const highWatermarkPercent = 90;
const isObject = v => !!v && typeof v === 'object' && !Array.isArray(v);

export function requireWriteAccess(operation) {
  const access = String(setting('ELASTICSEARCH_WRITE_ACCESS') ?? 'read').split(',').map(x => x.trim());
  if (!access.includes('all') && !access.includes(operation)) {
    throw Error('This operation requires ELASTICSEARCH_WRITE_ACCESS=' + operation + ' or all in the connection. Current setting: ' + access.join(',') + '. KIBANA_WRITE_ACCESS does not grant it.');
  }
}

function requireAccess(operation) {
  if (!operations.includes(operation)) throw Error('Choose operation from: ' + operations.join(', '));
  requireWriteAccess(operation);
}

// Property order does not change a definition, so it must not change its digest.
const canonical = value => Array.isArray(value) ? '[' + value.map(canonical).join(',') + ']'
  : isObject(value) ? '{' + Object.keys(value).filter(k => value[k] !== undefined).sort().map(k => JSON.stringify(k) + ':' + canonical(value[k])).join(',') + '}' : JSON.stringify(value ?? null);
export const digest = value => createHash('sha256').update(canonical(value)).digest('hex');
const binding = (operation, args) => digest({connection:activeConnection(), url:setting('ELASTICSEARCH_URL'), operation, args});

// Tokens live in this process only, so a restart invalidates them.
const tokens = new Map();
function issue(operation, args, state) {
  for (const [token, record] of tokens) if (record.expires <= Date.now()) tokens.delete(token);
  const token = randomUUID(), expires = Date.now() + tokenMinutes * 60000;
  tokens.set(token, {expires, binding:binding(operation, args), state});
  return {confirmationToken:token, expiresAt:new Date(expires).toISOString()};
}
function verify(token, operation, args) {
  const record = typeof token === 'string' ? tokens.get(token) : undefined;
  if (!record) throw Error('Execution requires a confirmationToken from prepareMaintenance. Tokens are single use and end when the server restarts.');
  if (record.expires <= Date.now()) {
    tokens.delete(token);
    throw Error('The confirmation token expired. Run prepareMaintenance again.');
  }
  if (record.binding !== binding(operation, args)) throw Error('The confirmation token was issued for another connection, operation, target or argument. Pass the execute object from prepareMaintenance unchanged.');
  return record;
}

// Adds the data stream and alias write index, which a pattern on backing indices alone does not reveal.
async function targetsOf(pattern) {
  const targets = await resolveTargets(pattern);
  const streams = [...new Set([...targets.values()].map(t => t.dataStream).filter(Boolean))];
  const writing = new Set();
  for (let i = 0; i < streams.length; i += 20) {
    const found = await es('GET', '/_data_stream/' + streams.slice(i, i + 20).map(encodeURIComponent).join(',') + '?expand_wildcards=open,hidden');
    for (const stream of found.data_streams) writing.add(stream.indices.at(-1)?.index_name);
  }
  const aliased = [...targets.values()].filter(t => !t.dataStream && t.aliases.length).map(t => t.index);
  for (let i = 0; i < aliased.length; i += 20) {
    const found = await es('GET', '/' + aliased.slice(i, i + 20).map(encodeURIComponent).join(',') + '/_alias');
    for (const [index, value] of Object.entries(found)) if (Object.values(value.aliases ?? {}).some(a => a.is_write_index)) writing.add(index);
  }
  for (const target of targets.values()) target.writeIndex = writing.has(target.index);
  return targets;
}

const busyActions = {'indices:admin/forcemerge':'force merge', 'indices:data/write/delete/byquery':'delete by query', 'indices:data/write/update/byquery':'update by query'};
// Task descriptions name the requested indices in brackets, possibly as patterns, aliases or data streams.
function touches(description, target) {
  const names = /\[([^\]]*)\]/.exec(description ?? '')?.[1];
  if (!names || names === 'all indices') return true;
  const own = [target.index, target.dataStream, ...target.aliases].filter(Boolean);
  return names.split(/,\s*/).some(raw => {
    const name = raw.split('::')[0];
    if (name === '_all' || name.startsWith('<')) return true;
    const pattern = new RegExp('^' + name.split('*').map(p => p.replace(/[.+?^${}()|\\]/g, '\\$&')).join('.*') + '$');
    return own.some(x => pattern.test(x));
  });
}
async function busyTasks() {
  const {tasks, failures} = await listTasks(Object.keys(busyActions).join(','));
  if (failures.length) throw Error('Some nodes did not report their tasks, so a running operation could go unnoticed. Try again later.');
  return target => {
    const task = tasks.find(t => touches(t.description, target));
    return task && 'a ' + (busyActions[task.action] ?? task.action) + ' is running on it (task ' + task.id + ')';
  };
}
function structuralProblem(target) {
  if ((target.dataStream ?? target.index).startsWith('.')) return 'system and hidden indices are not allowed';
  if (/^(partial|restored)-/.test(target.index)) return 'searchable snapshot indices are read-only';
}
function concrete(indices) {
  if (!Array.isArray(indices) || !indices.length || indices.length > maxIndices) throw Error('Pass indices with 1 to ' + maxIndices + ' concrete names, as returned by prepareMaintenance.');
  for (const name of indices) if (typeof name !== 'string' || !/^[a-z0-9.][a-z0-9._+-]*$/.test(name) || /^\.+$/.test(name)) throw Error('Wildcards, lists and exclusions are not accepted at execution. Pass concrete index names.');
  return [...new Set(indices)].sort();
}
function assertExact(targets, indices) {
  if (targets.size !== indices.length || indices.some(name => !targets.has(name))) throw Error('Pass concrete index names, not aliases or data streams.');
}

function diskLimit() {
  const value = Number(setting('FORCEMERGE_MAX_DISK_PERCENT') || 80);
  if (!(value >= 1 && value <= highWatermarkPercent)) throw Error('FORCEMERGE_MAX_DISK_PERCENT must be between 1 and ' + highWatermarkPercent + '.');
  return value;
}
// A merge writes the new segments before it removes the old ones.
async function spaceCheck(names, copies) {
  const limit = diskLimit(), disk = await allocation(), nodes = new Map(disk.nodes.map(n => [n.node, {...n, reserved:0}]));
  const shards = new Map(names.map(name => [name, []]));
  for (let i = 0; i < names.length; i += maxIndices) {
    const rows = await es('GET', '/_cat/shards/' + names.slice(i, i + maxIndices).join(',') + '?format=json&bytes=b&h=index,shard,prirep,state,store,node');
    for (const row of rows) shards.get(row.index)?.push(row);
  }
  function problem(name) {
    const own = shards.get(name).filter(s => s.state !== 'UNASSIGNED');
    if (!own.length || own.some(s => s.state !== 'STARTED')) return 'its shards are not all started';
    const needed = new Map();
    for (const s of own) needed.set(s.node, (needed.get(s.node) ?? 0) + Number(s.store ?? 0) * copies);
    for (const [name, bytes] of needed) {
      const node = nodes.get(name);
      if (!node?.totalBytes) return 'disk use of a node holding it is unknown';
      if (node.usedPercent >= limit) return 'node ' + name + ' uses ' + node.usedPercent + '% of its disk, at or above the limit of ' + limit + '%';
      const peak = node.usedBytes + node.reserved + bytes;
      if (node.reserved + bytes > node.availableBytes || peak > node.totalBytes * highWatermarkPercent / 100) {
        return 'the merge may need ' + bytes + ' temporary bytes on node ' + name + ', which would exceed ' + highWatermarkPercent + '% of its disk';
      }
    }
    for (const [node, bytes] of needed) nodes.get(node).reserved += bytes;
  }
  return {problem, report:() => ({limitPercent:limit, nodes:[...nodes.values()].filter(n => n.reserved).map(n => ({node:n.node, usedPercent:n.usedPercent,
    availableBytes:n.availableBytes, temporaryBytesNeeded:n.reserved, peakPercent:percent(n.usedBytes + n.reserved, n.totalBytes)}))})};
}

function forcemergeOptions({onlyExpungeDeletes, maxNumSegments}) {
  if (maxNumSegments === undefined) {
    if (onlyExpungeDeletes === false) throw Error('Set maxNumSegments, or leave onlyExpungeDeletes on.');
    return {onlyExpungeDeletes:true};
  }
  if (onlyExpungeDeletes) throw Error('Elasticsearch does not accept onlyExpungeDeletes together with maxNumSegments.');
  if (!Number.isInteger(maxNumSegments) || maxNumSegments < 1 || maxNumSegments > 1000) throw Error('maxNumSegments must be between 1 and 1000.');
  return {maxNumSegments};
}
async function planForcemerge(input, indices) {
  const options = forcemergeOptions(input);
  const pattern = indices ? indices.join(',') : indexPath(input.index);
  const [targets, sizes, busy] = await Promise.all([targetsOf(pattern), indexSizes(pattern), busyTasks()]);
  if (indices) assertExact(targets, indices);
  const refused = [], candidates = [];
  for (const row of sizes.sort((a, b) => b.estimatedDeadBytes - a.estimatedDeadBytes)) {
    const target = targets.get(row.index);
    if (!target) continue;
    const reason = structuralProblem(target) ?? (target.writeIndex ? 'it is the write index of its data stream or alias' : undefined) ?? busy(target) ??
      (options.onlyExpungeDeletes && !row.deletedDocs ? 'it has no deleted documents' : undefined);
    if (reason) refused.push({index:row.index, reason});
    else candidates.push({...row, dataStream:target.dataStream});
  }
  const chosen = [];
  let omitted = 0, space;
  if (candidates.length) {
    // max_num_segments can need up to twice the shard size in addition to the shard itself.
    space = await spaceCheck(candidates.slice(0, maxIndices * 3).map(c => c.index), options.onlyExpungeDeletes ? 1 : 2);
    for (const [i, row] of candidates.entries()) {
      if (chosen.length === maxIndices || i >= maxIndices * 3) { omitted++; continue; }
      const reason = space.problem(row.index);
      if (reason) refused.push({index:row.index, reason}); else chosen.push(row);
    }
  }
  const warnings = ['A force merge cannot be cancelled and uses disk I/O and CPU until it ends.',
    'Elasticsearch keeps recent deletions for a while, usually under a minute, to recover replicas. A merge started right after a deletion may return no space.'];
  if (options.onlyExpungeDeletes) warnings.push('Only segments above index.merge.policy.expunge_deletes_allowed (10% by default) are rewritten, so the space returned can be lower than estimated.');
  if (chosen.some(c => !c.dataStream)) warnings.push('Confirm that indices outside data streams no longer receive writes.');
  return {args:{indices:chosen.map(c => c.index).sort(), ...options}, refused, preview:{indices:chosen, omitted, disk:space?.report(),
    estimatedReclaimableBytes:chosen.reduce((n, c) => n + c.estimatedDeadBytes, 0), warnings}};
}

function matchesEverything(query) {
  const [key, ...others] = Object.keys(query);
  if (key === undefined) return true;
  if (others.length) return false;
  const value = query[key];
  if (key === 'match_all') return true;
  if (key === 'constant_score') return isObject(value?.filter) && matchesEverything(value.filter);
  if (['query_string','simple_query_string'].includes(key)) return ['','*','*:*'].includes(String(value?.query ?? '').trim());
  if (key !== 'bool') return false;
  const clauses = name => [].concat(value?.[name] ?? []);
  const should = clauses('should'), required = [...clauses('must'), ...clauses('filter')];
  const optional = !should.length || (value.minimum_should_match === undefined ? required.length > 0 : value.minimum_should_match === 0) || should.some(matchesEverything);
  return !clauses('must_not').length && required.every(matchesEverything) && optional;
}
async function planDeletion(input, indices) {
  const {query, conflicts, maxDocs, requestsPerSecond} = input;
  if (!isObject(query)) throw Error('delete_by_query requires a query.');
  if (matchesEverything(query)) throw Error('A query that matches every document is refused. Delete the index, or let ILM delete it.');
  if (JSON.stringify(query).includes(MASK)) throw Error('The query holds a masked value. Use the original one.');
  if (!['abort','proceed'].includes(conflicts)) throw Error('Set conflicts to abort (stop at the first version conflict) or proceed (skip conflicting documents).');
  if (maxDocs !== undefined && (!Number.isSafeInteger(maxDocs) || maxDocs < 1)) throw Error('maxDocs must be a positive integer.');
  if (requestsPerSecond !== undefined && !(Number.isFinite(requestsPerSecond) && requestsPerSecond > 0)) throw Error('requestsPerSecond must be positive.');
  const pattern = indices ? indices.join(',') : indexPath(input.index);
  const [targets, busy] = await Promise.all([targetsOf(pattern), busyTasks()]);
  if (indices) assertExact(targets, indices);
  const count = async path => {
    const found = await es('POST', '/' + path + '/_search?allow_partial_search_results=false&expand_wildcards=open,hidden',
      {size:0, track_total_hits:true, query, aggs:{indices:{terms:{field:'_index', size:1000}}}});
    if (found.timed_out || found.aggregations.indices.sum_other_doc_count) throw Error('The matching documents could not be counted completely. Narrow the index pattern.');
    return found.aggregations.indices.buckets;
  };
  const refused = [], chosen = [];
  for (const {key, doc_count} of await count(pattern)) {
    const target = targets.get(key);
    const reason = !target ? 'it could not be resolved' : structuralProblem(target) ?? busy(target);
    if (reason) refused.push({index:key, reason}); else chosen.push({index:key, dataStream:target.dataStream, writeIndex:target.writeIndex, matchingDocs:doc_count});
  }
  if (chosen.length > maxIndices) throw Error('The query matches documents in ' + chosen.length + ' indices. The limit is ' + maxIndices + ' per operation. Narrow the index pattern.');
  // An alias can carry a filter that the concrete indices do not have, so the preview counts what execution will match.
  if (chosen.length && !indices) {
    const exact = new Map((await count(chosen.map(c => c.index).join(','))).map(b => [b.key, b.doc_count]));
    for (const row of chosen) row.matchingDocs = exact.get(row.index) ?? 0;
  }
  const matching = chosen.reduce((n, c) => n + c.matchingDocs, 0);
  let liveDocs = 0;
  if (chosen.length) {
    liveDocs = (await es('POST', '/' + chosen.map(c => c.index).join(',') + '/_count')).count;
    if (matching >= liveDocs) throw Error('The query matches all ' + liveDocs + ' documents in ' + chosen.map(c => c.index).join(', ') + '. Delete the index, or let ILM delete it.');
  }
  return {args:{indices:chosen.map(c => c.index).sort(), query, conflicts, maxDocs:Math.min(maxDocs ?? matching, matching), requestsPerSecond}, refused,
    preview:{indices:chosen, matchingDocs:matching, liveDocs, matchingPercent:percent(matching, liveDocs), warnings:[
      'Deleted documents cannot be restored without a snapshot.', 'maxDocs is capped at the documents counted now, so documents that match later are not included.',
      'Disk space returns only when segments are merged. Until then deletions add to dead space.']}};
}

// Set by Elasticsearch and refused when sent back.
export const systemKeys = ['created_date','created_date_millis','modified_date','modified_date_millis'];
export const without = (value, keys) => value && Object.fromEntries(Object.entries(value).filter(([k]) => !keys.includes(k)));
async function existing(path, name) {
  try { return Object.entries(await es('GET', path)).find(([key]) => key === name)?.[1] ?? null; }
  catch (err) { if (err.status === 404) return null; throw err; }
}
function flatten(value, path = '', found = new Map()) {
  if ((isObject(value) || Array.isArray(value)) && Object.keys(value).length) for (const [k, x] of Object.entries(value)) flatten(x, path ? path + '.' + k : k, found);
  else if (value !== undefined) found.set(path, value);
  return found;
}
export function changes(current, proposed) {
  const before = flatten(current ?? {}), after = flatten(proposed), rows = [];
  for (const path of new Set([...before.keys(), ...after.keys()])) {
    if (path === '' || canonical(before.get(path)) === canonical(after.get(path)) && before.has(path) === after.has(path)) continue;
    rows.push({path, change:!before.has(path) ? 'added' : !after.has(path) ? 'removed' : 'changed', current:before.get(path), proposed:after.get(path)});
  }
  return rows;
}
function definitionPlan(name, current, proposed, warnings, extra = {}) {
  const changed = changes(current, proposed);
  if (current && !changed.length) throw Error('The proposed definition is identical to the current one.');
  if (current?._meta?.managed) warnings.unshift('This definition is managed by Elastic. An upgrade can overwrite the change.');
  if (current) warnings.unshift('PUT replaces the whole definition. Anything absent from the proposal is removed.');
  return {args:{name, definition:proposed}, refused:[], state:digest(current),
    preview:{exists:!!current, ...extra, definitionChanges:changed.slice(0, 200), changeCount:changed.length, currentDefinition:current, proposedDefinition:proposed, warnings}};
}
function checkDefinition(definition) {
  if (!isObject(definition)) throw Error('Pass the complete definition as an object.');
  if (JSON.stringify(definition).includes(MASK)) throw Error('The definition holds a masked value. Use the original one.');
}
// Runs the proposal on stored documents without saving anything, and shows only the fields that change, masked.
async function samplePipeline(pipeline, {sampleIndex, sampleQuery, sampleSize = 3}) {
  if (sampleIndex === undefined) {
    if (sampleQuery !== undefined) throw Error('sampleQuery requires sampleIndex.');
    // Compiles the definition. Failures of an empty document are expected and ignored.
    await es('POST', '/_ingest/pipeline/_simulate', {pipeline, docs:[{_index:'preview', _id:'1', _source:{}}]});
    return undefined;
  }
  if (!Number.isInteger(sampleSize) || sampleSize < 1 || sampleSize > 10) throw Error('sampleSize must be between 1 and 10.');
  if (sampleQuery !== undefined && !isObject(sampleQuery)) throw Error('sampleQuery must be a Query DSL object.');
  const {hits:{hits}} = await es('POST', '/' + indexPath(sampleIndex) + '/_search?allow_partial_search_results=false', {size:sampleSize, track_total_hits:false,
    ...(sampleQuery && {query:sampleQuery}), sort:[{'@timestamp':{order:'desc', unmapped_type:'date'}}]});
  if (!hits.length) throw Error('No sample document matches sampleIndex and sampleQuery.');
  // Clients write to the data stream, and reroute reads the stream name from _index, so a backing index name would not work.
  const written = index => /^\.ds-(.+)-\d{4}\.\d{2}\.\d{2}-\d{6}$/.exec(index)?.[1] ?? index;
  const {docs} = await es('POST', '/_ingest/pipeline/_simulate', {pipeline, docs:hits.map(({_index, _id, _source}) => ({_index:written(_index), _id, _source}))});
  const masker = createMasker();
  const shown = source => flatten(masker.output({_source:source})._source);
  const clip = value => typeof value === 'string' && value.length > 2000 ? value.slice(0, 2000) + '…' : value;
  const documents = hits.map((hit, i) => {
    const result = docs[i], id = {index:hit._index, document:hit._id};
    if (result?.error) return {...id, outcome:'failed', error:masker.text([result.error.type, result.error.reason].filter(Boolean).join(': ')).slice(0, 500)};
    if (!result?.doc) return {...id, outcome:'dropped'};
    const rows = changes(hit._source, result.doc._source);
    const before = shown(hit._source), after = shown(result.doc._source);
    const routedTo = result.doc._index !== written(hit._index) ? result.doc._index : undefined;
    return {...id, outcome:rows.length || routedTo ? 'changed' : 'unchanged', routedTo, fieldChanges:rows.slice(0, 50).map(({path, change}) =>
      ({path, change, before:clip(before.get(path)), after:clip(after.get(path))})), fieldChangeCount:rows.length};
  });
  return {documents, masking:masker.report().replace(/ Pass unmasked.*/, ''),
    note:'Simulated, nothing was stored. These documents already went through the current pipelines, so new documents can differ. A failure hidden by ignore_failure shows as unchanged.'};
}
async function planPipeline({name, definition, sampleIndex, sampleQuery, sampleSize}) {
  const path = '/_ingest/pipeline/' + resourceName(name, {wildcards:false});
  checkDefinition(definition);
  if (!Array.isArray(definition.processors)) throw Error('A pipeline definition requires a processors array.');
  const proposed = without(definition, systemKeys);
  const current = without(await existing(path, name), systemKeys);
  const sample = await samplePipeline(proposed, {sampleIndex, sampleQuery, sampleSize});
  const warnings = ['The change applies to every document indexed through this pipeline from now on. A failing processor can reject documents.'];
  if (JSON.stringify(proposed).includes('"reroute":')) warnings.push('reroute: the client that sends the documents needs permission to write to the new data stream, or they are rejected. Start with one low-volume source.',
    'reroute: processors after it are skipped, and the pipelines of the new data stream run next. If they include this pipeline, add a condition such as ctx.data_stream?.namespace == \'default\' so that a document is never routed twice.',
    'reroute: create the new data stream with put_data_stream first. Otherwise it starts with the default retention of its template.');
  return definitionPlan(name, current, proposed, warnings, {sample});
}
const units = {d:86400000, h:3600000, m:60000, s:1000, ms:1};
function millis(age) {
  const match = /^(\d+(?:\.\d+)?)(d|h|ms|m|s)$/.exec(age ?? '0ms');
  return match ? match[1] * units[match[2]] : null;
}
async function planPolicy({name, definition}) {
  const path = '/_ilm/policy/' + resourceName(name, {wildcards:false});
  checkDefinition(definition);
  const proposed = isObject(definition.policy) ? definition.policy : definition;
  if (!isObject(proposed.phases) || !Object.keys(proposed.phases).length) throw Error('An ILM policy definition requires phases.');
  const found = await existing(path, name), current = found?.policy ?? null;
  const warnings = [], before = current?.phases?.delete, after = proposed.phases.delete;
  const [oldAge, newAge] = [before, after].map(p => p && millis(p.min_age));
  if (after && !before) warnings.push('The policy gains a delete phase. Indices older than ' + (after.min_age ?? '0ms') + ' can be deleted soon after the change.');
  else if (after && (oldAge === null || newAge === null || newAge < oldAge)) warnings.push('Retention may become shorter (' + (before.min_age ?? '0ms') + ' to ' + (after.min_age ?? '0ms') + '). Indices already older than the new age can be deleted soon after the change.');
  else if (before && !after) warnings.push('The policy loses its delete phase. Indices will no longer be deleted.');
  warnings.push('Indices already inside a phase finish it with the definition they started with.');
  const used = found?.in_use_by ?? {};
  return definitionPlan(name, current, proposed, warnings, {version:found?.version,
    inUseBy:{indices:used.indices?.length ?? 0, dataStreams:used.data_streams ?? [], templates:used.composable_templates ?? []}});
}

// Reads the policy a retention change depends on, and states what it means for the age of the data.
async function policyFor(policy) {
  const found = await existing('/_ilm/policy/' + resourceName(policy, {wildcards:false}), policy);
  if (!found) throw Error('ILM policy ' + policy + ' does not exist. Create it first with put_ilm_policy.');
  const {phases} = found.policy, rollover = phases.hot?.actions?.rollover, deleteAfter = phases.delete && (phases.delete.min_age ?? '0ms');
  const warnings = [];
  if (!deleteAfter) warnings.push('This policy never deletes data.');
  else if (!rollover?.max_age) warnings.push('The policy has no rollover by age, so an index that fills slowly keeps its data much longer than ' + deleteAfter + '.');
  else if (millis(rollover.max_age) > millis(deleteAfter) / 2) warnings.push('Rollover can take ' + rollover.max_age + ', which is long for a retention of ' + deleteAfter + '. Old documents stay until the whole index can be deleted.');
  return {definition:found.policy, rollover, deleteAfter, warnings, retention:{policy, rollover:rollover ?? null, deleteAfter:deleteAfter ?? null,
    meaning:deleteAfter && rollover?.max_age ? 'Documents are deleted between ' + deleteAfter + ' and ' + deleteAfter + ' + ' + rollover.max_age + ' after they arrive, plus the time ILM takes to check (every 10 minutes by default). Age counts from arrival, not from @timestamp.' : undefined}};
}
const matchesPattern = (pattern, name) => new RegExp('^' + pattern.split('*').map(p => p.replace(/[.+?^${}()|[\]\\]/g, '\\$&')).join('.*') + '$').test(name);
async function templatesFor(name) {
  return (await es('GET', '/_index_template')).index_templates.filter(t => [].concat(t.index_template.index_patterns).some(p => matchesPattern(p, name)))
    .sort((a, b) => (b.index_template.priority ?? 0) - (a.index_template.priority ?? 0));
}
function plainName(name) {
  resourceName(name, {wildcards:false});
  if (!/^[a-z0-9][a-z0-9._-]*$/.test(name)) throw Error('Use a lowercase name with letters, digits, ., _ and -. System and hidden names are not allowed.');
  return name;
}
const lifecycleSettings = policy => ({'index.lifecycle.name':policy, 'index.lifecycle.prefer_ilm':true});

// Creates a data stream when it is missing, and gives it its own policy without cloning a template.
async function planDataStream({name, policy}) {
  plainName(name);
  const {definition, deleteAfter, retention, warnings} = await policyFor(policy);
  let stream;
  try { stream = (await es('GET', '/_data_stream/' + name)).data_streams.find(d => d.name === name); }
  catch (err) { if (err.status !== 404) throw err; }
  let currentPolicy = null, deletedSoon = [];
  if (stream) {
    const effective = (await es('GET', '/_data_stream/' + name + '/_settings')).data_streams[0]?.effective_settings?.index?.lifecycle;
    currentPolicy = effective?.name ?? null;
    if (currentPolicy === policy && String(effective.prefer_ilm ?? true) === 'true') throw Error('Data stream ' + name + ' already uses this policy.');
    const answer = await es('PUT', '/_data_stream/' + name + '/_settings?dry_run=true', lifecycleSettings(policy));
    checkStreamAnswer(answer);
    if (deleteAfter) {
      // The write index is kept until it rolls over, so only the others can go at once.
      const ages = Object.values((await es('GET', '/' + name + '/_ilm/explain?expand_wildcards=open,hidden')).indices ?? {});
      const limit = millis(deleteAfter), writing = stream.indices.at(-1)?.index_name;
      deletedSoon = ages.filter(i => i.index !== writing && i.lifecycle_date_millis && Date.now() - i.lifecycle_date_millis >= limit).map(i => i.index);
    }
    warnings.unshift('The policy applies to every backing index that exists, not only to new ones.');
    if (deletedSoon.length) warnings.unshift(deletedSoon.length + ' existing indices are already older than ' + deleteAfter + ' and can be DELETED within minutes. See deletedSoon.');
    if (stream.indices.length === 1 || !definition.phases.hot?.actions?.rollover) warnings.push('An index deletes only after it rolls over.');
  } else {
    const taken = await es('GET', '/_resolve/index/' + name).catch(err => { if (err.status === 404) return {}; throw err; });
    if (taken.indices?.length || taken.aliases?.length) throw Error('An index or alias named ' + name + ' already exists, so the data stream cannot be created.');
    const [template] = await templatesFor(name);
    if (!template?.index_template.data_stream) throw Error('No data stream template matches ' + name + '.');
    warnings.push('The data stream is created empty. It receives nothing until a client or a reroute processor writes to it.');
    stream = {template:template.name, indices:[]};
  }
  return {args:{name, policy}, refused:[], state:digest({exists:!!stream.indices.length, currentPolicy, definition}),
    preview:{exists:!!stream.indices.length, template:stream.template, backingIndices:stream.indices.length, currentPolicy, proposedPolicy:policy, retention, deletedSoon, warnings}};
}
function checkStreamAnswer(answer) {
  const result = answer.data_streams?.[0], failed = result?.index_settings_results?.errors ?? [];
  if (!result?.applied_to_data_stream) throw Error('Elasticsearch did not accept the setting: ' + (result?.error ?? 'no result') + '.');
  if (failed.length) throw Error('The policy could not be applied to some backing indices: ' + failed.slice(0, 5).map(f => f.index + ' (' + f.error + ')').join(', ') + '.');
}
async function writeDataStream({name, policy}, {preview}) {
  if (!preview.exists) await es('PUT', '/_data_stream/' + name);
  try { checkStreamAnswer(await es('PUT', '/_data_stream/' + name + '/_settings', lifecycleSettings(policy))); }
  catch (err) { throw Error(err.message + (preview.exists ? '' : ' The data stream was created and uses the default policy of its template. Do not send data to it yet.')); }
  return {created:!preview.exists, policy, previousPolicy:preview.currentPolicy, note:preview.currentPolicy ? 'To go back, run put_data_stream with previousPolicy.' : undefined};
}

// An ordinary index never rolls over, so its old documents can only be deleted one by one. This puts a series of indices behind its alias.
const generated = ['uuid','creation_date','version','provided_name','history','history_uuid','resize','lifecycle','blocks','routing'];
async function planRolloverAlias({name, policy}) {
  plainName(name);
  const {definition, rollover, retention, warnings} = await policyFor(policy);
  if (!rollover) throw Error('ILM policy ' + policy + ' has no rollover action, which this operation needs.');
  const holders = Object.entries(await es('GET', '/_alias/' + name).catch(err => { if (err.status === 404) return {}; throw err; }));
  if (holders.length !== 1) throw Error(holders.length ? 'Alias ' + name + ' points to ' + holders.length + ' indices. Only an alias of a single index is supported.' : 'Alias ' + name + ' does not exist.');
  const [source, {aliases}] = holders[0], {is_write_index:writing, is_hidden:hidden, ...special} = aliases[name];
  if (source.startsWith('.') || Object.keys(special).length) throw Error('Alias ' + name + ' has a filter or routing, or points to a hidden index.');
  const first = name + '-000001', matching = await templatesFor(first);
  if (matching.length) throw Error('Index template ' + matching[0].name + ' already matches ' + first + '. Nothing was planned, to avoid mixing settings.');
  const {settings, mappings} = (await es('GET', '/' + source))[source];
  const template = {index_patterns:[name + '-*'], priority:500, _meta:{description:'Created by elastic-mcp put_rollover_alias'},
    template:{settings:{index:{...without(settings.index, generated), lifecycle:{name:policy, rollover_alias:name}}}, mappings}};
  warnings.unshift('Clients must write to the alias ' + name + '. Those that write to ' + source + ' by name keep using the old index, and are not covered by the policy.',
    'Updates and deletions by document ID through the alias reach only the new index.');
  warnings.push(source + ' stays in the alias for reading and is not covered by the policy. Keep its current cleanup until it is empty.');
  return {args:{name, policy}, refused:[], state:digest({source, aliases, template, definition}), internal:{source, first, template},
    preview:{alias:name, currentIndex:source, newIndex:first, newTemplate:name, retention, proposedDefinition:template, warnings}};
}
async function writeRolloverAlias({name}, {internal:{source, first, template}}) {
  const undo = [];
  try {
    await es('PUT', '/_index_template/' + name + '?create=true', template);
    undo.push('/_index_template/' + name);
    await es('PUT', '/' + first);
    undo.push('/' + first);
    // One request, so that a write never finds the alias without a write index.
    await es('POST', '/_aliases', {actions:[{add:{index:source, alias:name, is_write_index:false}}, {add:{index:first, alias:name, is_write_index:true}}]});
  } catch (err) {
    // Nothing points to them yet. After a timeout or a server error the alias may have moved, so then they stay.
    if (!(err.status < 500)) throw Error(err.message + ' Check alias ' + name + ' before trying again.');
    const left = [];
    for (const path of undo.reverse()) await es('DELETE', path).catch(() => left.push(path));
    throw Error(err.message + ' Writes still go to ' + source + '.' + (left.length ? ' Could not remove: ' + left.join(', ') + '.' : ''));
  }
  return {alias:name, writeIndex:first, readOnlyInAlias:source, note:'To go back, point the write index of the alias to ' + source + ' again.'};
}

const plans = {forcemerge:planForcemerge, delete_by_query:planDeletion, put_pipeline:planPipeline, put_ilm_policy:planPolicy, put_data_stream:planDataStream, put_rollover_alias:planRolloverAlias};
const writers = {put_data_stream:writeDataStream, put_rollover_alias:writeRolloverAlias};
export async function prepareMaintenance({operation, ...input}) {
  requireAccess(operation);
  const {args, refused, preview, state} = await plans[operation](input);
  const result = {dryRun:true, operation, connection:activeConnection(), ...preview, ...(refused.length && {refused:refused.slice(0, 100), refusedCount:refused.length})};
  if (args.indices && !args.indices.length) return {...result, ready:false, reason:refused.length ? 'No index is eligible. See refused.' : 'Nothing to do for this request.'};
  const {confirmationToken, expiresAt} = issue(operation, args, state);
  return {...result, ready:true, execute:{operation, ...args, confirmationToken}, expiresAt,
    next:'Nothing was changed. Show this preview to the user. After approval, call executeMaintenance with the execute object unchanged.'};
}

// Executions run one at a time, so that two of them cannot both pass the running-task check.
let queue = Promise.resolve();
export function executeMaintenance(input) {
  const run = queue.then(() => execute(input));
  queue = run.catch(() => {});
  return run;
}
const argumentNames = {forcemerge:['indices','onlyExpungeDeletes','maxNumSegments'], delete_by_query:['indices','query','conflicts','maxDocs','requestsPerSecond'],
  put_pipeline:['name','definition'], put_ilm_policy:['name','definition'], put_data_stream:['name','policy'], put_rollover_alias:['name','policy']};
async function execute({operation, confirmationToken, index, timeZone, connection:requested, ...input}) {
  requireAccess(operation);
  const unexpected = Object.keys(input).filter(key => !argumentNames[operation].includes(key));
  if (unexpected.length) throw Error('Unexpected arguments for ' + operation + ': ' + unexpected.join(', ') + '.');
  if (index !== undefined) throw Error('Pass indices with concrete names. Patterns are only accepted by prepareMaintenance.');
  const byIndex = ['forcemerge','delete_by_query'].includes(operation);
  const indices = byIndex ? concrete(input.indices) : undefined;
  const record = verify(confirmationToken, operation, byIndex ? {...input, indices} : input);
  // The cluster may have changed since the preview, so every check runs again.
  const plan = await plans[operation](input, indices);
  if (plan.refused.length) throw Error('Refused. ' + plan.refused.map(r => r.index + ': ' + r.reason).join('; ') + '.');
  if (byIndex && operation === 'forcemerge' && plan.args.indices.length !== indices.length) throw Error('The targets changed since the preview. Run prepareMaintenance again.');
  if (operation === 'delete_by_query' && !plan.args.indices.length) throw Error('No document matches the query any more.');
  if (plan.state !== record.state) throw Error('The definition changed since the preview. Run prepareMaintenance again.');
  if (!tokens.delete(confirmationToken)) throw Error('The confirmation token was already used.');

  const connection = activeConnection();
  if (byIndex) {
    const path = '/' + indices.join(',');
    const {task} = operation === 'forcemerge'
      ? await es('POST', path + '/_forcemerge?wait_for_completion=false&' + (input.maxNumSegments ? 'max_num_segments=' + input.maxNumSegments : 'only_expunge_deletes=true'))
      : await es('POST', path + '/_delete_by_query?wait_for_completion=false&conflicts=' + input.conflicts + (input.requestsPerSecond ? '&requests_per_second=' + input.requestsPerSecond : ''),
        {query:input.query, max_docs:input.maxDocs});
    return {operation, indices, started:true, task:{id:task, connection}, next:'Follow it with manageTask, operation status.'};
  }
  if (writers[operation]) return {operation, name:input.name, ...await writers[operation](input, plan)};
  const current = plan.preview.currentDefinition;
  const answer = operation === 'put_pipeline'
    ? await es('PUT', '/_ingest/pipeline/' + resourceName(input.name, {wildcards:false}), input.definition)
    : await es('PUT', '/_ilm/policy/' + resourceName(input.name, {wildcards:false}), {policy:input.definition});
  return {operation, name:input.name, acknowledged:answer.acknowledged, created:!current, previousDefinition:current,
    note:current ? 'Keep previousDefinition to restore the earlier definition.' : undefined};
}

export async function manageTask({operation, task}) {
  if (!['status','cancel'].includes(operation)) throw Error('Choose status or cancel.');
  const connection = activeConnection();
  if (!isObject(task) || typeof task.connection !== 'string') throw Error('Pass the task object returned by executeMaintenance, with id and connection.');
  const path = taskPath(task.id);
  if (task.connection !== connection) throw Error('This task belongs to connection "' + task.connection + '", which is no longer active.');
  if (operation === 'cancel') requireAccess('delete_by_query');
  let found;
  try { found = await es('GET', path); }
  catch (err) {
    if (err.status === 404) throw Error('The task was not found. It may have ended with a node restart, or its result was removed.');
    throw err;
  }
  if (operation === 'cancel') {
    if (found.completed) return {task, cancelled:false, reason:'The task has already finished.'};
    if (found.task.action === 'indices:admin/forcemerge') throw Error('Elasticsearch does not support cancelling a force merge.');
    if (found.task.action !== 'indices:data/write/delete/byquery' || found.task.headers?.['X-Opaque-Id'] !== clientId) throw Error('Only a delete by query started by this server can be cancelled here.');
    const answer = await es('POST', path + '/_cancel');
    const failures = [...(answer.node_failures ?? []), ...(answer.task_failures ?? [])];
    return {task, cancelled:!failures.length, note:'Documents deleted before the cancellation stay deleted. Check status until it completes.', ...(failures.length && {failures:failures.slice(0, 5)})};
  }
  const {failures, ...response} = found.response ?? {};
  return {task, completed:found.completed, ...taskSummary(found.task), id:undefined, ...(found.response && {response}),
    ...(failures?.length && {failureCount:failures.length, failures:failures.slice(0, 5)}), ...(found.error && {error:{type:found.error.type, reason:found.error.reason}})};
}
