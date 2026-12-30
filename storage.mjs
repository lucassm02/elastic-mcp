import {createHash, randomUUID} from 'node:crypto';
import {homedir} from 'node:os';
import {join} from 'node:path';
import {mkdirSync, readFileSync, writeFileSync, renameSync, rmSync} from 'node:fs';
import {es, indexPath, search, setting, activeConnection} from './elastic.mjs';
import {allocation, percent} from './diagnostics.mjs';

// Expands a pattern to concrete open indices, including hidden backing indices of data streams.
export async function resolveTargets(index) {
  const found = await es('GET', '/_resolve/index/' + indexPath(index) + '?expand_wildcards=open,hidden');
  const targets = new Map();
  const target = name => {
    if (!targets.has(name)) targets.set(name, {index:name, dataStream:null, aliases:[]});
    return targets.get(name);
  };
  for (const item of found.indices ?? []) Object.assign(target(item.name), {dataStream:item.data_stream ?? null, aliases:[].concat(item.aliases ?? [])});
  for (const alias of found.aliases ?? []) for (const name of [].concat(alias.indices)) target(name).aliases.push(alias.name);
  for (const stream of found.data_streams ?? []) {
    const backing = [].concat(stream.backing_indices);
    for (const name of backing) target(name).dataStream = stream.name;
    if (backing.length) target(backing.at(-1)).writeIndex = true;
  }
  return targets;
}
export async function indexSizes(index) {
  const stats = await es('GET', '/' + indexPath(index) + '/_stats/docs,store?expand_wildcards=open,hidden');
  return Object.entries(stats.indices ?? {}).map(([name, {primaries = {}, total = {}}]) => measured({index:name,
    sizeBytes:total.store?.size_in_bytes ?? 0, primarySizeBytes:primaries.store?.size_in_bytes ?? 0,
    liveDocs:primaries.docs?.count ?? 0, deletedDocs:primaries.docs?.deleted ?? 0}));
}
function measured(row) {
  const docs = row.liveDocs + row.deletedDocs;
  return {...row, deletedPercent:percent(row.deletedDocs, docs), estimatedDeadBytes:docs ? Math.round(row.sizeBytes * row.deletedDocs / docs) : 0};
}
const sums = ['sizeBytes','primarySizeBytes','liveDocs','deletedDocs'];
function total(rows) {
  const result = Object.fromEntries(sums.map(key => [key, rows.reduce((n, row) => n + row[key], 0)]));
  // Dead space is added per index, because a single overall ratio would misplace it.
  return {indices:rows.length, ...measured(result), estimatedDeadBytes:rows.reduce((n, row) => n + row.estimatedDeadBytes, 0)};
}

const sortKeys = {size:'sizeBytes', dead:'estimatedDeadBytes', deletedPercent:'deletedPercent', deleted:'deletedDocs', docs:'liveDocs'};
const standalone = '(standalone indices)';

// All functions precede the statements, as Painless requires. One pass over _source fills every table.
const helpers = `
long size(def v) {
  if (v == null) return 4;
  if (v instanceof Map) { long n = 2; for (def e : ((Map) v).entrySet()) { n += e.getKey().toString().length() + 4 + size(e.getValue()); } return n; }
  if (v instanceof List) { long n = 2; for (def x : (List) v) { n += 1 + size(x); } return n; }
  return v.toString().length() + (v instanceof String ? 2 : 0);
}
void add(Map m, String key, long docs, long n) {
  def slot = m.get(key);
  if (slot == null) {
    if (m.size() >= 3000 && !key.equals('(other)')) { add(m, '(other)', docs, n); return; }
    m.put(key, [docs, n]);
  } else { slot[0] = (long) slot[0] + docs; slot[1] = (long) slot[1] + n; }
}
String pick(Map s, String path) {
  def v = s.get(path);
  if (v == null) {
    v = s;
    for (String part : path.splitOnToken('.')) { if (v instanceof Map) { v = ((Map) v).get(part); } else { v = null; } }
  }
  return v == null ? '(none)' : v.toString();
}
void walk(Map fields, Map labels, String prefix, Map node, int depth) {
  for (def e : node.entrySet()) {
    String path = prefix + e.getKey().toString();
    def v = e.getValue();
    if (v instanceof Map && depth < 8) { walk(fields, labels, path + '.', (Map) v, depth + 1); }
    else {
      long n = e.getKey().toString().length() + 4 + size(v);
      add(fields, path, 1L, n);
      if (path.startsWith('labels.') || path.startsWith('numeric_labels.')) { add(labels, path, 1L, n); }
    }
  }
}
Map top(Map m, int limit) {
  List keys = new ArrayList(m.keySet());
  keys.sort((a, b) -> Long.compare((long) m.get(b)[1], (long) m.get(a)[1]));
  Map kept = new HashMap();
  for (int i = 0; i < keys.size(); i++) {
    def slot = m.get(keys.get(i));
    add(kept, i < limit ? keys.get(i).toString() : '(smaller keys)', (long) slot[0], (long) slot[1]);
  }
  return kept;
}
`;
// Rows that merge several keys add up occurrences, so they have no document count.
const grouped = new Set(['(smaller keys)','(other)']);
const tables = ['services','spans','fields','labels'];
const weigh = limit => ({scripted_metric:{
  params:{limit},
  init_script:'state.docs = 0L; state.chars = 0L; ' + tables.map(t => 'state.' + t + ' = new HashMap();').join(' '),
  map_script:helpers + `
Map source = params['_source'];
long n = size(source);
state.docs += 1L;
state.chars += n;
add(state.services, pick(source, 'service.name'), 1L, n);
String event = pick(source, 'processor.event');
add(state.spans, event.equals('span') ? 'span / ' + pick(source, 'span.type') + ' / ' + pick(source, 'span.subtype') : event, 1L, n);
walk(state.fields, state.labels, '', source, 0);`,
  combine_script:'return state;',
  reduce_script:helpers + `
Map all = new HashMap();
long docs = 0; long chars = 0;
for (String table : ['${tables.join("','")}']) { all.put(table, new HashMap()); }
for (def s : states) {
  if (s == null) continue;
  docs += (long) s.docs; chars += (long) s.chars;
  for (def table : all.keySet()) { for (def e : ((Map) s.get(table)).entrySet()) { add(all.get(table), e.getKey().toString(), (long) e.getValue()[0], (long) e.getValue()[1]); } }
}
for (def table : new ArrayList(all.keySet())) { all.put(table, top(all.get(table), (int) params.limit)); }
all.put('docs', docs); all.put('chars', chars);
return all;`
}});

async function sampleSource(index, {since, until, query, sampleDocuments = 2000}, limit) {
  if (!Number.isInteger(sampleDocuments) || sampleDocuments < 100 || sampleDocuments > 50000) throw Error('sampleDocuments must be between 100 and 50000.');
  const filter = [];
  if (since || until) filter.push({range:{'@timestamp':{...(since && {gte:since}), ...(until && {lt:until})}}});
  if (query) filter.push(query);
  const scope = {bool:{filter}};
  const {count} = await es('POST', '/' + indexPath(index) + '/_count', {query:scope});
  // Elasticsearch accepts a probability below 0.5, or exactly 1.
  const wanted = count ? sampleDocuments / count : 1;
  const probability = wanted >= 0.5 ? 1 : wanted;
  const response = await search({index, body:{size:0, track_total_hits:false, query:scope,
    aggs:{sample:{random_sampler:{probability}, aggs:{weight:weigh(limit)}}}}});
  if (response.timed_out) throw Error('The sample timed out. Reduce sampleDocuments or narrow since and until.');
  const value = response.aggregations?.sample?.weight?.value ?? {docs:0, chars:0};
  const rows = table => Object.entries(value[table] ?? {}).map(([key, [documents, characters]]) => ({key, documents:grouped.has(key) ? null : documents, characters, percent:percent(characters, value.chars)}))
    .sort((a, b) => b.characters - a.characters);
  return {sample:{documents:value.docs, matchingDocuments:count, probability},
    averageSourceCharacters:value.docs ? Math.round(value.chars / value.docs) : null,
    byService:rows('services'), byEvent:rows('spans'), byField:rows('fields'), byLabel:rows('labels'),
    note:'Estimated from a random sample. Lengths are characters of _source before compression, not disk usage, and exclude doc values and the inverted index. percent is the share of sampled characters.'};
}

// Measurements hold totals only. The address is hashed so that a renamed or moved connection never mixes clusters.
function historyFile() {
  const cluster = createHash('sha256').update(new URL(setting('ELASTICSEARCH_URL')).href).digest('hex').slice(0, 12);
  const directory = join(homedir(), '.elastic-mcp-storage');
  return {directory, file:join(directory, activeConnection() + '-' + cluster + '.json')};
}
function readHistory() {
  const {file} = historyFile();
  try {
    const parsed = JSON.parse(readFileSync(file, 'utf8'));
    if (!Array.isArray(parsed.measurements)) throw Error('invalid content');
    return parsed.measurements;
  } catch (err) {
    if (err.code === 'ENOENT') return [];
    throw Error('Could not read the storage history ' + file + '. Move it away to start a new one.');
  }
}
function saveMeasurement(history, measurement) {
  const {directory, file} = historyFile();
  mkdirSync(directory, {recursive:true, mode:0o700});
  const tmp = file + '.' + randomUUID();
  try {
    writeFileSync(tmp, JSON.stringify({measurements:[...history, measurement].slice(-400)}) + '\n', {mode:0o600, flag:'wx'});
    renameSync(tmp, file);
  } finally { rmSync(tmp, {force:true}); }
  return file;
}
function chooseEarlier(history, choice) {
  if (choice === 'previous') return history.at(-1);
  if (choice === 'oldest') return history[0];
  const at = Date.parse(choice);
  if (!Number.isFinite(at)) throw Error('compareWith must be previous, oldest, or an ISO 8601 timestamp.');
  return history.findLast(m => Date.parse(m.at) <= at);
}
const deltas = (now = {}, before = {}) => Object.fromEntries(['sizeBytes','liveDocs','deletedDocs','estimatedDeadBytes'].map(key => [key, (now[key] ?? 0) - (before[key] ?? 0)]));
function comparison(now, before, limit) {
  const names = new Set([...Object.keys(now.dataStreams), ...Object.keys(before.dataStreams)]);
  const rows = [...names].map(name => ({name, change:!before.dataStreams[name] ? 'new' : !now.dataStreams[name] ? 'absent' : 'present', ...deltas(now.dataStreams[name], before.dataStreams[name])}));
  return {since:before.at, days:Math.round((Date.parse(now.at) - Date.parse(before.at)) / 864000) / 100, totals:deltas(now.totals, before.totals),
    diskUsedBytes:now.disk && before.disk ? now.disk.usedBytes - before.disk.usedBytes : null,
    dataStreams:rows.sort((a, b) => Math.abs(b.sizeBytes) - Math.abs(a.sizeBytes)).slice(0, limit)};
}
const day = 86400000;
export function forecast(measurements) {
  const current = measurements.at(-1)?.disk;
  if (!current) return {available:false, reason:'Disk usage could not be read.'};
  // A resized disk starts a new series.
  const points = measurements.filter(m => m.disk?.totalBytes === current.totalBytes).map(m => ({x:Date.parse(m.at) / day, y:m.disk.usedBytes}));
  const span = points.at(-1).x - points[0].x;
  if (points.length < 3 || span < 1) return {available:false, reason:'Needs at least 3 measurements spanning 1 day. Available: ' + points.length + '. Call again with save: true to add one.'};
  const mean = key => points.reduce((n, p) => n + p[key], 0) / points.length;
  const mx = mean('x'), my = mean('y');
  const slope = points.reduce((n, p) => n + (p.x - mx) * (p.y - my), 0) / points.reduce((n, p) => n + (p.x - mx) ** 2, 0);
  const days = share => slope > 0 ? Math.max(0, Math.round((current.totalBytes * share - current.usedBytes) / slope * 10) / 10) : null;
  return {available:true, estimated:true, measurements:points.length, spanDays:Math.round(span * 10) / 10, growthBytesPerDay:Math.round(slope),
    daysUntil90Percent:days(0.9), daysUntilFull:days(1),
    note:slope > 0 ? 'Linear trend over the saved measurements. Retention, merges and traffic changes will shift it.' : 'Disk use is not growing over the saved measurements.'};
}

export async function analyzeStorage({index = '*', sort = 'size', limit = 20, breakdown = false, save = false, compareWith, ...sampling} = {}) {
  if (!Object.hasOwn(sortKeys, sort)) throw Error('Choose sort from: ' + Object.keys(sortKeys).join(', '));
  if (!Number.isInteger(limit) || limit < 1 || limit > 500) throw Error('limit must be between 1 and 500.');
  indexPath(index);
  const [targets, sizes, diskResult] = await Promise.all([resolveTargets(index), indexSizes(index),
    allocation().then(value => ({value:value.totals}), err => ({error:err.message}))]);
  const rows = sizes.map(row => ({...row, dataStream:targets.get(row.index)?.dataStream ?? null, ...(targets.get(row.index)?.writeIndex && {writeIndex:true})}));
  const groups = new Map();
  for (const row of rows) {
    const key = row.dataStream ?? standalone;
    if (!groups.has(key)) groups.set(key, []);
    groups.get(key).push(row);
  }
  const order = (a, b) => (b[sortKeys[sort]] ?? -1) - (a[sortKeys[sort]] ?? -1);
  const streams = [...groups].map(([name, items]) => ({name, ...total(items)})).sort(order);
  const page = items => ({total:items.length, truncated:items.length > limit, rows:items.slice(0, limit)});
  const now = {at:new Date().toISOString(), index, totals:total(rows), disk:diskResult.value ?? null,
    dataStreams:Object.fromEntries(streams.map(({name, ...values}) => [name, values]))};
  const result = {measuredAt:now.at, index, sort, totals:now.totals, disk:diskResult.value ?? {error:diskResult.error}, dataStreams:page(streams), indices:page(rows.sort(order)),
    basis:{
      exact:'sizeBytes (all copies), primarySizeBytes, liveDocs and deletedDocs (primary shards) come from index statistics. Nested objects count as documents.',
      estimated:'estimatedDeadBytes = sizeBytes x deletedDocs / (liveDocs + deletedDocs). It assumes documents of similar size.',
      deletedDocs:'Includes earlier versions of updated documents as well as deletions. Space returns when segments are merged.'
    }};
  if (breakdown) result.sourceBreakdown = await sampleSource(index, sampling, limit);
  let history = [];
  try { history = readHistory(); }
  catch (err) { if (save || compareWith !== undefined) throw err; }
  if (compareWith !== undefined) {
    const before = chooseEarlier(history.filter(m => m.index === index), compareWith);
    result.comparison = before ? comparison(now, before, limit) : {available:false, reason:'No saved measurement for index "' + index + '" matches. Use save: true to record one.'};
  }
  if (save || compareWith !== undefined || history.length) result.forecast = forecast([...history, now]);
  if (save) result.savedTo = saveMeasurement(history, now);
  return result;
}
