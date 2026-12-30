import assert from 'node:assert/strict';
import {spawn} from 'node:child_process';
import {appendFileSync, existsSync, readFileSync, readdirSync, statSync, writeFileSync} from 'node:fs';
import {join} from 'node:path';
import {once} from 'node:events';
import {fileURLToPath} from 'node:url';
import {mockCluster, mcpServer} from './mock.mjs';

const object = (type, id, title, extra = {}) => ({type, id, attributes:{title}, references:[], updated_at:'2026-01-01T00:00:00Z', version:'v1', ...extra});
const source = () => ({
  uuid:'uuid-a', version:'9.2.0', status:{},
  ilm:{retention:{version:3, modified_date:'x', in_use_by:{}, policy:{phases:{hot:{actions:{}}, delete:{min_age:'30d', actions:{delete:{}}}}}}, '.internal-policy':{policy:{phases:{hot:{actions:{}}}}}},
  pipeline:{'demo@custom':{created_date_millis:1, processors:[{set:{field:'a', value:'secret-in-definition'}}]}, 'Demo@custom':{processors:[]}, 'odd*na:me':{processors:[{set:{field:'n', value:'huge'}}]}, managed:{_meta:{managed:true}, processors:[]}},
  component:{settings:{template:{settings:{index:{number_of_replicas:'0'}}}, modified_date_millis:5}},
  template:{logs:{index_patterns:['demo-*'], composed_of:['settings'], priority:500}},
  legacy:{old:{order:0, index_patterns:['old-*'], settings:{}, mappings:{}, aliases:{}}},
  index:{orders:{aliases:{sales:{}}, mappings:{properties:{total:{type:'long'}}}, settings:{index:{uuid:'u', creation_date:'1', provided_name:'orders', version:{created:'9'}, number_of_shards:'1', lifecycle:{name:'retention'}}}}},
  spaces:{default:{id:'default', name:'Default', _reserved:true}, team:{id:'team', name:'Team', disabledFeatures:[]}},
  // Dashboard d1 holds a number that JavaScript cannot represent, to prove that lines are stored as sent.
  objects:{default:[object('index-pattern','v1','View'), object('dashboard','d1','Sales', {references:[{type:'index-pattern', id:'v1', name:'x'}]}), object('dashboard','m1','Installed', {managed:true}),
    {type:'action', id:'c1', attributes:{name:'Hook', isMissingSecrets:false}, references:[]}, {type:'alert', id:'r1', attributes:{name:'Errors', enabled:false, executionStatus:{lastExecutionDate:'1'}}, references:[]}],
  team:Array.from({length:45}, (_, i) => object('tag', 't' + i, 'Tag ' + i))}
});
const empty = () => ({...source(), uuid:'uuid-b', ilm:{}, pipeline:{}, component:{}, template:{}, legacy:{}, index:{}, spaces:{default:{id:'default', name:'Default'}}, objects:{default:[]}});
let clusters = {a:source(), b:empty()};
let exports = 0, failReads = 0;
const write = c => c.method === 'PUT' || c.method === 'DELETE' || c.path.includes('_import') || c.path.endsWith('/api/spaces/space') && c.method === 'POST';
const cluster = await mockCluster(({method, path, params, body}) => {
  const [, name, ...rest] = path.split('/'), state = clusters[name];
  path = '/' + rest.join('/');
  for (const [pattern, status] of Object.entries(state.status)) if (path.includes(pattern)) return {status, json:{error:{type:'security_exception', reason:'denied'}}};
  if (path === '/') return {cluster_name:'cluster-' + name, cluster_uuid:state.uuid, version:{number:state.version}};
  for (const [prefix, key] of [['/_ilm/policy','ilm'], ['/_ingest/pipeline','pipeline'], ['/_component_template','component'], ['/_index_template','template'], ['/_template','legacy']]) {
    if (!path.startsWith(prefix)) continue;
    // failReads = 3 lets one read through (the second comparison) and fails the next one (the safety backup).
    if (failReads && key === 'pipeline' && --failReads === 1) return {status:500, json:{}};
    if (method === 'PUT') { state[key][path.slice(prefix.length + 1)] = body; return {acknowledged:true}; }
    if (key === 'pipeline') return JSON.stringify(state[key]).replaceAll('"huge"', '9223372036854775807');
    const rows = Object.entries(state[key]);
    if (key === 'component') return {component_templates:rows.map(([name, component_template]) => ({name, component_template}))};
    if (key === 'template') return {index_templates:rows.map(([name, index_template]) => ({name, index_template}))};
    return state[key];
  }
  if (path.startsWith('/_resolve/index/')) return {indices:[...Object.keys(state.index).map(name => ({name})), {name:'.system'}, {name:'.ds-logs-1', data_stream:'logs'}], aliases:[], data_streams:[]};
  if (!path.startsWith('/kb/')) {
    if (method === 'PUT') { state.index[path.slice(1)] = body; return {acknowledged:true}; }
    return Object.fromEntries(path.slice(1).split(',').map(n => [n, state.index[n]]));
  }
  const inSpace = /^\/kb\/s\/([^/]+)/.exec(path)?.[1] ?? 'default', api = path.replace(/^\/kb(\/s\/[^/]+)?/, '');
  if (api === '/api/spaces/space') {
    if (method === 'POST') { state.spaces[body.id] = body; state.objects[body.id] = []; return body; }
    return Object.values(state.spaces);
  }
  const objects = state.objects[inSpace];
  const page = rows => { const n = Number(params.get('page')), size = Number(params.get('per_page')); return {total:rows.length, rows:rows.slice((n - 1) * size, n * size)}; };
  if (api === '/api/saved_objects/_find') { const {total, rows} = page(objects.filter(o => o.type === params.get('type'))); return {total, saved_objects:rows}; }
  if (api === '/api/alerting/rules/_find') { const {total, rows} = page(objects.filter(o => o.type === 'alert')); return {total, data:rows}; }
  if (api === '/api/actions/connectors') return [...objects.filter(o => o.type === 'action').map(({id}) => ({id})), {id:'builtin', is_preconfigured:true}];
  if (api === '/api/saved_objects/_export') {
    exports++;
    assert.ok(body.objects.length <= 20 && body.type === undefined, 'exports stay small');
    if (state.exportStatus) return {status:state.exportStatus, json:{message:'overloaded'}};
    const lines = body.objects.map(o => objects.find(x => x.type === o.type && x.id === o.id)).filter(o => o && o.id !== state.omit).map(o => {
      if (o.type === 'alert') o = {...o, attributes:{...o.attributes, executionStatus:{lastExecutionDate:String(exports)}}};
      return JSON.stringify(o).replace('"title":"Sales"', '"title":"Sales","big":12345678901234567890');
    });
    if (state.cut) return lines.join('\n');
    return [...lines, JSON.stringify({exportedCount:lines.length, missingReferences:[]})].join('\n');
  }
  if (api === '/api/saved_objects/_import') {
    if (state.importStatus) return {status:state.importStatus, json:{message:'overloaded'}};
    const rows = body.split(/\r?\n/).filter(l => l.startsWith('{')).map(l => JSON.parse(l)), errors = [];
    for (const row of rows) {
      const at = objects.findIndex(o => o.type === row.type && o.id === row.id);
      if (at >= 0 && params.get('overwrite') !== 'true') errors.push({type:row.type, id:row.id, error:{type:'conflict'}});
      else if (at >= 0) objects[at] = row; else objects.push(row);
    }
    return {success:!errors.length, successCount:rows.length - errors.length, errors};
  }
  return {status:500, json:{error:'unexpected ' + method + ' ' + path}};
});
const connection = (name, access) => ({ELASTICSEARCH_URL:cluster.url + '/' + name, ELASTICSEARCH_API_KEY:'mock-secret-key', KIBANA_URL:cluster.url + '/' + name + '/kb', KIBANA_API_KEY:'mock-secret-key', ...access});
const all = {ELASTICSEARCH_WRITE_ACCESS:'restore', KIBANA_WRITE_ACCESS:'all'};
const configure = (a, b) => writeFileSync(cluster.env.ELASTIC_MCP_CONFIG, JSON.stringify({activeConnection:'a', connections:{a:connection('a', a), b:connection('b', b)}}));
configure({}, {});
const writes = () => cluster.calls.filter(write);
const {createBackup, listBackups, verifyBackup, planRestore, applyRestore, summarizePlan} = await import('../backup.mjs');
const {withConnection} = await import('../config.mjs');
const on = (name, fn) => withConnection(name, fn);
const find = (plan, section, name) => plan.items.find(i => i.section === section && i.name === name);
async function cli(args, input = '') {
  const child = spawn(process.execPath, [fileURLToPath(new URL('../setup.mjs', import.meta.url)), ...args], {env:cluster.env, cwd:cluster.home});
  let output = '';
  child.stdout.on('data', d => output += d); child.stderr.on('data', d => output += d);
  child.stdin.end(input);
  const [status] = await once(child, 'close');
  return {status, output};
}
try {
  // Backup: one file per definition, exact Kibana lines, and nothing written to the cluster.
  const backup = await createBackup();
  assert.equal(backup.complete, true, JSON.stringify(backup.problems));
  assert.deepEqual(backup.counts, {ilm_policies:2, ingest_pipelines:4, component_templates:1, index_templates:1, legacy_templates:1, indices:1, spaces:2, kibana:49});
  assert.equal(writes().length, 0);
  const pipelines = readdirSync(join(backup.path, 'ingest_pipelines'));
  assert.equal(new Set(pipelines.map(n => n.toLowerCase())).size, 4);
  assert.ok(pipelines.every(n => !/[*:<>"|?\\]/.test(n)));
  assert.deepEqual(JSON.parse(readFileSync(join(backup.path, 'indices/orders.json'), 'utf8')).definition.settings, {index:{number_of_shards:'1', lifecycle:{name:'retention'}}});
  assert.ok(pipelines.some(n => readFileSync(join(backup.path, 'ingest_pipelines', n), 'utf8').includes(': 9223372036854775807')));
  const kibanaFile = readFileSync(join(backup.path, 'kibana/default.ndjson'), 'utf8');
  assert.ok(kibanaFile.includes('12345678901234567890') && !kibanaFile.includes('Installed') && !kibanaFile.includes('exportedCount'));
  assert.ok(!readFileSync(join(backup.path, 'manifest.json'), 'utf8').includes('mock-secret-key'));
  if (process.platform !== 'win32') {
    assert.equal(statSync(backup.path).mode & 0o777, 0o700);
    assert.equal(statSync(join(backup.path, 'manifest.json')).mode & 0o777, 0o600);
  }
  assert.deepEqual(verifyBackup(backup.path).damaged, []);
  assert.equal(listBackups().backups[0].id, backup.id);

  // The same cluster shows no difference, even though rule status changes between exports.
  const same = await planRestore(backup.path, {only:['ilm_policies','ingest_pipelines','component_templates','index_templates','legacy_templates','indices','spaces','kibana']});
  assert.equal(same.sameCluster, true);
  assert.deepEqual(same.items.filter(i => i.status !== 'unchanged').map(i => i.name), []);

  // Another cluster: managed definitions and indices are left out by default.
  const plan = await on('b', () => planRestore(backup.path));
  assert.equal(plan.sameCluster, false);
  assert.equal(find(plan, 'ingest_pipelines', 'managed').status, 'kept');
  assert.equal(find(plan, 'ilm_policies', '.internal-policy').status, 'kept');
  assert.ok(!plan.items.some(i => i.section === 'indices'));
  assert.ok(plan.warnings.some(w => /no secrets/.test(w)) && plan.warnings.some(w => /start disabled/.test(w)));
  assert.ok(!JSON.stringify(summarizePlan(plan)).includes('secret-in-definition'));
  // Each permission is required, and only for what it covers.
  await assert.rejects(on('b', () => applyRestore(backup.path, {}, plan)), /ELASTICSEARCH_WRITE_ACCESS=restore/);
  configure({}, {ELASTICSEARCH_WRITE_ACCESS:'restore'});
  await assert.rejects(on('b', () => applyRestore(backup.path, {}, plan)), /KIBANA_WRITE_ACCESS=all/);
  assert.equal(writes().length, 0);
  configure(all, all);
  await assert.rejects(on('a', () => applyRestore(backup.path, {}, plan)), /target cluster changed/);
  assert.equal(writes().length, 0);
  const restored = await on('b', () => applyRestore(backup.path, {}, plan));
  assert.deepEqual(restored.failed, []);
  assert.equal(restored.previousConfiguration, undefined);
  const paths = writes().map(c => c.path);
  const at = part => paths.findIndex(p => p.includes(part));
  assert.ok(at('_ilm') < at('_ingest') && at('_ingest') < at('_component') && at('_component') < at('_index_template') && at('_index_template') < at('api/spaces') && at('api/spaces') < at('_import'));
  assert.ok(writes().some(c => typeof c.body === 'string' && c.body.includes('12345678901234567890')));
  assert.ok(writes().some(c => c.path.endsWith('odd*na:me') && c.text.includes('"value":9223372036854775807')));
  assert.deepEqual(clusters.b.ilm.retention, {policy:source().ilm.retention.policy});
  assert.equal(clusters.b.objects.team.length, 45);
  assert.ok(!('managed' in clusters.b.pipeline) && !clusters.b.index.orders);
  const types = clusters.b.objects.default.map(o => o.type);
  assert.deepEqual(types, ['index-pattern','dashboard','action','alert']);
  // Index creation is opt-in and drops the lifecycle policy.
  const onlyIndices = {only:['indices']};
  await on('b', async () => applyRestore(backup.path, onlyIndices, await planRestore(backup.path, onlyIndices)));
  assert.deepEqual(clusters.b.index.orders.settings, {index:{number_of_shards:'1', lifecycle:{name:null}}});

  // Differences are kept unless overwrite is set. Connectors, spaces and indices are never replaced.
  clusters.a.pipeline['demo@custom'].processors[0].set.value = 'edited';
  clusters.a.objects.default.find(o => o.id === 'd1').attributes.title = 'Edited';
  clusters.a.objects.default.find(o => o.id === 'c1').attributes.name = 'Edited';
  clusters.a.spaces.team.name = 'Edited';
  clusters.a.index.orders.mappings.properties.extra = {type:'long'};
  const everything = {only:[...onlyIndices.only, 'ingest_pipelines', 'spaces', 'kibana'], overwrite:true};
  const kept = await planRestore(backup.path, {...everything, overwrite:false});
  assert.equal(find(kept, 'ingest_pipelines', 'demo@custom').status, 'kept');
  const over = await planRestore(backup.path, everything);
  assert.deepEqual(over.items.filter(i => i.status === 'overwrite').map(i => i.name).sort(), ['dashboard/d1','demo@custom']);
  assert.match(find(over, 'kibana', 'action/c1').reason, /secrets/);
  assert.deepEqual(find(over, 'ingest_pipelines', 'demo@custom').changedPaths, ['processors.0.set.value']);
  // Something edited after the plan is left alone, and the current state is saved before anything is overwritten.
  clusters.a.objects.default.find(o => o.id === 'd1').attributes.title = 'Edited again';
  const result = await applyRestore(backup.path, everything, over);
  assert.deepEqual(result.applied.map(i => i.name), ['demo@custom']);
  assert.match(result.failed[0].error, /changed since the plan/);
  assert.equal(clusters.a.pipeline['demo@custom'].processors[0].set.value, 'secret-in-definition');
  const previous = readFileSync(join(result.previousConfiguration, 'ingest_pipelines', 'demo%40custom.json'), 'utf8');
  assert.match(previous, /edited/);
  assert.equal(existsSync(join(result.previousConfiguration, 'kibana')), false);

  // If the current state cannot be saved, nothing is overwritten.
  clusters.a = source();
  clusters.a.pipeline['demo@custom'].processors = [];
  const pipelinesOnly = {only:['ingest_pipelines'], overwrite:true, name:'demo@custom'};
  const blocked = await planRestore(backup.path, pipelinesOnly);
  assert.deepEqual(blocked.items.map(i => i.name).sort(), ['Demo@custom','demo@custom']);
  const before = writes().length;
  failReads = 3;
  await assert.rejects(applyRestore(backup.path, pipelinesOnly, blocked), /could not be saved first/);
  failReads = 0;
  assert.equal(writes().length, before);

  // Failures: a refused section, an overloaded Kibana, a cut export and an omitted object all mark the backup incomplete.
  const elsewhere = join(cluster.home, 'elsewhere');
  let n = 0;
  const failing = async (change, section, pattern) => {
    clusters.a = Object.assign(source(), change);
    const before = exports;
    const broken = await createBackup({directory:join(elsewhere, String(n++))});
    assert.equal(broken.complete, false);
    assert.equal(broken.problems[0].section, section);
    assert.match(broken.problems[0].error, pattern);
    return {broken, exports:exports - before};
  };
  const refused = await failing({status:{'/_ilm':403}}, 'ilm_policies', /read_ilm/);
  assert.equal(refused.broken.counts.kibana, 49);
  assert.ok((await planRestore(refused.broken.path)).warnings.some(w => /incomplete/.test(w)));
  assert.equal((await failing({exportStatus:502}, 'kibana', /502/)).exports, 1);
  await failing({cut:true}, 'kibana', /ended early/);
  await failing({omit:'d1'}, 'kibana', /left out 1/);
  clusters.a = source();
  // An import stops at the first sign of overload.
  clusters.b = Object.assign(empty(), {importStatus:503});
  const kibanaOnly = {only:['spaces','kibana']};
  const start = writes().length;
  const overloaded = await on('b', async () => applyRestore(backup.path, kibanaOnly, await planRestore(backup.path, kibanaOnly)));
  assert.equal(overloaded.failed.length, 49);
  assert.equal(writes().slice(start).filter(c => c.path.includes('_import')).length, 1);

  // An older cluster, a damaged file and a manifest that points outside are refused.
  clusters.b = Object.assign(empty(), {version:'9.1.4'});
  await assert.rejects(on('b', () => planRestore(backup.path)), /same version or a later one/);
  clusters.b = empty();
  const damaged = await createBackup({directory:join(elsewhere, 'damaged')});
  appendFileSync(join(damaged.path, 'spaces/team.json'), ' ');
  assert.deepEqual(verifyBackup(damaged.path).damaged, [{file:'spaces/team.json', problem:'changed'}]);
  await assert.rejects(planRestore(damaged.path), /damaged/);
  const manifest = JSON.parse(readFileSync(join(damaged.path, 'manifest.json'), 'utf8'));
  writeFileSync(join(damaged.path, 'manifest.json'), JSON.stringify({...manifest, files:{'spaces/../../../config.json':{sha256:'x'}}}));
  assert.throws(() => verifyBackup(damaged.path), /outside the backup/);

  // Terminal: nothing is written without the typed connection name, or with a mistyped option.
  const quiet = writes().length;
  const preview = await cli(['restore', backup.id, '--connection', 'b', '--dry-run']);
  assert.equal(preview.status, 0, preview.output);
  assert.match(preview.output, /ANOTHER cluster[\s\S]*Dry run/);
  assert.equal((await cli(['restore', backup.id, '--connection', 'b', '--dryrun'], 'b\n')).status, 1);
  const declined = await cli(['restore', backup.id, '--connection', 'b'], 'yes\n');
  assert.match(declined.output, /Not confirmed/);
  assert.equal((await cli(['restore', backup.id, '--connection', 'b'])).status, 1);
  assert.equal(writes().length, quiet);
  const accepted = await cli(['restore', backup.id, '--connection', 'b', '--only', 'ingest_pipelines', '--name', 'demo@custom'], 'b\n');
  assert.equal(accepted.status, 0, accepted.output);
  assert.match(accepted.output, /2 written, 0 failed/);
  assert.equal(writes().length, quiet + 2);
  const saved = await cli(['backup', '--connection', 'b', '--only', 'ingest_pipelines', '--out', join(elsewhere, 'cli')]);
  assert.equal(saved.status, 0, saved.output);
  assert.match(saved.output, /ingest_pipelines: 2/);
  assert.match((await cli(['backups'])).output, new RegExp(backup.id));
  assert.equal((await cli(['verify', backup.id])).status, 0);
  assert.equal((await cli(['verify', damaged.path])).status, 1);

  // MCP: compares and verifies, accepts no path, and cannot write to the cluster.
  const server = mcpServer(cluster.env);
  try {
    const compared = (await server.call('configBackup', {operation:'compare', backup:backup.id})).data;
    assert.match(compared.next, /elastic-mcp restore/);
    assert.equal(compared.items, undefined);
    assert.equal((await server.call('configBackup', {operation:'verify', backup:backup.id})).data.intact, true);
    assert.ok((await server.call('configBackup', {operation:'list'})).data.backups.length);
    assert.equal((await server.raw('configBackup', {operation:'verify', backup:'../elsewhere'})).isError, true);
    assert.equal((await server.raw('configBackup', {operation:'restore', backup:backup.id})).isError, true);
  } finally { server.close(); }
  assert.equal(writes().length, quiet + 2);
  console.log('Backup tests passed.');
} finally { cluster.close(); }
