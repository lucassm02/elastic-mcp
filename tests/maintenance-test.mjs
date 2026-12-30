import assert from 'node:assert/strict';
import {writeFileSync} from 'node:fs';
import {mockCluster, mcpServer} from './mock.mjs';

const [old, second, live] = ['.ds-traces-demo-000001','.ds-traces-demo-000002','.ds-traces-demo-000003'];
const stat = (size, count, deleted) => ({primaries:{store:{size_in_bytes:size},docs:{count,deleted}},total:{store:{size_in_bytes:size},docs:{count,deleted}}});
const initial = () => ({
  used:500, tasks:[], taskFailures:[], shardState:'STARTED', status:{},
  stats:{[old]:stat(100,20,80), [second]:stat(50,100,0), [live]:stat(80,50,50), orders:stat(60,50,50), 'orders-write':stat(10,5,5), '.internal':stat(5,1,1)},
  matches:{[old]:10, orders:5}, total:70,
  pipelines:{'demo@pipeline':{description:'old', version:1, created_date:'2026-01-01T00:00:00.000Z', processors:[{set:{field:'at',value:'2026-01-01T00:00:00Z'}}]}},
  policies:{demo:{version:4, policy:{phases:{hot:{min_age:'0ms',actions:{}},delete:{min_age:'30d',actions:{delete:{}}}}}, in_use_by:{indices:[old],data_streams:['traces-demo']}}},
  samples:[], simulate:doc => ({doc}),
  task:{node:'n1',id:7,action:'indices:data/write/delete/byquery',running_time_in_nanos:1e9,cancellable:true,headers:{'X-Opaque-Id':'elastic-mcp'}}, completed:false
});
let state = initial();
const standalone = {orders:[], 'orders-write':['orders-alias'], '.internal':[]};
const isWrite = c => c.method === 'PUT' || c.method === 'DELETE' || /_forcemerge|_delete_by_query|_cancel/.test(c.path);
const cluster = await mockCluster(call => {
  const {method, path, params, body} = call;
  for (const [pattern, status] of Object.entries(state.status)) if (path.includes(pattern)) return {status, json:{error:{type:'security_exception',reason:'denied'}}};
  const target = decodeURIComponent(path.split('/')[1]);
  const selected = names => target === '*' ? names : names.filter(n => target.split(',').includes(n) || target === 'traces-*' && n.startsWith('.ds-') || target === 'orders-alias' && n === 'orders-write');
  if (path.startsWith('/_resolve/index/')) {
    const wanted = path.slice('/_resolve/index/'.length).split(','), all = wanted.includes('*');
    const streams = all || wanted.includes('traces-*') || wanted.includes('traces-demo');
    return {indices:[...[old,second,live].filter(n => wanted.includes(n)).map(name => ({name,data_stream:'traces-demo'})), ...Object.keys(standalone).filter(n => all || wanted.includes(n)).map(name => ({name,aliases:standalone[name]}))],
      aliases:all || wanted.includes('orders-alias') ? [{name:'orders-alias',indices:['orders-write']}] : [], data_streams:streams ? [{name:'traces-demo',backing_indices:[old,second,live]}] : []};
  }
  if (path.startsWith('/_data_stream/')) return {data_streams:[{name:'traces-demo',indices:[old,second,live].map(index_name => ({index_name}))}]};
  if (path.endsWith('/_alias')) return {'orders-write':{aliases:{'orders-alias':{is_write_index:true}}}};
  if (path.endsWith('/_stats/docs,store')) return {indices:Object.fromEntries(selected(Object.keys(state.stats)).map(n => [n, state.stats[n]]))};
  if (path === '/_cat/allocation') return [{node:'n1','disk.used':String(state.used),'disk.avail':String(1000 - state.used),'disk.total':'1000'}];
  if (path.startsWith('/_cat/shards/')) return path.slice(13).split(',').map(index => ({index,shard:'0',prirep:'p',state:state.shardState,node:'n1',store:String(state.stats[index].total.store.size_in_bytes)}));
  if (path === '/_tasks') return {tasks:state.tasks, node_failures:state.taskFailures};
  if (path === '/_tasks/n1:7/_cancel') return {nodes:{}};
  if (path === '/_tasks/n1:7') return {completed:state.completed, task:state.task, ...(state.completed && {response:{deleted:10,failures:Array(9).fill({cause:'x'})}})};
  if (path.startsWith('/_tasks/')) return {status:404, json:{error:{type:'resource_not_found_exception'}}};
  if (path === '/samples/_search') return {hits:{hits:state.samples}};
  if (path.endsWith('/_search')) return {aggregations:{indices:{sum_other_doc_count:0,buckets:selected(Object.keys(state.matches)).map(key => ({key,doc_count:state.matches[key]}))}}};
  if (path.endsWith('/_count')) return {count:state.total};
  if (path.endsWith('/_forcemerge') || path.endsWith('/_delete_by_query')) return {task:'n1:7'};
  if (path === '/_ingest/pipeline/_simulate') return body.pipeline.processors.some(p => p.bogus) ? {status:400, json:{error:{type:'parse_exception',reason:'No processor type exists with name [bogus]'}}} : {docs:body.docs.map(state.simulate)};
  for (const [prefix, store] of [['/_ingest/pipeline/', state.pipelines], ['/_ilm/policy/', state.policies]]) if (path.startsWith(prefix)) {
    const name = path.slice(prefix.length);
    if (method === 'PUT') return {acknowledged:true};
    return store[name] ? {[name]:store[name]} : {status:404, json:{}};
  }
  return {status:500, json:{error:'unexpected ' + method + ' ' + path + params}};
});
const writes = () => cluster.calls.filter(isWrite);
const {prepareMaintenance:prepare, executeMaintenance:execute, manageTask} = await import('../maintenance.mjs');
const server = mcpServer({...cluster.env, ELASTICSEARCH_WRITE_ACCESS:'all'});
const reasons = plan => Object.fromEntries((plan.refused ?? []).map(r => [r.index, r.reason]));
// Runs a refusal and checks that nothing was written.
async function refuses(promise, pattern) {
  const before = writes().length;
  await assert.rejects(promise, pattern);
  assert.equal(writes().length, before);
}
const deletion = {operation:'delete_by_query', index:'*', query:{range:{'@timestamp':{lt:'2026-01-01T00:00:00Z'}}}, conflicts:'abort'};
try {
  // Off by default, independent of Kibana, and granted per operation.
  process.env.KIBANA_WRITE_ACCESS = 'all';
  for (const operation of ['forcemerge','delete_by_query','put_pipeline','put_ilm_policy']) {
    await refuses(prepare({...deletion, operation}), /ELASTICSEARCH_WRITE_ACCESS/);
    await refuses(execute({operation, indices:[old], confirmationToken:'x'}), /ELASTICSEARCH_WRITE_ACCESS/);
  }
  await refuses(manageTask({operation:'cancel', task:{id:'n1:7',connection:'default'}}), /ELASTICSEARCH_WRITE_ACCESS/);
  assert.equal(cluster.calls.length, 0);
  process.env.ELASTICSEARCH_WRITE_ACCESS = 'forcemerge, put_pipeline';
  await refuses(prepare(deletion), /Current setting: forcemerge,put_pipeline/);
  assert.equal((await prepare({operation:'forcemerge', index:old})).ready, true);
  process.env.ELASTICSEARCH_WRITE_ACCESS = 'all';
  await refuses(prepare({operation:'delete_index'}), /Choose operation/);

  // Force merge: the preview resolves the pattern and explains each exclusion.
  const plan = await prepare({operation:'forcemerge', index:'*'});
  assert.deepEqual(plan.execute.indices, [old,'orders']);
  assert.equal(plan.estimatedReclaimableBytes, 110);
  assert.match(reasons(plan)[live], /write index/);
  assert.match(reasons(plan)['orders-write'], /write index/);
  assert.match(reasons(plan)[second], /no deleted/);
  assert.match(reasons(plan)['.internal'], /system/);
  assert.equal(writes().length, 0);

  // Execution: token required, bound to every argument, single use, concrete names only.
  await refuses(execute({operation:'forcemerge', indices:[old,'orders'], onlyExpungeDeletes:true}), /requires a confirmationToken/);
  await refuses(execute({...plan.execute, indices:[old]}), /another connection, operation, target or argument/);
  await refuses(execute({...plan.execute, onlyExpungeDeletes:undefined, maxNumSegments:1}), /another connection/);
  for (const indices of [['.ds-*'],['orders,logs'],['-orders'],['_all'],[],undefined,'orders',['..']]) await refuses(execute({...plan.execute, indices}), /concrete/);
  await refuses(execute({...plan.execute, index:'*'}), /Patterns/);
  await refuses(execute({...plan.execute, query:{}}), /Unexpected arguments/);
  const started = await execute({...plan.execute, timeZone:'BRT'});
  assert.deepEqual(started.task, {id:'n1:7', connection:'default'});
  assert.equal(writes().length, 1);
  assert.equal(writes()[0].path, '/' + old + ',orders/_forcemerge');
  assert.equal(writes()[0].params.get('only_expunge_deletes'), 'true');
  assert.equal(writes()[0].params.get('wait_for_completion'), 'false');
  await refuses(execute(plan.execute), /single use/);
  const parallel = (await prepare({operation:'forcemerge', index:old, maxNumSegments:1})).execute;
  const race = await Promise.allSettled([execute(parallel), execute(parallel)]);
  assert.deepEqual(race.map(r => r.status), ['fulfilled','rejected']);
  assert.equal(writes().at(-1).params.get('max_num_segments'), '1');

  // Checks run again at execution: disk, running tasks, shard state, rollover.
  const again = async change => { state = initial(); const {execute:args} = await prepare({operation:'forcemerge', index:old}); change(); return execute(args); };
  await refuses(again(() => { state.used = 850; }), /at or above the limit of 80%/);
  await refuses(again(() => { state.stats[old] = stat(450,20,80); }), /exceed 90%/);
  await refuses(again(() => { state.shardState = 'RELOCATING'; }), /not all started/);
  await refuses(again(() => { state.taskFailures = [{}]; }), /did not report/);
  const running = (action, description) => () => { state.tasks = [{node:'n1',id:3,action,description,running_time_in_nanos:1}]; };
  await refuses(again(running('indices:admin/forcemerge','Force-merge indices [' + old + '], maxSegments[-1]')), /force merge is running/);
  await refuses(again(running('indices:data/write/delete/byquery','delete-by-query [traces-*]')), /delete by query is running/);
  await refuses(again(running('indices:data/write/update/byquery','update-by-query [traces-demo] updated with Script')), /update by query is running/);
  await refuses(again(running('indices:admin/forcemerge','Force-merge indices [' + Array(60).fill('some-other-index').join(', ') + ', ' + old + ']')), /force merge is running/);
  await refuses(again(running('indices:admin/forcemerge','Force-merge indices []')), /is running/);
  assert.ok((await again(running('indices:admin/forcemerge','Force-merge indices [other-*], maxSegments[1]'))).started);
  state = initial();
  state.used = 850;
  const full = await prepare({operation:'forcemerge', index:old});
  assert.deepEqual([full.ready, full.execute], [false, undefined]);
  state = initial();
  // The free space check adds up indices that share a node. Keeping one segment needs twice the space.
  state.stats[old] = stat(250,20,80);
  state.stats.orders = stat(200,50,50);
  assert.deepEqual((await prepare({operation:'forcemerge', index:'*'})).execute.indices, [old]);
  assert.match(reasons(await prepare({operation:'forcemerge', index:old, maxNumSegments:1}))[old], /exceed 90%/);
  state = initial();
  for (const args of [{onlyExpungeDeletes:true,maxNumSegments:1},{onlyExpungeDeletes:false},{maxNumSegments:0},{index:'../x'}]) await refuses(prepare({operation:'forcemerge', index:old, ...args}));
  process.env.FORCEMERGE_MAX_DISK_PERCENT = '99';
  await refuses(prepare({operation:'forcemerge', index:old}), /between 1 and 90/);
  delete process.env.FORCEMERGE_MAX_DISK_PERCENT;

  // Delete by query.
  for (const query of [undefined, {}, {match_all:{}}, {bool:{}}, {bool:{filter:[{match_all:{}}]}}, {bool:{should:[{match_all:{}},{term:{a:1}}]}}, {constant_score:{filter:{match_all:{}}}}, {query_string:{query:'*:*'}}]) {
    await refuses(prepare({...deletion, query}), /requires a query|matches every document/);
  }
  await refuses(prepare({...deletion, conflicts:undefined}), /Set conflicts/);
  await refuses(prepare({...deletion, query:{term:{a:'[masked]'}}}), /masked value/);
  state.total = 15;
  await refuses(prepare({...deletion, query:{exists:{field:'@timestamp'}}}), /matches all 15 documents/);
  state = initial();
  const preview = await prepare({...deletion, conflicts:'proceed', requestsPerSecond:500});
  assert.deepEqual([preview.matchingDocs, preview.execute.maxDocs, preview.execute.indices], [15, 15, [old,'orders']]);
  await refuses(execute({...preview.execute, query:{term:{a:1}}}), /another connection/);
  await refuses(execute({...preview.execute, maxDocs:9999}), /another connection/);
  await execute(preview.execute);
  assert.deepEqual(writes().at(-1).body, {query:deletion.query, max_docs:15});
  assert.deepEqual(['conflicts','requests_per_second','wait_for_completion'].map(k => writes().at(-1).params.get(k)), ['proceed','500','false']);
  assert.equal((await prepare({...deletion, maxDocs:3})).execute.maxDocs, 3);
  state.matches = {};
  assert.equal((await prepare(deletion)).ready, false);
  state = initial();

  // A token from another connection or past its expiry is refused.
  const valid = (await prepare(deletion)).execute;
  const now = Date.now;
  Date.now = () => now() + 5 * 60000 + 1;
  await refuses(execute(valid), /expired/);
  Date.now = now;
  const connections = active => writeFileSync(cluster.env.ELASTIC_MCP_CONFIG, JSON.stringify({activeConnection:active, connections:{
    a:{ELASTICSEARCH_URL:cluster.url,ELASTICSEARCH_WRITE_ACCESS:'all'}, b:{ELASTICSEARCH_URL:cluster.url,ELASTICSEARCH_WRITE_ACCESS:'all'}, k:{ELASTICSEARCH_URL:cluster.url,KIBANA_WRITE_ACCESS:'all'}}}));
  connections('a');
  const fromA = (await prepare(deletion)).execute;
  connections('b');
  await refuses(execute(fromA), /another connection/);
  await refuses(manageTask({operation:'cancel', task:{id:'n1:7',connection:'a'}}), /no longer active/);
  connections('k');
  await refuses(prepare(deletion), /KIBANA_WRITE_ACCESS does not grant it/);
  writeFileSync(cluster.env.ELASTIC_MCP_CONFIG, '{}');

  // Pipelines and policies show current against proposed, and a change in between invalidates the token.
  const definition = {description:'new', processors:[{set:{field:'at',value:'2026-01-01T00:00:00Z'}},{drop:{}}]};
  const pipeline = await prepare({operation:'put_pipeline', name:'demo@pipeline', definition});
  assert.deepEqual(pipeline.definitionChanges.map(c => [c.path, c.change]), [['description','changed'],['version','removed'],['processors.1.drop','added']]);
  assert.equal(pipeline.currentDefinition.created_date, undefined);
  assert.match(pipeline.warnings[0], /replaces the whole definition/);
  state.pipelines['demo@pipeline'].description = 'edited elsewhere';
  await refuses(execute(pipeline.execute), /definition changed since/);
  const put = await execute((await prepare({operation:'put_pipeline', name:'demo@pipeline', definition})).execute);
  assert.deepEqual([put.acknowledged, put.created, put.previousDefinition.description], [true,false,'edited elsewhere']);
  assert.deepEqual([writes().at(-1).method, writes().at(-1).path, writes().at(-1).body], ['PUT','/_ingest/pipeline/demo@pipeline',definition]);
  assert.equal((await prepare({operation:'put_pipeline', name:'brand-new', definition})).exists, false);
  for (const [args, pattern] of [[{name:'demo*',definition},/Invalid name/],[{name:'a/b',definition},/Invalid name/],[{name:'x',definition:{}},/processors/],
    [{name:'x',definition:{processors:[{bogus:{}}]}},/No processor type exists/],[{name:'x',definition:{processors:[{set:{field:'a',value:'[masked]'}}]}},/masked/]]) await refuses(prepare({operation:'put_pipeline', ...args}), pattern);

  // Samples show the effect on real documents, masked, and stay out of the execution arguments.
  const context = token => '{"user":"x","token":"' + token + '","page":1}';
  state.samples = [{_index:'samples',_id:'1',_source:{message:'m',labels:{context:context('s3cr3t-value')}}}, {_index:'samples',_id:'2',_source:{message:'m'}}, {_index:'samples',_id:'3',_source:{}}, {_index:'samples',_id:'4',_source:{}}];
  state.simulate = (doc, i) => [{doc:{...doc,_source:{message:'m',labels:{context:context('[removed]')}}}}, {doc}, null, {error:{type:'illegal_argument_exception',reason:'cannot read token=s3cr3t-value'}}][i];
  const redact = {processors:[{gsub:{field:'labels.context',pattern:'x',replacement:'y'}}]};
  const sampled = await prepare({operation:'put_pipeline', name:'redact', definition:redact, sampleIndex:'samples', sampleQuery:{exists:{field:'labels.context'}}, sampleSize:4});
  assert.deepEqual(sampled.sample.documents.map(d => d.outcome), ['changed','unchanged','dropped','failed']);
  assert.deepEqual(sampled.sample.documents[0].fieldChanges, [{path:'labels.context', change:'changed', before:context('[masked]'), after:context('[removed]')}]);
  assert.doesNotMatch(JSON.stringify(sampled), /s3cr3t/);
  assert.deepEqual(Object.keys(sampled.execute).sort(), ['confirmationToken','definition','name','operation']);
  assert.ok((await execute(sampled.execute)).acknowledged);
  state.samples = [];
  for (const [args, pattern] of [[{sampleIndex:'samples'},/No sample document/],[{sampleIndex:'samples',sampleSize:11},/between 1 and 10/],[{sampleIndex:'../x'},/ndices/],[{sampleQuery:{}},/requires sampleIndex/]]) {
    await refuses(prepare({operation:'put_pipeline', name:'redact', definition:redact, ...args}), pattern);
  }

  const shorter = {policy:{phases:{hot:{min_age:'0ms',actions:{}},delete:{min_age:'7d',actions:{delete:{}}}}}};
  const policy = await prepare({operation:'put_ilm_policy', name:'demo', definition:shorter});
  assert.ok(policy.warnings.some(w => /shorter \(30d to 7d\)/.test(w)));
  assert.deepEqual(policy.inUseBy, {indices:1, dataStreams:['traces-demo'], templates:[]});
  await execute(policy.execute);
  assert.deepEqual([writes().at(-1).path, writes().at(-1).body], ['/_ilm/policy/demo', shorter]);
  await refuses(prepare({operation:'put_ilm_policy', name:'demo', definition:state.policies.demo.policy}), /identical/);
  await refuses(prepare({operation:'put_ilm_policy', name:'demo', definition:{phases:{}}}), /requires phases/);

  // Tasks.
  const task = {id:'n1:7', connection:'default'};
  assert.equal((await manageTask({operation:'status', task})).completed, false);
  assert.equal((await manageTask({operation:'cancel', task})).cancelled, true);
  assert.equal(writes().at(-1).path, '/_tasks/n1:7/_cancel');
  state.task.headers = {};
  await refuses(manageTask({operation:'cancel', task}), /started by this server/);
  state.task.action = 'indices:admin/forcemerge';
  await refuses(manageTask({operation:'cancel', task}), /does not support cancelling/);
  state.completed = true;
  const finished = await manageTask({operation:'status', task});
  assert.deepEqual([finished.response.deleted, finished.failureCount, finished.failures.length], [10,9,5]);
  await refuses(manageTask({operation:'status', task:{id:'n1:9', connection:'default'}}), /not found/);
  await refuses(manageTask({operation:'status', task:{id:'../x', connection:'default'}}), /Invalid task/);

  // Missing privileges are named. A failed write still consumes the token.
  state = initial();
  const doomed = (await prepare({operation:'forcemerge', index:old})).execute;
  state.status = {_forcemerge:403};
  await assert.rejects(execute(doomed), /index "maintenance"/);
  await refuses(execute(doomed), /single use/);
  state = initial();

  // Through MCP: annotations, and a round trip in another display zone that keeps timestamps in arguments.
  const tools = Object.fromEntries((await server.rpc('tools/list')).tools.map(t => [t.name, t.annotations]));
  assert.deepEqual(tools.executeMaintenance, {readOnlyHint:false, destructiveHint:true, idempotentHint:false});
  assert.equal(tools.prepareMaintenance.readOnlyHint, true);
  assert.deepEqual(tools.manageTask, {readOnlyHint:false, destructiveHint:false});
  for (const args of [deletion, {operation:'put_pipeline', name:'demo@pipeline', definition}]) {
    const shown = (await server.call('prepareMaintenance', {...args, timeZone:'BRT'})).data;
    assert.ok((await server.call('executeMaintenance', {...shown.execute, timeZone:'BRT'})).data.operation);
  }
  assert.deepEqual(writes().at(-1).body, definition);
  assert.equal(cluster.calls.at(-1).req.headers['x-opaque-id'], 'elastic-mcp');
  const listed = (await server.call('listConnections')).data.connections[0];
  assert.deepEqual([listed.writeAccess, listed.elasticsearchWriteAccess], ['read','all']);
  console.log('OK: maintenance gate, dry run, tokens, refusals, definitions and tasks.');
} finally { server.close(); cluster.close(); }
