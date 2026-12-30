import assert from 'node:assert/strict';
import {mockCluster, mcpServer} from './mock.mjs';

let override;
const policy = {version:3, modified_date:'2026-11-01T00:00:00.000Z', policy:{phases:{hot:{min_age:'0ms',actions:{rollover:{max_age:'1d'}}},delete:{min_age:'10d',actions:{delete:{}}}}},
  in_use_by:{indices:['a','b'],data_streams:['traces-demo'],composable_templates:[]}};
const routes = {
  '/_cat/indices/*':() => [
    {index:'small',health:'green',status:'open',pri:'1',rep:'1','docs.count':'5','docs.deleted':'0','store.size':'999','pri.store.size':'500'},
    {index:'closed',health:'green',status:'close',pri:'1',rep:'1','docs.count':null,'docs.deleted':null,'store.size':null,'pri.store.size':null},
    {index:'big',health:'green',status:'open',pri:'1',rep:'1','docs.count':'10','docs.deleted':'7','store.size':'5368709121','pri.store.size':'2684354560'}],
  '/_cat/allocation':() => [
    {node:'node-1','node.role':'h',shards:'4','disk.indices':'50','disk.used':'60','disk.avail':'40','disk.total':'100','disk.percent':'60'},
    {node:'UNASSIGNED',shards:'2','disk.used':null}],
  '/_ilm/policy':() => ({'logs-demo':policy, 'other':{...policy,policy:{phases:{}},in_use_by:{}}}),
  '/_ilm/policy/logs-demo':() => ({'logs-demo':policy}),
  '/logs-demo/_ilm/explain':() => ({indices:{x:{index:'x',managed:true,policy:'logs-demo',phase:'hot',step:'ERROR',failed_step:'check-rollover-ready',
    step_info:{type:'illegal_argument_exception',reason:'alias missing',stack_trace:'long trace'}}}}),
  '/_tasks':() => ({tasks:[
    {node:'n1',id:1,action:'indices:data/read/search',description:'short',start_time_in_millis:1,running_time_in_nanos:1e9,cancellable:true},
    {node:'n1',id:2,action:'indices:admin/forcemerge',description:'Force-merge indices [x]'.padEnd(900,'.'),start_time_in_millis:1,running_time_in_nanos:9e9,cancellable:false}]}),
  '/_tasks/n1:2':() => ({completed:true,task:{node:'n1',id:2,action:'indices:admin/forcemerge',start_time_in_millis:1,running_time_in_nanos:9e9},response:{_shards:{failed:0}}}),
  '/x/_segments':() => ({indices:{x:{shards:{0:[
    {routing:{primary:true},segments:{_0:{num_docs:25,deleted_docs:75,size_in_bytes:1000},_1:{num_docs:10,deleted_docs:0,size_in_bytes:10}}},
    {routing:{primary:false},segments:{_0:{num_docs:25,deleted_docs:75,size_in_bytes:1000}}}]}}}}),
  '/*/_stats/docs,store,indexing,search,merge,segments':() => ({_all:{total:{docs:{count:3,deleted:1}}},indices:{x:{primaries:{docs:{count:3,deleted:1},store:{size_in_bytes:9}},total:{store:{size_in_bytes:18},merges:{current:1}}}}}),
  '/_nodes/stats/os,jvm,fs,process':() => ({nodes:{id1:{name:'node-1',roles:['data_hot'],os:{cpu:{percent:12}},jvm:{uptime_in_millis:5000,mem:{heap_used_percent:40}},
    fs:{total:{total_in_bytes:200,available_in_bytes:50},io_stats:{total:{operations:7}}}}}}),
  '/_slm/policy':() => ({daily:{policy:{schedule:'0 0 1 * * ?',repository:'repo'},last_success:{snapshot_name:'s1',time:1764547200000}}}),
  '/_snapshot/*/_all':() => ({total:9,snapshots:[{snapshot:'s1',repository:'repo',state:'SUCCESS',failures:[],duration_in_millis:5}]}),
  '/_ingest/pipeline':() => ({'demo@pipeline':{description:'d',processors:[{set:{field:'a',value:'b'}},{drop:{}}]}}),
  '/_ingest/pipeline/demo@pipeline':() => ({'demo@pipeline':{processors:[{set:{field:'a',value:'b'}}]}}),
  '/_data_stream/traces-*':() => ({data_streams:[{name:'traces-demo',ilm_policy:'logs-demo',generation:2,indices:[{index_name:'.ds-1'},{index_name:'.ds-2'}]}]})
};
const cluster = await mockCluster(call => override ?? (routes[call.path] ? routes[call.path]() : {status:404, json:{error:'no handler for ' + call.path, status:404}}));
const {inspect, search} = await import('../elastic.mjs');
const server = mcpServer(cluster.env);
const fails = async (json, status = 400) => {
  override = {status, json};
  try { await search({index:'x', body:{}}); assert.fail('expected an error'); } catch (err) { return err; } finally { override = undefined; }
};
try {
  const listed = await inspect({resource:'indices'});
  assert.deepEqual(listed.indices.map(x => x.index), ['big','small','closed']);
  assert.equal(listed.indices[0]['store.size'], 5368709121);
  assert.equal(cluster.calls.at(-1).params.get('bytes'), 'b');
  const chosen = await inspect({resource:'indices', columns:['index'], sort:'docs.deleted:asc', limit:1});
  assert.deepEqual(chosen.indices, [{index:'small'}]);
  assert.deepEqual([chosen.total, chosen.truncated], [3, true]);
  await assert.rejects(inspect({resource:'indices', columns:['index&x']}), /Choose columns/);
  await assert.rejects(inspect({resource:'indices', sort:'index:up'}), /column:asc/);

  const disk = await inspect({resource:'allocation'});
  assert.deepEqual(disk.totals, {usedBytes:60, availableBytes:40, totalBytes:100, usedPercent:60});
  assert.equal(disk.unassignedShards, 2);

  const policies = await inspect({resource:'ilm_policy', name:'logs-*'});
  assert.deepEqual(policies.policies.map(p => [p.name, p.deleteAfter, p.inUseBy.indices.count]), [['logs-demo','10d',2]]);
  assert.equal((await inspect({resource:'ilm_policy', name:'logs-demo'})).policies[0].version, 3);
  const explained = await inspect({resource:'ilm_explain', index:'logs-demo', onlyErrors:true});
  assert.equal(explained.indices[0].stepInfo.reason, 'alias missing');
  assert.equal(cluster.calls.at(-1).params.get('only_errors'), 'true');

  const tasks = await inspect({resource:'tasks', actions:'*forcemerge*'});
  assert.equal(tasks.tasks[0].id, 'n1:2');
  assert.ok(tasks.tasks[0].description.length <= 501);
  assert.equal(cluster.calls.at(-1).params.get('actions'), '*forcemerge*');
  assert.equal((await inspect({resource:'tasks', id:'n1:2'})).completed, true);

  const segments = await inspect({resource:'segments', index:'x'});
  assert.deepEqual([segments.segmentCount, segments.indices[0].deletedDocs, segments.largestSegments[0].deletedPercent], [2, 75, 75]);
  await assert.rejects(inspect({resource:'segments'}), /Supply index/);
  assert.equal((await inspect({resource:'index_stats'})).indices[0].total.mergesRunning, 1);
  const nodes = await inspect({resource:'node_stats'});
  assert.deepEqual([nodes.nodes[0].filesystem.usedPercent, nodes.nodes[0].heap.usedPercent, nodes.nodes[0].io.operations], [75, 40, 7]);

  const snapshots = await inspect({resource:'snapshots'});
  assert.deepEqual([snapshots.policies[0].lastSuccess.snapshot, snapshots.latest[0].state, snapshots.errors], ['s1','SUCCESS',undefined]);
  const slm = routes['/_slm/policy'];
  routes['/_slm/policy'] = () => ({status:403, json:{error:{type:'security_exception',reason:'unauthorized'}}});
  const partial = await inspect({resource:'snapshots'});
  assert.equal(partial.latest.length, 1);
  assert.match(partial.errors[0], /read_slm/);
  routes['/_slm/policy'] = slm;

  assert.deepEqual((await inspect({resource:'ingest_pipelines'})).pipelines[0].processors, ['set','drop']);
  assert.ok((await inspect({resource:'ingest_pipelines', name:'demo@pipeline'})).pipelines['demo@pipeline'].processors[0].set);
  const streams = await inspect({resource:'data_streams', index:'traces-*'});
  assert.deepEqual([streams.dataStreams[0].writeIndex, streams.dataStreams[0].indices.length], ['.ds-2', 2]);

  // Invalid names never reach the cluster.
  const count = cluster.calls.length;
  for (const [resource, args] of [['ilm_policy',{name:'../_security'}],['ingest_pipelines',{name:'a/b'}],['ingest_pipelines',{name:'..'}],['snapshots',{name:'a?b'}],['node_stats',{name:'a/b'}],
    ['tasks',{id:'n1:2/_cancel'}],['tasks',{actions:'a&b'}],['data_streams',{index:'../x'}],['index_stats',{index:'A B'}],['tasks',{limit:0}],['nothing',{}]]) {
    await assert.rejects(inspect({resource, ...args}), undefined, resource + JSON.stringify(args));
  }
  assert.equal(cluster.calls.length, count);

  // Errors carry the cause, stay bounded and hold no credentials.
  const script = await fails({error:{type:'search_phase_execution_exception',reason:'all shards failed',root_cause:[{type:'script_exception',reason:'compile error'}],
    failed_shards:[{shard:0,reason:{type:'script_exception',reason:'runtime error',script_stack:["doc['x'].value","    ^---- HERE"],
      caused_by:{type:'null_pointer_exception',reason:'cannot access method from a null def reference'}}}]}});
  for (const expected of [/search_phase_execution_exception: all shards failed/, /runtime error/, /HERE/, /null def reference/, /compile error/]) assert.match(script.message, expected);
  assert.equal(script.status, 400);
  const leaking = await fails({error:{type:'x',reason:'key mock-secret-key and ApiKey ' + 'QUJD'.repeat(8) + ' ' + 'y'.repeat(9000)}});
  assert.doesNotMatch(leaking.message, /mock-secret|QUJDQUJD/);
  assert.ok(leaking.message.length < 2300);
  assert.match((await fails({error:{type:'security_exception',reason:'denied'}}, 403)).message, /index "read"/);
  assert.match((await fails({error:'no handler found'})).message, /no handler found/);

  override = {status:403, json:{}};
  const denied = await server.raw('inspect', {resource:'ilm_policy'});
  override = undefined;
  assert.equal(denied.isError, true);
  assert.match(denied.content[0].text, /read_ilm/);
  const advertised = (await server.rpc('tools/list')).tools.find(t => t.name === 'inspect').inputSchema.properties.resource.enum;
  for (const resource of ['health','allocation','snapshots','data_streams']) assert.ok(advertised.includes(resource));
  assert.equal((await server.call('inspect', {resource:'allocation'})).data.totals.usedPercent, 60);
  console.log('OK: cluster diagnostics, name validation, error causes and privilege hints.');
} finally { server.close(); cluster.close(); }
