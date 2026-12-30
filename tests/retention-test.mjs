import assert from 'node:assert/strict';
import {mockCluster, mcpServer} from './mock.mjs';

const day = 86400000;
const policy = (maxAge, deleteAge) => ({policy:{phases:{hot:{actions:{rollover:{max_age:maxAge}}}, ...(deleteAge && {delete:{min_age:deleteAge, actions:{delete:{}}}})}}});
const initial = () => ({
  policies:{short:policy('2h','12h'), slow:policy('30d','20d'), keep:policy('1d'), still:{policy:{phases:{delete:{min_age:'7d', actions:{}}}}}},
  templates:[{name:'traces', index_template:{index_patterns:['traces-app-*'], priority:200, data_stream:{}}}, {name:'plain', index_template:{index_patterns:['plain-*'], priority:1}}],
  streams:{'traces-app-default':{template:'traces', policy:'slow', indices:['.ds-1','.ds-2']}},
  aliases:{'app-log':{'old-log':{aliases:{'app-log':{is_hidden:false}}}}, pair:{x:{aliases:{pair:{}}}, y:{aliases:{pair:{}}}}, narrow:{z:{aliases:{narrow:{filter:{term:{a:1}}}}}}},
  fail:null, streamError:null
});
let state = initial();
const cluster = await mockCluster(({method, path, params, body}) => {
  if (state.fail && method !== 'GET' && path.startsWith(state.fail.path) && !params.has('dry_run')) return {status:state.fail.status, json:{error:{type:'x', reason:'refused'}}};
  let m;
  if ((m = /^\/_ilm\/policy\/(.+)$/.exec(path))) return state.policies[m[1]] ? {[m[1]]:state.policies[m[1]]} : {status:404, json:{}};
  if (path === '/_index_template') return {index_templates:state.templates};
  if ((m = /^\/_data_stream\/([^/]+)\/_settings$/.exec(path))) {
    const stream = state.streams[m[1]];
    if (method === 'GET') return {data_streams:[{name:m[1], effective_settings:{index:{lifecycle:{name:stream.policy}}}}]};
    if (state.streamError) return {data_streams:[{name:m[1], applied_to_data_stream:true, index_settings_results:{errors:[state.streamError]}}]};
    if (!params.has('dry_run')) stream.policy = body['index.lifecycle.name'];
    return {data_streams:[{name:m[1], applied_to_data_stream:true, index_settings_results:{errors:[]}}]};
  }
  if ((m = /^\/_data_stream\/(.+)$/.exec(path))) {
    if (method === 'PUT') { state.streams[m[1]] = {template:'traces', policy:'slow', indices:['.ds-new']}; return {acknowledged:true}; }
    const stream = state.streams[m[1]];
    return stream ? {data_streams:[{name:m[1], template:stream.template, indices:stream.indices.map(index_name => ({index_name}))}]} : {status:404, json:{}};
  }
  if (path.startsWith('/_resolve/index/')) return path.endsWith('-taken') ? {indices:[{name:'x'}], aliases:[]} : {status:404, json:{}};
  if (path.endsWith('/_ilm/explain')) return {indices:{a:{index:'.ds-1', lifecycle_date_millis:Date.now() - day}, b:{index:'.ds-2', lifecycle_date_millis:Date.now() - 9 * day}}};
  if ((m = /^\/_alias\/(.+)$/.exec(path))) return state.aliases[m[1]] ?? {status:404, json:{}};
  if (method === 'GET' && path === '/old-log') return {'old-log':{settings:{index:{uuid:'u', provided_name:'old-log', number_of_shards:'1', lifecycle:{name:'other'}, analysis:{analyzer:{a:{}}}}}, mappings:{properties:{created_at:{type:'date'}}}}};
  if (['PUT','DELETE'].includes(method) || path === '/_aliases') return {acknowledged:true};
  return {status:500, json:{error:'unexpected ' + method + ' ' + path}};
});
const writes = () => cluster.calls.filter(c => c.method !== 'GET' && !c.params.has('dry_run')).map(c => c.method + ' ' + c.path);
const {prepareMaintenance:prepare, executeMaintenance:execute} = await import('../maintenance.mjs');
const refuses = async (args, pattern) => { const n = writes().length; await assert.rejects(prepare(args), pattern); assert.equal(writes().length, n); };
const stream = (name, policy) => ({operation:'put_data_stream', name, policy}), alias = (name, policy = 'short') => ({operation:'put_rollover_alias', name, policy});
try {
  await refuses(stream('traces-app-short','short'), /ELASTICSEARCH_WRITE_ACCESS/);
  process.env.ELASTICSEARCH_WRITE_ACCESS = 'put_data_stream';
  await refuses(alias('app-log'), /ELASTICSEARCH_WRITE_ACCESS=put_rollover_alias/);
  process.env.ELASTICSEARCH_WRITE_ACCESS = 'all';

  // A new data stream is created before its policy is set, and nothing is written by the preview.
  const created = await prepare(stream('traces-app-short','short'));
  assert.equal(writes().length, 0);
  assert.equal(created.exists, false);
  assert.match(created.retention.meaning, /between 12h and 12h \+ 2h/);
  const done = await execute(created.execute);
  assert.equal(done.created, true);
  assert.deepEqual(writes(), ['PUT /_data_stream/traces-app-short','PUT /_data_stream/traces-app-short/_settings']);
  assert.equal(state.streams['traces-app-short'].policy, 'short');
  await assert.rejects(execute(created.execute), /confirmationToken/);
  await refuses(stream('traces-app-short','short'), /already uses/);

  // On an existing stream, indices that the new policy would delete at once are named.
  const shorter = await prepare(stream('traces-app-default','short'));
  assert.deepEqual(shorter.deletedSoon, ['.ds-1']);
  assert.match(shorter.warnings[0], /DELETED within minutes/);
  assert.equal(shorter.currentPolicy, 'slow');
  state.policies.short = policy('2h','1h');
  await assert.rejects(execute(shorter.execute), /changed since the preview/);
  assert.equal(state.streams['traces-app-default'].policy, 'slow');
  state = initial();
  assert.equal((await execute((await prepare(stream('traces-app-default','short'))).execute)).previousPolicy, 'slow');
  assert.match((await prepare(stream('traces-app-x','slow'))).warnings.join(), /long for a retention of 20d/);
  assert.match((await prepare(stream('traces-app-x','keep'))).warnings.join(), /never deletes/);
  for (const [args, pattern] of [[stream('traces-app-x','none'), /does not exist/], [stream('other-x','short'), /No data stream template/], [stream('traces-app-taken','short'), /already exists/], [stream('plain-x','short'), /No data stream template/],
    [stream('.hidden','short'), /lowercase name/], [stream('traces-*','short'), /Invalid name/]]) await refuses(args, pattern);
  state.streamError = {index:'.ds-1', error:'blocked'};
  await refuses(stream('traces-app-default','keep'), /could not be applied/);
  state = initial();
  const half = await prepare(stream('traces-app-half','short'));
  state.fail = {path:'/_data_stream/traces-app-half/_settings', status:400};
  await assert.rejects(execute(half.execute), /was created and uses the default policy/);

  // Rollover alias: the new index is ready before one request moves the writes.
  state = initial();
  let start = writes().length;
  const roll = await prepare(alias('app-log'));
  assert.deepEqual([roll.currentIndex, roll.newIndex], ['old-log','app-log-000001']);
  assert.deepEqual(roll.proposedDefinition.template.settings.index, {number_of_shards:'1', analysis:{analyzer:{a:{}}}, lifecycle:{name:'short', rollover_alias:'app-log'}});
  assert.equal(writes().length, start);
  await execute(roll.execute);
  assert.deepEqual(writes().slice(start), ['PUT /_index_template/app-log','PUT /app-log-000001','POST /_aliases']);
  assert.deepEqual(cluster.calls.at(-1).body.actions.map(a => [a.add.index, a.add.is_write_index]), [['old-log',false],['app-log-000001',true]]);
  // A refused switch removes only what was just created. An uncertain one removes nothing.
  for (const [status, removed] of [[400, ['DELETE /app-log-000001','DELETE /_index_template/app-log']], [503, []]]) {
    state = initial();
    const plan = await prepare(alias('app-log'));
    state.fail = {path:'/_aliases', status};
    await assert.rejects(execute(plan.execute), status === 400 ? /Writes still go to old-log/ : /Check alias/);
    assert.deepEqual(writes().slice(writes().lastIndexOf('POST /_aliases') + 1), removed);
  }
  state = initial();
  for (const [args, pattern] of [[alias('missing'), /does not exist/], [alias('pair'), /2 indices/], [alias('narrow'), /filter or routing/], [alias('app-log','still'), /no rollover action/]]) await refuses(args, pattern);
  state.templates.push({name:'broad', index_template:{index_patterns:['app-*']}});
  await refuses(alias('app-log'), /broad already matches/);

  const server = mcpServer({...cluster.env, ELASTICSEARCH_WRITE_ACCESS:'all'});
  try { assert.equal((await server.call('prepareMaintenance', stream('traces-app-mcp','short'))).data.execute.policy, 'short'); }
  finally { server.close(); }
  console.log('OK: data stream policies and rollover aliases, with previews, refusals and undo.');
} finally { cluster.close(); }
