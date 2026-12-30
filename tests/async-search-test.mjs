import assert from 'node:assert/strict';
import {writeFileSync} from 'node:fs';
import {setTimeout as sleep} from 'node:timers/promises';
import {mockCluster, mcpServer} from './mock.mjs';

const id = 'FmRldE8zREVEUzA2ZVpUeGs2ejJFUFEaMkZ5QTVrSTZSaVN3WlNFVmtlWHJsdzoxMDc=';
let running = true, stored = true, submitted, closed = 0;
const aggregations = () => ({by:{meta:submitted.body.aggs.by.meta, buckets:[{key:'s3cr3t-value', doc_count:3}]}});
const state = () => ({id, is_running:running, is_partial:running, start_time_in_millis:1764547200000, expiration_time_in_millis:1764549000000});
const cluster = await mockCluster(async call => {
  const {method, path} = call;
  if (path === '/slow/_search' || path === '/slow/_count') {
    call.res.on('close', () => closed++);
    if (call.body?.stall) { call.res.write('{"took":'); }
    await sleep(8000, undefined, {ref:false});
    return;
  }
  if (path === '/x/_async_search') { submitted = call; return {...state(), response:{hits:{hits:[]}, aggregations:aggregations()}}; }
  if (path.startsWith('/_async_search/') && !stored) return {status:404, json:{error:{type:'resource_not_found_exception', reason:id}}};
  if (path === '/_async_search/status/' + id) return {...state(), _shards:{total:3, successful:1}, ...(!running && {completion_status:200})};
  if (path === '/_async_search/' + id) {
    if (method === 'DELETE') { stored = false; return {acknowledged:true}; }
    return {...state(), response:{timed_out:false, hits:{hits:[{_id:'1', _source:{labels:{token:'s3cr3t-value'}}}]}, aggregations:aggregations()}};
  }
  if (path.endsWith('/_search')) return {hits:{hits:[]}};
});
const server = mcpServer(cluster.env);
const {es, search, withTimeout} = await import('../elastic.mjs');
try {
  const body = {size:0, aggs:{by:{terms:{field:'labels.token'}}}};
  const first = (await server.call('asyncSearch', {operation:'submit', index:'x', body})).data;
  assert.deepEqual(first.search, {id, connection:'default'});
  assert.deepEqual([first.running, first.response], [true, undefined]);
  assert.deepEqual(['keep_alive','keep_on_completion','wait_for_completion_timeout'].map(k => submitted.params.get(k)), ['30m','true','1s']);
  assert.equal(submitted.body.timeout, undefined);

  const status = (await server.call('asyncSearch', {operation:'status', search:first.search})).data;
  assert.deepEqual([status.running, status.shards.successful], [true, 1]);
  const partial = (await server.call('asyncSearch', {operation:'result', search:first.search, keepAliveMinutes:60})).data;
  assert.match(partial.note, /partial/);
  assert.equal(cluster.calls.at(-1).params.get('keep_alive'), '60m');

  running = false;
  const done = await server.call('asyncSearch', {operation:'result', search:first.search});
  assert.doesNotMatch(JSON.stringify(done), /s3cr3t|elastic_mcp_source/);
  assert.match(done.note, /Masking: 2 values/);
  assert.deepEqual(done.data.response.aggregations.by.buckets, [{key:'[masked]', doc_count:3}]);
  const open = await server.call('asyncSearch', {operation:'result', search:first.search, unmasked:true});
  assert.match(open.note, /DISABLED/);
  assert.equal(open.data.response.hits.hits[0]._source.labels.token, 's3cr3t-value');
  assert.doesNotMatch(JSON.stringify(open.data), /elastic_mcp_source/);

  assert.equal((await server.call('asyncSearch', {operation:'delete', search:first.search})).data.deleted, true);
  assert.equal(cluster.calls.at(-1).method, 'DELETE');
  assert.match((await server.raw('asyncSearch', {operation:'status', search:first.search})).content[0].text, /expired, was deleted/);

  // Refused before any request.
  let count = cluster.calls.length;
  for (const args of [{operation:'submit',index:'../x',body},{operation:'submit',index:'x'},{operation:'submit',index:'x',body,keepAliveMinutes:1441},{operation:'submit',index:'x',body,waitSeconds:60},
    {operation:'result'},{operation:'result',search:{id}},{operation:'delete',search:{id:'../x',connection:'default'}},{operation:'result',search:{id,connection:'other'}},{operation:'x'}]) {
    assert.equal((await server.raw('asyncSearch', args)).isError, true, JSON.stringify(args));
  }
  assert.equal(cluster.calls.length, count);

  // The search carries a server-side limit below the client limit, unless the caller set one.
  await server.call('search', {index:'x', body:{}});
  assert.equal(cluster.calls.at(-1).body.timeout, '58s');
  await server.call('search', {index:'x', body:{}, timeoutSeconds:120});
  assert.equal(cluster.calls.at(-1).body.timeout, '118s');
  await server.call('search', {index:'x', body:{timeout:'5s'}});
  assert.equal(cluster.calls.at(-1).body.timeout, '5s');
  count = cluster.calls.length;
  for (const timeoutSeconds of [4, 301, 1.5]) assert.match((await server.raw('search', {index:'x', body:{}, timeoutSeconds})).content[0].text, /5 to 300/);
  assert.equal(cluster.calls.length, count);
  writeFileSync(cluster.env.ELASTIC_MCP_CONFIG, JSON.stringify({activeConnection:'a', connections:{a:{ELASTICSEARCH_URL:cluster.url, ELASTICSEARCH_TIMEOUT_SECONDS:90}}}));
  await server.call('search', {index:'x', body:{}});
  assert.equal(cluster.calls.at(-1).body.timeout, '88s');
  writeFileSync(cluster.env.ELASTIC_MCP_CONFIG, '{}');

  // A client timeout closes the connection, before and after the response starts.
  await Promise.all([
    assert.rejects(withTimeout(5, () => search({index:'slow', body:{}})), /within 5 s.*cancels the search.*asyncSearch/),
    assert.rejects(withTimeout(5, () => search({index:'slow', body:{stall:true}})), /within 5 s/),
    assert.rejects(withTimeout(5, () => es('POST', '/slow/_count', {})), /may still have been accepted/)
  ]);
  await sleep(200);
  assert.equal(closed, 3);
  console.log('OK: async search lifecycle, connection binding, masking and timeouts.');
} finally { server.close(); cluster.close(); }
