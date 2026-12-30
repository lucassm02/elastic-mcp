import assert from 'node:assert/strict';
import {existsSync, readdirSync, readFileSync, statSync, writeFileSync} from 'node:fs';
import {join} from 'node:path';
import {mockCluster, mcpServer} from './mock.mjs';

const stat = (size, live, deleted) => ({primaries:{store:{size_in_bytes:size/2},docs:{count:live,deleted}},total:{store:{size_in_bytes:size},docs:{count:live*2,deleted:deleted*2}}});
let sizes = {'.ds-traces-demo-1':stat(1000,10,90), '.ds-traces-demo-2':stat(400,100,0), 'orders':stat(600,50,50), 'empty':stat(0,0,0)};
let allocationStatus = 200, count = 1000000, sampleTimedOut = false;
const cluster = await mockCluster(({path, body}) => {
  if (path.startsWith('/_resolve/index/')) return {indices:[{name:'orders',aliases:['orders-alias'],attributes:['open']},{name:'empty',attributes:['open']}],aliases:[{name:'orders-alias',indices:['orders']}],
    data_streams:[{name:'traces-demo',backing_indices:['.ds-traces-demo-1','.ds-traces-demo-2']}]};
  if (path.endsWith('/_stats/docs,store')) return {indices:sizes};
  if (path === '/_cat/allocation') return allocationStatus === 200 ? [{node:'n','disk.used':'600','disk.avail':'400','disk.total':'1000'}] : {status:403,json:{error:{type:'security_exception',reason:'denied'}}};
  if (path.endsWith('/_count')) return {count};
  if (path.endsWith('/_search')) return {timed_out:sampleTimedOut, aggregations:{sample:{doc_count:9,weight:{value:{docs:2,chars:200,
    services:{shop:[2,200]},spans:{'span / db / sql':[1,150],transaction:[1,50]},fields:{'span.db.statement':[1,120],'(smaller keys)':[9,80]},labels:{'labels.payload':[1,20]}}}}}};
});
const {analyzeStorage, forecast} = await import('../storage.mjs');
const server = mcpServer(cluster.env);
const directory = join(cluster.home, '.elastic-mcp-storage');
try {
  const plain = await analyzeStorage({sort:'dead'});
  const stream = plain.dataStreams.rows[0];
  // 1000 x 90/100 is counted per index, not from the ratio of the whole stream.
  assert.deepEqual([stream.name, stream.indices, stream.sizeBytes, stream.estimatedDeadBytes, stream.deletedPercent], ['traces-demo',2,1400,900,45]);
  assert.deepEqual(plain.indices.rows.map(r => r.index), ['.ds-traces-demo-1','orders','.ds-traces-demo-2','empty']);
  assert.equal(plain.indices.rows.find(r => r.index === '.ds-traces-demo-2').writeIndex, true);
  assert.equal(plain.indices.rows.at(-1).deletedPercent, null);
  assert.deepEqual([plain.totals.sizeBytes, plain.totals.estimatedDeadBytes, plain.disk.usedPercent], [2000,1200,60]);
  assert.match(plain.basis.deletedDocs, /updated/);
  const limited = await analyzeStorage({limit:1});
  assert.deepEqual([limited.indices.rows.length, limited.indices.truncated, limited.totals.indices], [1,true,4]);
  assert.equal(existsSync(directory), false, 'nothing is written without save');

  // One random_sampler with a single scripted_metric, sized from the matching count.
  const sampled = (await analyzeStorage({index:'traces-*', breakdown:true, since:'now-1d', query:{term:{'service.name':'shop'}}})).sourceBreakdown;
  const body = cluster.calls.at(-1).body;
  assert.equal(body.aggs.sample.random_sampler.probability, 0.002);
  assert.deepEqual(Object.keys(body.aggs.sample.aggs), ['weight']);
  assert.equal(body.query.bool.filter.length, 2);
  const script = body.aggs.sample.aggs.weight.scripted_metric.map_script.trim();
  assert.match(script, /^long size\(/);
  assert.equal(script.split("params['_source']").length, 2, '_source is loaded once per document');
  assert.deepEqual([sampled.sample.documents, sampled.averageSourceCharacters, sampled.byEvent[0].percent, sampled.byLabel[0].key], [2,100,75,'labels.payload']);
  assert.equal(sampled.byField.find(r => r.key === '(smaller keys)').documents, null);
  assert.match(sampled.note, /not disk usage/);
  count = 3000;
  await analyzeStorage({breakdown:true});
  assert.equal(cluster.calls.at(-1).body.aggs.sample.random_sampler.probability, 1);
  sampleTimedOut = true;
  await assert.rejects(analyzeStorage({breakdown:true}), /timed out/);
  sampleTimedOut = false;
  for (const args of [{sort:'x'},{limit:0},{index:'../x'},{breakdown:true,sampleDocuments:9e9}]) await assert.rejects(analyzeStorage(args));

  // Disk use is optional, the rest still works.
  allocationStatus = 403;
  assert.match((await analyzeStorage()).disk.error, /cluster "monitor"/);
  allocationStatus = 200;

  assert.equal((await analyzeStorage({compareWith:'previous'})).comparison.available, false);
  const saved = await analyzeStorage({save:true});
  assert.equal(readdirSync(directory).length, 1);
  const text = readFileSync(saved.savedTo, 'utf8');
  assert.doesNotMatch(text, /mock-secret|127\.0\.0\.1|\.ds-/);
  if (process.platform !== 'win32') {
    assert.equal(statSync(saved.savedTo).mode & 0o777, 0o600);
    assert.equal(statSync(directory).mode & 0o777, 0o700);
  }
  sizes = {...sizes, '.ds-traces-demo-1':stat(3000,10,90)};
  const compared = await analyzeStorage({compareWith:'previous'});
  assert.equal(compared.comparison.totals.sizeBytes, 2000);
  assert.deepEqual([compared.comparison.dataStreams[0].name, compared.comparison.dataStreams[0].change], ['traces-demo','present']);
  assert.equal(compared.forecast.available, false);
  await assert.rejects(analyzeStorage({compareWith:'someday'}), /compareWith/);

  const at = (d, usedBytes, totalBytes = 1000) => ({at:new Date(Date.UTC(2026,10,1 + d)).toISOString(), disk:{usedBytes,totalBytes}});
  const trend = forecast([at(0,100,500), at(1,500), at(2,600), at(3,700)]);
  assert.deepEqual([trend.measurements, trend.growthBytesPerDay, trend.daysUntil90Percent, trend.daysUntilFull], [3,100,2,3]);
  assert.equal(forecast([at(0,700), at(1,600), at(2,500)]).daysUntilFull, null);
  assert.equal(forecast([at(0,1), at(1,2)]).available, false);

  const viaServer = await server.call('analyzeStorage', {limit:2});
  assert.equal(viaServer.data.indices.rows.length, 2);
  writeFileSync(saved.savedTo, 'broken');
  assert.ok((await analyzeStorage()).totals);
  await assert.rejects(analyzeStorage({save:true}), /storage history/);
  assert.equal(readFileSync(saved.savedTo, 'utf8'), 'broken');
  console.log('OK: storage totals, dead space, sampling, saved measurements and forecast.');
} finally { server.close(); cluster.close(); }
