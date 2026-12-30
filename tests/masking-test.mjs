import assert from 'node:assert/strict';
import {writeFileSync} from 'node:fs';
import {mockCluster, mcpServer} from './mock.mjs';
import {createMasker, annotateAggregations, MASK} from '../masking.mjs';

const jwt = 'eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiIxIn0.abc-DEF_1';
const SECRETS = ['s3cr3t-value','Zm9vYmFyOnNlY3JldA==', jwt, 'ana@example.com', '123.456.789-09', 'sess-998877'];
const leaked = value => SECRETS.filter(secret => (typeof value === 'string' ? value : JSON.stringify(value)).includes(secret));
const headers = {authorization:'Bearer s3cr3t-value', cookie:'sid=sess-998877; theme=dark', host:'shop.example'};
const request = JSON.stringify({user:{name:'x', email:'ana@example.com'}, headers, note:'kept "quoted" text', page:12345678901234567890n.toString()});
const source = {
  '@timestamp':'2026-11-26T12:00:00Z', message:'login ok for order 42', processor:{event:'span'}, trace:{id:'t1'}, span:{id:'s1', name:'charge', duration:{us:10}}, service:{name:'shop'},
  http:{request:{headers, body:{original:'raw s3cr3t-value', bytes:16}}},
  labels:{region:'br', access_token:'s3cr3t-value', context:request, twice:JSON.stringify({inner:request}), cut:request.slice(0, request.indexOf('sess-998877') + 6), response_body:'s3cr3t-value', customer:'C-1', ok:true},
  gen_ai:{usage:{input_tokens:55}}, url:{full:'https://shop.example/cb?access_token=s3cr3t-value&page=2'}
};
const masker = () => createMasker({fields:[], patterns:[], allow:[]});
const mask = (data, options) => createMasker({fields:[], patterns:[], allow:[], ...options}).output(data);

let requests = 0;
const cluster = await mockCluster(({path, body}) => {
  requests++;
  if (path.includes('/_pit')) return {id:'pit-1'};
  if (path === '/_tasks') return {tasks:[{node:'n',id:1,action:'search',running_time_in_nanos:1,description:'source[{"query":{"term":{"labels.access_token":{"value":"s3cr3t-value"}}}}]'}]};
  if (path === '/broken/_search') return {status:400, json:{error:{type:'mapper_parsing_exception',reason:"Preview of field's value: 'ana@example.com', password=s3cr3t-value"}}};
  if (path.endsWith('/_search')) return {hits:{total:{value:1},hits:[{_id:'doc-1',_index:'i',_source:source,sort:['s3cr3t-value',7]}]},
    ...(body?.aggs && {aggregations:Object.fromEntries(Object.entries(body.aggs).map(([name, agg]) => [name, {meta:agg.meta, buckets:[{key:'s3cr3t-value',doc_count:3}]}]))})};
});
const server = mcpServer(cluster.env);
try {
  const event = mask({hits:{hits:[{_source:source}]}}).hits.hits[0]._source;
  assert.deepEqual(leaked(event), []);
  assert.deepEqual([event.message, event.trace.id, event.labels.region, event.labels.customer, event.labels.ok], [source.message,'t1','br','C-1',true]);
  assert.deepEqual([event.http.request.headers.host, event.http.request.body.bytes, event.gen_ai.usage.input_tokens], [MASK,16,55]);
  assert.equal(event.url.full, 'https://shop.example/cb?access_token=' + MASK + '&page=2');

  // Embedded JSON stays valid and the rest of its text is untouched, at any escaping level.
  const context = JSON.parse(event.labels.context);
  assert.deepEqual([context.user.name, context.note, context.page, context.headers], ['x','kept "quoted" text','12345678901234567890',MASK]);
  assert.equal(JSON.parse(JSON.parse(event.labels.twice).inner).user.email, MASK);
  assert.ok(event.labels.cut.startsWith('{"user":{"name":"x"'));
  // Every possible truncation point is safe once the property name is complete.
  for (let i = 1; i <= request.length; i++) {
    const cut = masker().text(request.slice(0, i)), cutTwice = masker().text(JSON.stringify({inner:request}).slice(0, i + 11));
    for (const text of [cut, cutTwice]) assert.doesNotMatch(text, /s3cr|sess-|theme/, text);
  }
  for (const text of ['Authorization: Basic Zm9vYmFyOnNlY3JldA==','token ' + jwt,'mail ana@example.com','CPF 123.456.789-09','password = s3cr3t-value',"{ password: 's3cr3t-value' }",
    'Set-Cookie: sid=sess-998877; Path=/','https://user:s3cr3t-value@host/x','-----BEGIN PRIVATE KEY-----\ns3cr3t-value']) assert.deepEqual(leaked(masker().text(text)), [], text);
  for (const text of ['invalid token: expired','SELECT * FROM users WHERE token = ? AND password = $1','GET /oauth/token','Basic authentication failed','max_tokens=100','4bf92f3577b34da6a3ce929d0e0e4736']) assert.equal(masker().text(text), text);
  assert.equal(masker().text('doc 12345678909, 11222333000181, id 12345678901, 11222333000182'), `doc ${MASK}, ${MASK}, id 12345678901, 11222333000182`);
  // Placeholders written at ingestion stay visible.
  for (const text of ['{"token":"[removed]","a":1}','password=***','{"password":"REDACTED"}']) assert.equal(masker().text(text), text);
  assert.equal(mask({_source:{labels:{token:'[removed]'}}})._source.labels.token, '[removed]');
  assert.equal(masker().text('{"token":"[removed] s3cr3t-value"}'), `{"token":"${MASK}"}`);
  // Long input without matches must not backtrack.
  const started = performance.now();
  masker().text('a-'.repeat(200000) + '\\'.repeat(50000) + '"'.repeat(20000));
  assert.ok(performance.now() - started < 5000);

  // Settings add fields and patterns, and can release a default.
  assert.equal(mask({_source:source}, {fields:['labels.customer']})._source.labels.customer, MASK);
  assert.equal(mask({_source:source}, {fields:['CUSTOMER']})._source.labels.customer, MASK);
  assert.equal(mask({_source:{labels:{x:'{"document":"C-1"}'}}}, {fields:['labels.x.document']})._source.labels.x, '{"document":"' + MASK + '"}');
  assert.equal(mask({_source:source}, {patterns:['order \\d+']})._source.message, 'login ok for ' + MASK);
  assert.equal(mask({_source:{labels:{token_type:'card'}}}, {allow:['labels.token_type']})._source.labels.token_type, 'card');
  assert.throws(() => createMasker({patterns:['(']}), /MASK_PATTERNS/);

  // Aggregation names are not field names, and bucket keys follow the field behind them.
  const annotated = annotateAggregations({runtime_mappings:{alias:{type:'keyword',script:"emit(doc['labels.access_token'].value)"}}, aggs:{
    tokens:{terms:{field:'service.name'},aggs:{max_email:{max:{field:'labels.email'}},n:{cardinality:{field:'labels.email'}}}},
    pair:{composite:{sources:[{s:{terms:{field:'service.name'}}},{e:{terms:{field:'labels.email'}}}]}}, multi:{multi_terms:{terms:[{field:'service.name'},{field:'labels.email'}]}},
    viaAlias:{terms:{field:'alias'}}, order:{terms:{field:'labels.x'},meta:{mine:1}}, top:{top_metrics:{metrics:{field:'labels.email'}}}, sampled:{random_sampler:{probability:0.1},aggs:{by:{terms:{field:'labels.email.keyword'}}}}}});
  const meta = name => annotated.aggs[name].meta;
  const output = mask({aggregations:{
    tokens:{meta:meta('tokens'),sum_other_doc_count:2,buckets:[{key:'shop',doc_count:5,max_email:{meta:annotated.aggs.tokens.aggs.max_email.meta,value:9},n:{meta:annotated.aggs.tokens.aggs.n.meta,value:4}}]},
    pair:{meta:meta('pair'),after_key:{s:'shop',e:'cursor'},buckets:[{key:{s:'shop',e:'v'},doc_count:1}]}, multi:{meta:meta('multi'),buckets:[{key:['shop','v'],key_as_string:'shop|v',doc_count:1}]},
    viaAlias:{meta:meta('viaAlias'),buckets:[{key:'v',doc_count:1}]}, order:{meta:meta('order'),buckets:[{key:'plain',doc_count:1}]},
    top:{meta:meta('top'),top:[{sort:[1],metrics:{'labels.email':'v','service.name':'shop'}}]}, sampled:{doc_count:5,by:{meta:annotated.aggs.sampled.aggs.by.meta,buckets:[{key:'v',doc_count:5}]}}}}).aggregations;
  assert.deepEqual(output.tokens, {sum_other_doc_count:2,buckets:[{key:'shop',doc_count:5,max_email:{value:MASK},n:{value:4}}]});
  assert.deepEqual(output.pair, {after_key:{s:'shop',e:'cursor'},buckets:[{key:{s:'shop',e:MASK},doc_count:1}]});
  assert.deepEqual(output.multi.buckets[0], {key:['shop',MASK],key_as_string:MASK,doc_count:1});
  assert.deepEqual([output.viaAlias.buckets[0].key, output.order.buckets[0].key, output.order.meta, output.sampled.by.buckets[0].key], [MASK,'plain',{mine:1},MASK]);
  assert.deepEqual(output.top.top[0], {sort:[1],metrics:{'labels.email':MASK,'service.name':'shop'}});

  // Every document tool masks by default. Cursors, sort keys and ids are intact.
  const searched = await server.call('search', {index:'x', body:{aggs:{by:{terms:{field:'labels.access_token'}}}}});
  assert.deepEqual(searched.data.aggregations.by, {buckets:[{key:MASK,doc_count:3}]});
  assert.deepEqual(searched.data.hits.hits[0].sort, ['s3cr3t-value',7]);
  assert.match(searched.note, /Masking: \d+ values masked in .*labels\.access_token/);
  const period = {since:'2026-11-26T11:00:00Z', until:'2026-11-26T13:00:00Z'};
  for (const [tool, args] of [['logs',{}],['analyzeTrace',{id:'t1',fields:['labels.access_token','labels.context']}],['getDependencies',period],['analyzeDependencyImpact',period],['inspect',{resource:'tasks'}],
    ['investigate',{...period,mode:'fields',fields:['labels.access_token']}],['investigate',{...period,mode:'instances',fields:['labels.access_token']}],
    ['investigate',{...period,mode:'messages',messageFields:['labels.access_token']}],['investigate',{mode:'errorStory',traceId:'t1'}],['investigate',{...period,mode:'report'}]]) {
    const {data, note} = await server.call(tool, args);
    const shown = tool === 'logs' ? data.hits.hits.map(h => h._source) : data;
    assert.deepEqual(leaked(shown), [], tool + JSON.stringify(args));
    assert.match(note, /Masking: /, tool);
  }
  const page = (await server.call('tracePage', {id:'t1', size:1})).data;
  assert.deepEqual([page.cursor.after, page.cursor.pit, page.events[0]._id, page.events[0]._source.labels.access_token], [['s3cr3t-value',7],'pit-1','doc-1',MASK]);

  const open = await server.call('search', {index:'x', body:{aggs:{by:{terms:{field:'labels.access_token'}}}}, unmasked:true});
  assert.equal(open.data.hits.hits[0]._source.labels.access_token, 's3cr3t-value');
  assert.deepEqual(open.data.aggregations.by, {buckets:[{key:'s3cr3t-value',doc_count:3}]});
  assert.match(open.note, /DISABLED/);
  assert.equal((await server.raw('search', {index:'x', body:{}, unmasked:'yes'})).isError, true);
  assert.deepEqual(leaked((await server.raw('search', {index:'broken', body:{}})).content[0].text), []);

  // Settings belong to the connection, and an invalid one refuses the call before any request.
  const connection = extra => writeFileSync(cluster.env.ELASTIC_MCP_CONFIG, JSON.stringify({activeConnection:'a', connections:{a:{ELASTICSEARCH_URL:cluster.url, ...extra}, b:{ELASTICSEARCH_URL:cluster.url, MASK_FIELDS:['labels.region']}}}));
  connection({MASK_FIELDS:['labels.customer'], MASK_PATTERNS:['order \\d+']});
  const labels = (await server.call('logs')).data.hits.hits[0]._source;
  assert.deepEqual([labels.labels.customer, labels.labels.region, labels.message], [MASK,'br','login ok for ' + MASK]);
  connection({MASK_PATTERNS:['(']});
  const before = requests;
  assert.match((await server.raw('logs')).content[0].text, /MASK_PATTERNS/);
  assert.equal(requests, before);
  console.log('OK: masking of documents, embedded and truncated JSON, aggregation keys, settings and opt-out.');
} finally { server.close(); cluster.close(); }
