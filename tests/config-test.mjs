import assert from 'node:assert/strict';
import http from 'node:http';
import {spawn} from 'node:child_process';
import {mkdtempSync, rmSync, readFileSync, writeFileSync, statSync} from 'node:fs';
import {tmpdir} from 'node:os';
import {join} from 'node:path';
import {once} from 'node:events';
import {createInterface} from 'node:readline';
import {fileURLToPath} from 'node:url';

const script = name => fileURLToPath(new URL('../' + name, import.meta.url));
const calls = [];
async function cluster(label) {
  const server = http.createServer((req, res) => {
    calls.push({label, path:req.url, auth:req.headers.authorization});
    res.end(JSON.stringify(req.url.includes('/_pit?') ? {id:'p-' + label}
      : req.url.startsWith('/_search?') ? {hits:{hits:[{sort:['t',1],_source:{}}]}} : {cluster:label}));
  });
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  return {server, url:'http://127.0.0.1:' + server.address().port};
}
const one = await cluster('one'), two = await cluster('two');
const home = mkdtempSync(join(tmpdir(), 'elastic-config-test-'));
const file = join(home, '.elastic-mcp.json');
const env = {PATH:process.env.PATH, SystemRoot:process.env.SystemRoot, HOME:home, USERPROFILE:home};
const read = () => JSON.parse(readFileSync(file, 'utf8'));

async function setup(args, input = '', extra = {}) {
  const child = spawn(process.execPath, [script('setup.mjs'), ...args], {env:{...env, ...extra}, cwd:home});
  let stdout = '', stderr = '';
  child.stdout.on('data', d => stdout += d);
  child.stderr.on('data', d => stderr += d);
  child.stdin.end(input);
  const [status] = await once(child, 'close');
  return {status, stdout, stderr};
}
const ok = async (...args) => {
  const result = await setup(...args);
  assert.equal(result.status, 0, result.stderr + result.stdout);
  return result.stdout;
};

let server;
try {
  // A single-connection file keeps working and is preserved when a second one is added.
  writeFileSync(file, JSON.stringify({ELASTICSEARCH_URL:one.url, ELASTICSEARCH_API_KEY:'key-one', KIBANA_URL:one.url, DISPLAY_TIME_ZONE:'UTC'}));
  assert.match(await ok(['test']), /Elasticsearch: OK/);

  // add: name, existing name, ES URL, key, Kibana URL, key, space, access, indices, default, test
  const output = await ok(['add', 'clone'], ['prod', two.url, 'key-two', two.url, 'kb-two', '', '', '', 'n', 'n'].join('\n') + '\n');
  assert.doesNotMatch(output, /key-two|kb-two/);
  assert.equal(read().defaultConnection, 'prod');
  assert.equal(read().connections.prod.ELASTICSEARCH_API_KEY, 'key-one');
  assert.equal(read().connections.clone.KIBANA_API_KEY, 'kb-two');
  if (process.platform !== 'win32') assert.equal(statSync(file).mode & 0o777, 0o600);

  // Ending the input early saves nothing.
  const before = readFileSync(file, 'utf8');
  assert.equal((await setup(['add', 'partial'], two.url + '\n')).status, 1);
  assert.equal(readFileSync(file, 'utf8'), before);

  await ok(['init', 'empty']);
  assert.equal(read().connections.empty.ELASTICSEARCH_URL, '');
  assert.equal((await setup(['init', 'empty'])).status, 1);
  await ok(['remove', 'empty']);

  const listed = await ok(['list']);
  assert.match(listed, /\* prod/);
  assert.doesNotMatch(listed, /key-|kb-/);

  // Environment credentials do not override named connections.
  server = spawn(process.execPath, [script('server.mjs')], {env:{...env, ELASTICSEARCH_API_KEY:'from-env', ELASTICSEARCH_URL:one.url}});
  const lines = createInterface({input:server.stdout})[Symbol.asyncIterator]();
  let id = 0;
  const call = async (name, args = {}) => {
    server.stdin.write(JSON.stringify({jsonrpc:'2.0', id:++id, method:'tools/call', params:{name, arguments:args}}) + '\n');
    return JSON.parse((await lines.next()).value).result;
  };
  const inspected = await call('inspect', {resource:'health', connection:'clone'});
  assert.match(inspected.content[1].text, /Connection: clone\./);
  assert.deepEqual([calls.at(-1).label, calls.at(-1).auth], ['two', 'ApiKey key-two']);
  await call('inspect', {resource:'health'});
  assert.deepEqual([calls.at(-1).label, calls.at(-1).auth], ['one', 'ApiKey key-one']);

  const page = JSON.parse((await call('tracePage', {id:'t', size:1, connection:'clone'})).content[0].text);
  assert.equal(page.cursor.connection, 'clone');
  await call('tracePage', {id:'t', size:1, cursor:page.cursor});
  assert.equal(calls.at(-1).label, 'two');
  const count = calls.length;
  assert.equal((await call('tracePage', {id:'t', size:1, cursor:page.cursor, connection:'prod'})).isError, true);
  assert.match((await call('inspect', {resource:'health', connection:'nope'})).content[0].text, /Available: prod, clone/);
  assert.equal(calls.length, count);

  assert.doesNotMatch((await call('listConnections')).content[0].text, /key-|kb-/);

  // Changes apply to the running server.
  await ok(['use', 'clone']);
  await call('inspect', {resource:'health'});
  assert.equal(calls.at(-1).label, 'two');

  const source = join(home, 'other.json');
  writeFileSync(source, JSON.stringify({ELASTICSEARCH_URL:one.url}));
  await ok(['import', 'imported', source]);
  assert.equal(read().connections.imported.ELASTICSEARCH_URL, one.url);

  writeFileSync(file, '{"ELASTICSEARCH_API_KEY": super-secret}');
  const broken = await call('inspect', {resource:'health'});
  assert.match(broken.content[0].text, /invalid JSON/);
  assert.doesNotMatch(broken.content[0].text, /super/);
  console.log('OK: setup, múltiplas conexões, isolamento de credenciais, cursores e recarga.');
} finally {
  server?.stdin.end();
  one.server.close();
  two.server.close();
  rmSync(home, {recursive:true, force:true});
}
