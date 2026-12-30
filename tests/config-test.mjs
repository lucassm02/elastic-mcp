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
let failing;
async function cluster(label) {
  const server = http.createServer((req, res) => {
    calls.push({label, path:req.url, auth:req.headers.authorization});
    if (failing === label) res.statusCode = 401;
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

  // add: name, existing name, ES URL, key, Kibana URL, key, space, access, indices, active, test
  const output = await ok(['add', 'clone'], ['prod', two.url, 'key-two', two.url, 'kb-two', '', '', '', 'n', 'n'].join('\n') + '\n');
  assert.doesNotMatch(output, /key-two|kb-two/);
  assert.equal(read().activeConnection, 'prod');
  assert.equal(read().connections.prod.ELASTICSEARCH_API_KEY, 'key-one');
  assert.equal(read().connections.clone.KIBANA_API_KEY, 'kb-two');
  if (process.platform !== 'win32') assert.equal(statSync(file).mode & 0o777, 0o600);

  // Ending the input early saves nothing.
  const before = readFileSync(file, 'utf8');
  assert.equal((await setup(['add', 'partial'], two.url + '\n')).status, 1);
  assert.equal(readFileSync(file, 'utf8'), before);

  // Saved credentials stay with an unchanged URL and are dropped when it changes.
  // ES URL, key, Kibana URL, key, space, access, indices, [active], test
  await ok(['add', 'moved'], [two.url, 'key-old', two.url, 'kb-old', '', '', '', 'n', 'n'].join('\n') + '\n');
  await ok(['add', 'moved'], [two.url + '/', '', '', '', '', '', '', 'n', 'n'].join('\n') + '\n');
  assert.equal(read().connections.moved.ELASTICSEARCH_API_KEY, 'key-old');
  const granted = read();
  granted.connections.moved.ELASTICSEARCH_WRITE_ACCESS = 'all';
  writeFileSync(file, JSON.stringify(granted));
  // A changed ES URL with no new key also asks for user and password.
  await ok(['add', 'moved'], [one.url, '', '', '', '', '', '', '', '', 'n', 'n'].join('\n') + '\n');
  assert.equal(read().connections.moved.ELASTICSEARCH_URL, one.url);
  assert.equal(read().connections.moved.ELASTICSEARCH_API_KEY, undefined);
  assert.equal(read().connections.moved.ELASTICSEARCH_WRITE_ACCESS, undefined, 'write access does not follow a new URL');
  assert.equal(read().connections.moved.KIBANA_API_KEY, 'kb-old');
  await ok(['remove', 'moved']);

  await ok(['init', 'empty']);
  assert.equal(read().connections.empty.ELASTICSEARCH_URL, '');
  assert.equal(read().connections.empty.ELASTICSEARCH_WRITE_ACCESS, 'read');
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
  // Every tool uses the active connection.
  await call('inspect', {resource:'health'});
  assert.deepEqual([calls.at(-1).label, calls.at(-1).auth], ['one', 'ApiKey key-one']);
  const stalePage = JSON.parse((await call('tracePage', {id:'t', size:1})).content[0].text);
  assert.equal(stalePage.cursor.connection, 'prod');

  // Switching applies to the running server, and the file records the choice.
  await ok(['use', 'clone']);
  assert.equal(read().activeConnection, 'clone');
  assert.equal(Object.keys(read())[0], 'activeConnection');
  const inspected = await call('inspect', {resource:'health'});
  assert.match(inspected.content[1].text, /Connection: clone\./);
  assert.deepEqual([calls.at(-1).label, calls.at(-1).auth], ['two', 'ApiKey key-two']);
  const page = JSON.parse((await call('tracePage', {id:'t', size:1})).content[0].text);
  await call('tracePage', {id:'t', size:1, cursor:page.cursor});
  assert.equal(calls.at(-1).label, 'two');

  // Nothing is sent when a request or cursor belongs to a connection that is not active.
  const count = calls.length;
  assert.match((await call('tracePage', {id:'t', size:1, cursor:stalePage.cursor})).content[0].text, /no longer active/);
  for (const [tool, args] of [['inspect', {resource:'health'}], ['manageRule', {operation:'disable', id:'r'}]]) {
    const refused = await call(tool, {...args, connection:'prod'});
    assert.equal(refused.isError, true);
    assert.match(refused.content[0].text, /active connection is "clone", not "prod"/);
  }
  assert.equal(calls.length, count);

  // A failure says which cluster it came from.
  failing = 'two';
  const failed = await call('inspect', {resource:'health'});
  failing = undefined;
  assert.equal(failed.isError, true);
  assert.match(failed.content[0].text, /HTTP 401[^]*Connection: clone\./);

  const shown = JSON.parse((await call('listConnections')).content[0].text);
  assert.deepEqual(shown.connections.filter(c => c.active).map(c => c.name), ['clone']);
  assert.doesNotMatch(JSON.stringify(shown), /key-|kb-/);

  // The active connection cannot be removed while others exist.
  const kept = readFileSync(file, 'utf8');
  assert.equal((await setup(['remove', 'clone'])).status, 1);
  assert.equal(readFileSync(file, 'utf8'), kept);

  // Several connections without an active one are refused. The former key is still read and is replaced on save.
  const {activeConnection, ...unset} = read();
  writeFileSync(file, JSON.stringify(unset));
  assert.match((await call('inspect', {resource:'health'})).content[0].text, /No active connection/);
  writeFileSync(file, JSON.stringify({...unset, defaultConnection:'prod'}));
  await call('inspect', {resource:'health'});
  assert.equal(calls.at(-1).label, 'one');
  await ok(['use', 'prod']);
  assert.equal(read().activeConnection, 'prod');
  assert.equal(read().defaultConnection, undefined);

  // Adding to a file whose only entry is implicitly active does not change which one is active.
  writeFileSync(file, JSON.stringify({connections:{prod:unset.connections.prod}}));
  await ok(['init', 'second']);
  assert.equal(read().activeConnection, 'prod');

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
