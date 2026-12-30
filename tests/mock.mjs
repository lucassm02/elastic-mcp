// Shared by the suites below: a loopback Elasticsearch and a home directory with no user configuration.
import http from 'node:http';
import {spawn} from 'node:child_process';
import {mkdtempSync, rmSync} from 'node:fs';
import {tmpdir} from 'node:os';
import {join} from 'node:path';
import {once} from 'node:events';
import {createInterface} from 'node:readline';
import {fileURLToPath} from 'node:url';

export async function mockCluster(answer) {
  const home = mkdtempSync(join(tmpdir(), 'elastic-mcp-test-'));
  const calls = [];
  const server = http.createServer(async (req, res) => {
    let input = '';
    for await (const part of req) input += part;
    const url = new URL(req.url, 'http://mock');
    const call = {method:req.method, url:req.url, path:decodeURIComponent(url.pathname), text:input, params:url.searchParams, body:!input ? undefined : /json/.test(req.headers['content-type']) ? JSON.parse(input) : input, req, res};
    calls.push(call);
    const result = await answer(call);
    if (res.destroyed) return;
    if (Number.isInteger(result?.status)) { res.writeHead(result.status); res.end(JSON.stringify(result.json ?? {})); return; }
    res.end(typeof result === 'string' ? result : JSON.stringify(result ?? {ok:true}));
  });
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  const url = 'http://127.0.0.1:' + server.address().port;
  const env = {PATH:process.env.PATH, SystemRoot:process.env.SystemRoot, HOME:home, USERPROFILE:home,
    ELASTIC_MCP_CONFIG:join(home, 'config.json'), ELASTICSEARCH_URL:url, ELASTICSEARCH_API_KEY:'mock-secret-key'};
  // Applies to modules imported in this process as well.
  for (const key of Object.keys(process.env)) if (/^(ELASTIC|KIBANA|MASK_|APM_INDICES|DISPLAY_TIME_ZONE)/.test(key)) delete process.env[key];
  Object.assign(process.env, env);
  return {url, env, home, calls, close() { server.closeAllConnections(); server.close(); rmSync(home, {recursive:true, force:true}); }};
}

export function mcpServer(env) {
  const child = spawn(process.execPath, [fileURLToPath(new URL('../server.mjs', import.meta.url))], {env, stdio:['pipe','pipe','inherit']});
  const lines = createInterface({input:child.stdout})[Symbol.asyncIterator]();
  let id = 0;
  const rpc = async (method, params) => {
    child.stdin.write(JSON.stringify({jsonrpc:'2.0', id:++id, method, params}) + '\n');
    return JSON.parse((await lines.next()).value).result;
  };
  const raw = (name, args = {}) => rpc('tools/call', {name, arguments:args});
  return {rpc, raw, close:() => child.stdin.end(), async call(name, args) {
    const result = await raw(name, args);
    if (result.isError) throw Error(result.content[0].text);
    return {data:JSON.parse(result.content[0].text), note:result.content[1].text};
  }};
}
