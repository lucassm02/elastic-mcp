import { AsyncLocalStorage } from 'node:async_hooks';
import { readFileSync, existsSync } from 'node:fs';
import { homedir } from 'node:os';
import { join } from 'node:path';

// The configuration file lives outside the package and is read again for each tool call.
export function configPath() {
  const defaultFile = join(homedir(), '.elastic-mcp.json');
  const legacyFiles = ['.elastic-code-mode.json', '.elastic-reader.json'].map(name => join(homedir(), name));
  return process.env.ELASTIC_MCP_CONFIG || process.env.ELASTIC_CODE_MODE_CONFIG || process.env.ELASTIC_READER_CONFIG ||
    [defaultFile, ...legacyFiles].find(existsSync) || defaultFile;
}
export const isObject = value => !!value && typeof value === 'object' && !Array.isArray(value);
export const namePattern = /^[a-zA-Z0-9_-]+$/;

export function readConfig(file = configPath()) {
  if (!existsSync(file)) return {};
  let config;
  // Parser messages quote the source text, which holds credentials.
  try { config = JSON.parse(readFileSync(file, 'utf8').replace(/^\uFEFF/, '')); }
  catch (err) { throw Error('Could not read ' + file + (err.code ? ' (' + err.code + ').' : ': invalid JSON.')); }
  if (!isObject(config)) throw Error(file + ' must contain a JSON object.');
  if (config.connections !== undefined && (!isObject(config.connections) ||
      !Object.entries(config.connections).every(([name, value]) => namePattern.test(name) && isObject(value)))) {
    throw Error('"connections" in ' + file + ' must map names (letters, digits, _ and -) to objects.');
  }
  // Files written before activeConnection existed used defaultConnection.
  const {defaultConnection, ...current} = config;
  if (defaultConnection !== undefined) current.activeConnection ??= defaultConnection;
  return current;
}

// A file without "connections" is a single connection named "default".
export const connectionNames = config => config.connections ? Object.keys(config.connections) : ['default'];
// Exactly one connection is active, and the file says which. Every tool uses it.
export function activeName(config) {
  const names = connectionNames(config);
  return (config.connections && config.activeConnection) || (names.length === 1 ? names[0] : undefined);
}

function select(requested) {
  const config = readConfig();
  const names = connectionNames(config);
  const name = requested ?? activeName(config);
  if (!names.includes(name)) {
    const available = names.join(', ') || 'none';
    throw Error(name === undefined ? 'No active connection. Set activeConnection in ' + configPath() + '. Available: ' + available
      : 'Unknown connection "' + name + '". Available: ' + available);
  }
  return {name, config};
}

const context = new AsyncLocalStorage();
export const withConnection = (name, fn) => context.run(select(name), fn);
export const activeConnection = () => (context.getStore() ?? select()).name;

// With named connections, URLs, credentials and permissions come only from the selected entry,
// so a value meant for one cluster is never sent to another.
function lookup({name, config}, key) {
  if (!config.connections) return process.env[key] ?? config[key];
  const own = config.connections[name]?.[key];
  return key === 'APM_INDICES' ? process.env[key] ?? own ?? config[key] : own;
}
export function setting(key) {
  if (key === 'DISPLAY_TIME_ZONE') {
    const store = context.getStore();
    return process.env[key] ?? store?.config.connections?.[store.name]?.[key] ?? readConfig()[key];
  }
  return lookup(context.getStore() ?? select(), key);
}

export function serviceUrl(value) {
  let url;
  try { url = new URL(value); }
  catch { throw Error('Informe uma URL válida, como https://elastic.example.com:9200.'); }
  if (url.username || url.password || url.search || url.hash) throw Error('Use uma URL base sem credenciais, query ou fragmento.');
  if (url.protocol !== 'https:' && !(url.protocol === 'http:' && ['localhost','127.0.0.1','[::1]'].includes(url.hostname))) {
    throw Error('Use HTTPS para conexões remotas.');
  }
  return url;
}

// Never returns credentials.
export function listConnections() {
  const config = readConfig();
  const active = activeName(config);
  const publicUrl = value => {
    try { const url = new URL(value); return url.origin + url.pathname.replace(/\/$/, ''); }
    catch { return null; }
  };
  return {file:configPath(), connections:connectionNames(config).map(name => {
    const get = key => lookup({name, config}, key);
    return {name, active:name === active, elasticsearchUrl:publicUrl(get('ELASTICSEARCH_URL')), kibanaUrl:publicUrl(get('KIBANA_URL')),
      space:get('KIBANA_SPACE') || 'default', writeAccess:get('KIBANA_WRITE_ACCESS') ?? 'read',
      elasticsearchWriteAccess:get('ELASTICSEARCH_WRITE_ACCESS') ?? 'read'};
  })};
}
