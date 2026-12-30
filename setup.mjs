#!/usr/bin/env node
import { writeFileSync, renameSync, rmSync, mkdirSync, realpathSync, existsSync } from 'node:fs';
import { dirname, resolve } from 'node:path';
import { createInterface } from 'node:readline';
import { Writable } from 'node:stream';
import { randomUUID } from 'node:crypto';
import { configPath, readConfig, connectionNames, activeName, namePattern, serviceUrl, withConnection, listConnections } from './config.mjs';
import { es, kibana } from './elastic.mjs';

const usage = `Usage: elastic-mcp [command]

  add [name]           Ask for URLs and credentials in the terminal (default command)
  init [name]          Create the entry with empty values, to fill in with an editor
  import <name> <file> Add a single-connection JSON file as a named connection
  list                 Show connections without credentials
  use <name>           Make this the active connection, the one every tool uses
  test [name]          Check authentication against Elasticsearch and Kibana
  remove <name>        Delete a connection`;

const file = configPath();

function save({activeConnection, ...rest}) {
  // The active connection goes first, where it is easy to see.
  const config = {...(activeConnection && {activeConnection}), ...rest};
  mkdirSync(dirname(file), {recursive:true});
  const target = existsSync(file) ? realpathSync(file) : file;
  const tmp = target + '.' + randomUUID();
  try {
    writeFileSync(tmp, JSON.stringify(config, null, 2) + '\n', {mode:0o600, flag:'wx'});
    renameSync(tmp, target);
  } finally { rmSync(tmp, {force:true}); }
}

function checkName(name) {
  if (!namePattern.test(name ?? '')) throw Error('Connection names use letters, digits, _ and -.');
  return name;
}
function existingName(config, name) {
  if (!connectionNames(config).includes(checkName(name))) throw Error('Unknown connection "' + name + '".');
  return name;
}

// Turns a single-connection file into named connections, keeping its values under currentName.
function named(config, currentName = 'default') {
  if (config.connections) return config;
  const {DISPLAY_TIME_ZONE, activeConnection, ...values} = config;
  const has = Object.keys(values).length > 0;
  return {...(has && {activeConnection:currentName}), ...(DISPLAY_TIME_ZONE && {DISPLAY_TIME_ZONE}),
    connections:has ? {[currentName]:values} : {}};
}
function put(config, name, values) {
  const active = activeName(config);
  config.connections[name] = values;
  config.activeConnection = Object.hasOwn(config.connections, active ?? '') ? active : name;
  return config;
}

function sameUrl(a, b) {
  try { return new URL(a).href.replace(/\/$/, '') === new URL(b).href.replace(/\/$/, ''); }
  catch { return a === b; }
}

function terminal() {
  let muted = false;
  const output = new Writable({write(chunk, encoding, done) {
    if (!muted) process.stdout.write(chunk, encoding);
    done();
  }});
  const rl = createInterface({input:process.stdin, output, terminal:!!process.stdin.isTTY});
  rl.on('SIGINT', () => { process.stdout.write('\nCancelled. Nothing was saved.\n'); process.exit(130); });
  const lines = rl[Symbol.asyncIterator]();
  async function ask(label, {secret = false, current} = {}) {
    const hint = current ? (secret ? ' [Enter keeps the saved value, - clears]' : ' [' + current + ']') : '';
    // Setting the prompt lets readline redraw the label while the line is edited.
    if (process.stdin.isTTY) {
      rl.setPrompt(label + hint + ': ');
      rl.prompt();
    } else process.stdout.write(label + hint + ': ');
    muted = secret;
    const next = await lines.next();
    muted = false;
    if (secret) process.stdout.write('\n');
    if (next.done) throw Error('Input ended. Nothing was saved.');
    const answer = next.value.trim();
    if (answer === '-') return '';
    return answer || current || '';
  }
  // Repeats the question until check accepts the answer.
  async function askValid(label, options, check) {
    for (;;) {
      const answer = await ask(label, options);
      try { check(answer); return answer; }
      catch (err) {
        if (!process.stdin.isTTY) throw err;
        console.log(err.message);
      }
    }
  }
  return {ask, askValid, close:() => rl.close()};
}

async function add(requested) {
  let config = readConfig();
  const {ask, askValid, close} = terminal();
  try {
    console.log('Configuration file: ' + file);
    const name = requested ? checkName(requested)
      : await askValid('Connection name', {current:activeName(config) ?? 'default'}, checkName);
    if (!config.connections && Object.keys(config).length) {
      const current = await askValid('Name for the connection already in this file', {current:'default'}, checkName);
      config = named(config, current);
    }
    config = named(config);
    const values = {...config.connections[name]};
    const set = (key, value) => { if (value) values[key] = value; else delete values[key]; };

    for (const service of ['ELASTICSEARCH', 'KIBANA']) {
      const label = service === 'KIBANA' ? 'Kibana' : 'Elasticsearch';
      const optional = service === 'KIBANA' ? ' (empty to skip)' : '';
      const previousUrl = values[service + '_URL'];
      set(service + '_URL', await askValid(label + ' URL' + optional, {current:values[service + '_URL']},
        value => { if (value || service === 'ELASTICSEARCH') serviceUrl(value); }));
      // Saved credentials belong to the previous address and must not reach another one.
      if (previousUrl && !sameUrl(previousUrl, values[service + '_URL'])) {
        const saved = ['_API_KEY', '_USER', '_PASSWORD'].map(suffix => service + suffix).filter(key => values[key]);
        for (const key of saved) delete values[key];
        if (saved.length) console.log(label + ' URL changed. Enter its credentials again.');
        // Permission to change one cluster must not carry over to another.
        if (service === 'ELASTICSEARCH' && values.ELASTICSEARCH_WRITE_ACCESS) {
          delete values.ELASTICSEARCH_WRITE_ACCESS;
          console.log('ELASTICSEARCH_WRITE_ACCESS was removed. Add it to the file again if this cluster should accept writes.');
        }
      }
      if (!values[service + '_URL']) continue;
      set(service + '_API_KEY', await ask(label + ' API key (empty to use user and password)', {secret:true, current:values[service + '_API_KEY']}));
      if (values[service + '_API_KEY']) {
        delete values[service + '_USER'];
        delete values[service + '_PASSWORD'];
      } else {
        set(service + '_USER', await ask(label + ' user', {current:values[service + '_USER']}));
        set(service + '_PASSWORD', await ask(label + ' password', {secret:true, current:values[service + '_PASSWORD']}));
      }
    }
    if (values.KIBANA_URL) {
      set('KIBANA_SPACE', await ask('Kibana space', {current:values.KIBANA_SPACE ?? 'default'}));
      set('KIBANA_WRITE_ACCESS', await askValid('Kibana write access (read, rules, dashboards, all)',
        {current:values.KIBANA_WRITE_ACCESS ?? 'read'},
        value => { if (!['read','rules','dashboards','all'].includes(value)) throw Error('Choose read, rules, dashboards or all.'); }));
    }
    set('APM_INDICES', await ask('APM indices (empty for traces-apm*,apm-*,logs-*)', {current:values.APM_INDICES}));

    put(config, name, values);
    if (config.activeConnection !== name &&
        /^y(es)?$/i.test(await ask('Make "' + name + '" active? The active connection is "' + config.activeConnection + '" (y/N)'))) {
      config.activeConnection = name;
    }
    save(config);
    console.log('Saved connection "' + name + '" to ' + file + '. Active: ' + config.activeConnection);
    if (!/^n/i.test(await ask('Test it now? (Y/n)'))) await test(name);
  } finally { close(); }
}

function init(name = 'default') {
  checkName(name);
  const config = named(readConfig());
  if (Object.hasOwn(config.connections, name)) throw Error('Connection "' + name + '" already exists in ' + file);
  save(put(config, name, {
    ELASTICSEARCH_URL:'', ELASTICSEARCH_API_KEY:'', ELASTICSEARCH_WRITE_ACCESS:'read', KIBANA_URL:'', KIBANA_API_KEY:'',
    KIBANA_SPACE:'default', KIBANA_WRITE_ACCESS:'read'
  }));
  console.log('Added empty connection "' + name + '". Fill in the values in ' + file);
}

function importFile(name, source) {
  checkName(name);
  if (!source) throw Error('Usage: elastic-mcp import <name> <file>');
  if (!existsSync(source)) throw Error('File not found: ' + resolve(source));
  const {activeConnection, connections, DISPLAY_TIME_ZONE, ...values} = readConfig(resolve(source));
  if (connections) throw Error('Import a file that holds a single connection.');
  const config = named(readConfig());
  if (Object.hasOwn(config.connections, name)) throw Error('Connection "' + name + '" already exists.');
  save(put(config, name, values));
  console.log('Imported "' + name + '". The source file was left in place: ' + resolve(source));
}

function list() {
  const {connections} = listConnections();
  console.log(file);
  for (const c of connections) {
    console.log((c.active ? '* ' : '  ') + c.name + '  elasticsearch=' + (c.elasticsearchUrl ?? '-') +
      '  kibana=' + (c.kibanaUrl ?? '-') + '  space=' + c.space + '  write=' + c.writeAccess + '  es-write=' + c.elasticsearchWriteAccess);
  }
}

function use(name) {
  const config = readConfig();
  existingName(config, name);
  if (config.connections) save({...config, activeConnection:name});
  console.log('Active connection: ' + name);
}

function remove(name) {
  const config = readConfig();
  if (!config.connections) throw Error('This file holds a single connection. Edit or delete ' + file);
  existingName(config, name);
  const active = activeName(config);
  const others = Object.keys(config.connections).filter(other => other !== name);
  if (active === name && others.length) {
    throw Error('"' + name + '" is active. Activate another first with: elastic-mcp use <name>. Available: ' + others.join(', '));
  }
  delete config.connections[name];
  if (!others.length) delete config.activeConnection;
  save(config);
  console.log('Removed "' + name + '".');
}

async function test(name) {
  await withConnection(name, async () => {
    for (const [label, check] of [
      ['Elasticsearch', () => es('GET', '/_security/_authenticate')],
      ['Kibana', () => kibana({resource:'spaces'})]
    ]) {
      try { await check(); console.log(label + ': OK'); }
      catch (err) { console.log(label + ': ' + err.message); process.exitCode = 1; }
    }
  });
}

const [command = 'add', first, second] = process.argv.slice(2);
const commands = {add, init, list, use, remove, test, import:importFile};
if (['help', '-h', '--help'].includes(command)) console.log(usage);
else if (!Object.hasOwn(commands, command)) {
  console.error(usage);
  process.exitCode = 1;
} else {
  try { await commands[command](first, second); }
  catch (err) {
    console.error(err.message);
    process.exitCode = 1;
  }
}
