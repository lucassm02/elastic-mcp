import {createHash, randomUUID} from 'node:crypto';
import {existsSync, mkdirSync, readFileSync, readdirSync, renameSync, rmSync, statSync, writeFileSync} from 'node:fs';
import {homedir} from 'node:os';
import {join, resolve} from 'node:path';
import {es, kibana, kibanaRequest, setting, activeConnection} from './elastic.mjs';
import {changes, digest, requireWriteAccess, systemKeys, without} from './maintenance.mjs';
import {resolveTargets} from './storage.mjs';

export const backupRoot = () => join(homedir(), '.elastic-mcp-backups');
const isObject = v => !!v && typeof v === 'object' && !Array.isArray(v);
// Integers above 2^53 lose digits in JavaScript, which would alter a definition without notice. They are kept as source text.
const parseExact = text => JSON.parse(text, (key, value, context) => typeof value === 'number' && Number.isInteger(value) && !Number.isSafeInteger(value) ? JSON.rawJSON(context.source) : value);
const readExact = async path => parseExact(await es('GET', path, undefined, {raw:true}));
const byName = rows => new Map(rows.map(([name, definition]) => [name, without(definition, [...systemKeys, 'deprecated'])]));
const batches = (items, size) => Array.from({length:Math.ceil(items.length / size)}, (_, i) => items.slice(i * size, (i + 1) * size));
const pause = ms => new Promise(done => setTimeout(done, ms));

// Assigned by Elasticsearch when an index is created, and refused when sent back.
const generatedSettings = ['uuid','creation_date','version','provided_name','history','resize','history_uuid'];
async function standaloneIndices() {
  const names = [...(await resolveTargets('*')).values()].filter(t => !t.dataStream && !t.index.startsWith('.')).map(t => t.index);
  const rows = [];
  for (const batch of batches(names, 20)) {
    const found = await readExact('/' + batch.map(encodeURIComponent).join(','));
    for (const [name, {settings, mappings, aliases}] of Object.entries(found)) rows.push([name, {settings:{index:without(settings?.index ?? {}, generatedSettings)}, mappings, aliases}]);
  }
  return new Map(rows);
}
// In the order they must be restored: templates refer to policies, pipelines and component templates.
const definitions = {
  ilm_policies:{read:async () => byName(Object.entries(await readExact('/_ilm/policy')).map(([name, {policy}]) => [name, policy])),
    write:(name, policy) => es('PUT', '/_ilm/policy/' + name, {policy})},
  ingest_pipelines:{read:async () => byName(Object.entries(await readExact('/_ingest/pipeline'))),
    write:(name, body) => es('PUT', '/_ingest/pipeline/' + name, body)},
  component_templates:{read:async () => byName((await readExact('/_component_template')).component_templates.map(t => [t.name, t.component_template])),
    write:(name, body) => es('PUT', '/_component_template/' + name, body)},
  index_templates:{read:async () => byName((await readExact('/_index_template')).index_templates.map(t => [t.name, t.index_template])),
    write:(name, body) => es('PUT', '/_index_template/' + name, body)},
  legacy_templates:{read:async () => byName(Object.entries(await readExact('/_template'))),
    write:(name, body) => es('PUT', '/_template/' + name, body)},
  indices:{read:standaloneIndices, write:(name, {settings, ...body}) =>
    // Without a policy, a restored index is not deleted because of its age. The null also stops a matching template from adding one.
    es('PUT', '/' + name, {...body, settings:{index:{...settings.index, lifecycle:{name:null}}}})}
};
export const sections = [...Object.keys(definitions), 'spaces', 'kibana'];
// Empty indices would get in the way of restoring their data, so they are created only on request.
const defaultSections = sections.filter(s => s !== 'indices');

function checkSections(chosen) {
  if (!Array.isArray(chosen) || !chosen.length || chosen.some(s => !sections.includes(s))) throw Error('Choose sections from: ' + sections.join(', '));
}

// Data views and saved searches come first, because an import checks that they exist.
const savedTypes = ['index-pattern','tag','query','search','event-annotation-group','visualization','lens','map','links','dashboard','canvas-workpad'];
const objectTypes = [...savedTypes, 'action', 'alert'];
const objectKey = o => o.type + '/' + o.id;
async function listPages(space, path, rows) {
  const found = [];
  for (let page = 1; ; page++) {
    const answer = await kibanaRequest(space, 'GET', path + 'page=' + page + '&per_page=100');
    if (answer.total > 10000) throw Error('More than 10000 objects of one kind in space ' + space + '. Kibana cannot list them all.');
    const batch = rows(answer);
    found.push(...batch);
    if (!batch.length || page * 100 >= answer.total) return found;
  }
}
// Objects managed by Elastic are left out: integrations install them again, and there can be hundreds.
async function listObjects(space) {
  const found = [];
  for (const type of savedTypes) found.push(...await listPages(space, '/api/saved_objects/_find?type=' + type + '&fields=title&fields=name&', a => a.saved_objects));
  for (const c of await kibana({resource:'connectors', space})) if (!c.is_preconfigured && !c.is_system_action) found.push({type:'action', id:c.id});
  for (const rule of await listPages(space, '/api/alerting/rules/_find?', a => a.data)) found.push({type:'alert', id:rule.id});
  return {objects:found.filter(o => !o.managed).map(({type, id}) => ({type, id})), managed:found.filter(o => o.managed).length};
}
// An export builds every requested object in Kibana's memory. A single export of a whole space can crash a small
// instance, so batches are small, run one at a time, and the first failure stops the export instead of retrying.
async function exportObjects(space, objects) {
  const lines = [];
  for (const batch of batches(objects, 20)) {
    if (lines.length) await pause(200);
    const text = await kibanaRequest(space, 'POST', '/api/saved_objects/_export', {objects:batch, includeReferencesDeep:false, excludeExportDetails:false}, {raw:true});
    const own = text.split('\n').filter(Boolean);
    const details = own.length ? JSON.parse(own.pop()) : {};
    if (details.exportedCount !== own.length) throw Error('The Kibana export of space ' + space + ' ended early.');
    if (own.length < batch.length) throw Error('Kibana left out ' + (batch.length - own.length) + ' of ' + batch.length + ' objects of space ' + space + '. The identity may lack a privilege, or an object was deleted meanwhile.');
    lines.push(...own);
  }
  return lines;
}
const readSpaces = async () => new Map((await kibana({resource:'spaces'})).map(s => [s.id, without(s, ['_reserved'])]));

// Names may hold characters that Windows does not accept, and may differ only in case. The file also holds the exact name.
function fileName(name, used) {
  let file = encodeURIComponent(name).replace(/[*']/g, c => '%' + c.charCodeAt(0).toString(16).toUpperCase()).replace(/\.$/, '%2E');
  if (/^(con|prn|aux|nul|com\d|lpt\d)(\.|$)/i.test(file)) file = '_' + file;
  if (file.length > 180 || used.has(file.toLowerCase())) file = file.slice(0, 160) + '-' + createHash('sha256').update(name).digest('hex').slice(0, 12);
  used.add(file.toLowerCase());
  return file + '.json';
}
const checksum = data => createHash('sha256').update(data).digest('hex');

export async function createBackup({directory = backupRoot(), only = sections, progress = () => {}} = {}) {
  checkSections(only);
  const connection = activeConnection(), createdAt = new Date().toISOString();
  const root = await es('GET', '/');
  const id = connection + '-' + createdAt.replace(/[-:.]/g, '');
  const target = join(resolve(directory), id);
  if (existsSync(target)) throw Error('A backup named ' + id + ' already exists. Try again.');
  // Built under another name, so that an interrupted backup is never taken for a complete one.
  const partial = target + '.partial-' + randomUUID().slice(0, 8);
  mkdirSync(partial, {recursive:true, mode:0o700});
  const files = {}, counts = {}, problems = [], notes = [];
  const save = (folder, file, data) => {
    mkdirSync(join(partial, folder), {recursive:true, mode:0o700});
    writeFileSync(join(partial, folder, file), data, {mode:0o600, flag:'wx'});
    files[folder + '/' + file] = {bytes:Buffer.byteLength(data), sha256:checksum(data)};
  };
  const attempt = async (section, run) => {
    try { await run(); progress(section, counts[section]); }
    catch (err) { problems.push({section, error:err.message}); progress(section, 'FAILED: ' + err.message); }
  };
  const store = (section, items) => {
    const used = new Set();
    for (const [name, definition] of items) {
      save(section, fileName(name, used), JSON.stringify({name, definition}, null, 2) + '\n');
    }
    counts[section] = items.size;
  };
  try {
    for (const [section, {read}] of Object.entries(definitions).filter(([s]) => only.includes(s))) await attempt(section, async () => store(section, await read()));
    const inKibana = only.includes('spaces') || only.includes('kibana');
    if (inKibana && !setting('KIBANA_URL')) notes.push('KIBANA_URL is not configured, so Kibana was not included.');
    else if (inKibana) {
      let spaces = new Map();
      await attempt('spaces', async () => store('spaces', spaces = await readSpaces()));
      if (spaces.size && only.includes('kibana')) await attempt('kibana', async () => {
        let managed = 0;
        counts.kibana = 0;
        for (const space of spaces.keys()) {
          const found = await listObjects(space);
          const lines = await exportObjects(space, found.objects);
          managed += found.managed;
          counts.kibana += lines.length;
          save('kibana', space + '.ndjson', lines.map(line => line + '\n').join(''));
        }
        if (managed) notes.push(managed + ' Kibana objects managed by Elastic were left out. Integrations install them again.');
        notes.push('Connector secrets and rule API keys are not part of a Kibana export.');
      });
    }
    const manifest = {format:1, kind:'configuration', id, createdAt, connection, sections:only, complete:!problems.length,
      cluster:{name:root.cluster_name, uuid:root.cluster_uuid, version:root.version.number}, counts, problems, notes, files};
    writeFileSync(join(partial, 'manifest.json'), JSON.stringify(manifest, null, 2) + '\n', {mode:0o600, flag:'wx'});
    renameSync(partial, target);
    return {...without(manifest, ['files']), path:target, bytes:Object.values(files).reduce((n, f) => n + f.bytes, 0)};
  } catch (err) {
    rmSync(partial, {recursive:true, force:true});
    throw err;
  }
}

function manifestOf(path) {
  let manifest;
  try { manifest = JSON.parse(readFileSync(join(path, 'manifest.json'), 'utf8')); }
  catch { throw Error('No readable backup in ' + path); }
  if (manifest.format !== 1 || manifest.kind !== 'configuration' || !isObject(manifest.files)) throw Error('Unsupported backup format in ' + path);
  return manifest;
}
export function listBackups(directory = backupRoot()) {
  if (!existsSync(directory)) return {directory, backups:[]};
  const backups = [];
  for (const entry of readdirSync(directory, {withFileTypes:true})) {
    if (!entry.isDirectory() || entry.name.includes('.partial-')) continue;
    try {
      const {files, ...manifest} = manifestOf(join(directory, entry.name));
      backups.push({...manifest, id:entry.name, bytes:Object.values(files).reduce((n, f) => n + f.bytes, 0)});
    } catch (err) { backups.push({id:entry.name, error:err.message}); }
  }
  return {directory, backups:backups.sort((a, b) => String(b.createdAt ?? '').localeCompare(String(a.createdAt ?? '')))};
}
export function backupPath(id) {
  if (typeof id !== 'string' || !/^[\w-]+$/.test(id)) throw Error('Pass the id of a backup, as returned by list.');
  return join(backupRoot(), id);
}
// Reads only files named in the manifest, and only when their content still matches it.
function load(path) {
  const manifest = manifestOf(path), content = new Map(), damaged = [];
  for (const [file, {sha256}] of Object.entries(manifest.files)) {
    if (!/^[a-z_]+\/[^/\\]+$/.test(file) || file.includes('/..')) throw Error('The manifest names a file outside the backup: ' + file);
    let data;
    try { if (statSync(join(path, file)).isFile()) data = readFileSync(join(path, file)); } catch {}
    if (!data) damaged.push({file, problem:'missing'});
    else if (checksum(data) !== sha256) damaged.push({file, problem:'changed'});
    else content.set(file, data.toString('utf8'));
  }
  return {manifest, content, damaged};
}
export function verifyBackup(path) {
  const {manifest, content, damaged} = load(path);
  return {id:manifest.id, intact:!damaged.length, complete:manifest.complete, checkedFiles:content.size + damaged.length, damaged, problems:manifest.problems};
}

// Fields that Kibana changes on its own, or resets on export.
const volatileObject = ['updated_at','created_at','updated_by','created_by','version','coreMigrationVersion','typeMigrationVersion','managed','namespaces','originId','sort'];
const volatileRule = ['enabled','apiKey','apiKeyOwner','apiKeyCreatedByUser','executionStatus','monitoring','lastRun','nextRun','running','scheduledTaskId',
  'updatedAt','updatedBy','createdAt','createdBy','revision','meta','muteAll','mutedInstanceIds','snoozeSchedule'];
const comparable = object => ({...without(object, volatileObject),
  attributes:without(object.attributes ?? {}, object.type === 'alert' ? volatileRule : object.type === 'action' ? ['isMissingSecrets'] : []),
  references:[...(object.references ?? [])].sort((a, b) => (a.type + a.id + a.name).localeCompare(b.type + b.id + b.name))});

function glob(pattern) {
  const expression = new RegExp('^' + pattern.split('*').map(p => p.replace(/[.+?^${}()|[\]\\]/g, '\\$&')).join('.*') + '$', 'i');
  return (...names) => names.some(name => name && expression.test(name));
}
const isManaged = (name, definition) => name.startsWith('.') || definition?._meta?.managed === true;
const older = (a, b) => {
  const [x, y] = [a, b].map(v => v.split('.').map(Number));
  return x[0] !== y[0] ? x[0] < y[0] : x[1] < y[1];
};

// Compares a backup with the active connection. Reads only.
export async function planRestore(path, {only, name, overwrite = false, includeManaged = false} = {}) {
  const {manifest, content, damaged} = load(path);
  if (damaged.length) throw Error('The backup is damaged and was not used: ' + damaged.slice(0, 5).map(d => d.file + ' ' + d.problem).join(', ') + '.');
  const chosen = only ?? defaultSections;
  checkSections(chosen);
  if (name !== undefined && (typeof name !== 'string' || !name)) throw Error('name must be a name or a pattern with *.');
  const wanted = name === undefined ? () => true : glob(name);
  const root = await es('GET', '/');
  const target = {connection:activeConnection(), name:root.cluster_name, uuid:root.cluster_uuid, version:root.version.number};
  if (older(target.version, manifest.cluster.version)) throw Error('This cluster runs ' + target.version + ' and the backup came from ' + manifest.cluster.version + '. Restore to the same version or a later one.');

  const items = [], warnings = [];
  const add = (item, current, proposed, reason) => {
    const base = {...item, proposed, state:digest(current)};
    if (current === null) items.push({...base, status:reason ? 'kept' : 'create', reason});
    else {
      const changed = changes(current, proposed);
      const refusal = reason ?? item.fixed;
      if (!changed.length) items.push({...base, status:'unchanged'});
      else items.push({...base, changedPaths:changed.map(c => c.path), ...(refusal ? {status:'kept', reason:refusal} : overwrite ? {status:'overwrite'} : {status:'kept', reason:'it differs, and overwrite is off'})});
    }
  };
  const saved = section => [...content].filter(([file]) => file.startsWith(section + '/')).map(([, text]) => parseExact(text));
  for (const section of chosen.filter(s => definitions[s] || s === 'spaces')) {
    const own = saved(section).filter(i => wanted(i.name));
    if (!own.length) continue;
    const current = section === 'spaces' ? await readSpaces() : await definitions[section].read();
    for (const {name:itemName, definition} of own) add({section, name:itemName, ...(['indices','spaces'].includes(section) && {fixed:'an existing ' + (section === 'spaces' ? 'space' : 'index') + ' is never changed'})},
      current.get(itemName) ?? null, definition, !includeManaged && definitions[section] && isManaged(itemName, definition) ? 'managed by Elastic' : undefined);
  }
  if (chosen.includes('kibana')) {
    let spaces;
    for (const [file, text] of content) {
      if (!file.startsWith('kibana/')) continue;
      const space = file.slice('kibana/'.length, -'.ndjson'.length);
      const rows = text.split('\n').filter(Boolean).map(line => ({line, object:parseExact(line)}))
        .filter(({object}) => wanted(objectKey(object), object.attributes?.title, object.attributes?.name));
      if (!rows.length) continue;
      spaces ??= await readSpaces();
      let current = new Map();
      if (spaces.has(space)) {
        const present = new Set((await listObjects(space)).objects.map(objectKey));
        const shared = rows.map(r => r.object).filter(o => present.has(objectKey(o))).map(({type, id}) => ({type, id}));
        current = new Map((await exportObjects(space, shared)).map(line => parseExact(line)).map(o => [objectKey(o), o]));
      }
      for (const {line, object} of rows) {
        const found = current.get(objectKey(object));
        add({section:'kibana', space, name:objectKey(object), title:object.attributes?.title ?? object.attributes?.name, line,
          ...(object.type === 'action' && {fixed:'replacing a connector would erase its secrets'})}, found ? comparable(found) : null, comparable(object));
      }
    }
  }
  if (!manifest.complete) warnings.push('The backup is incomplete: ' + manifest.problems.map(p => p.section + ' (' + p.error + ')').join('; '));
  const writing = items.filter(i => ['create','overwrite'].includes(i.status));
  const ofType = (type, status) => writing.some(i => i.section === 'kibana' && i.name.startsWith(type + '/') && (!status || i.status === status));
  if (ofType('action')) warnings.push('Restored connectors have no secrets. Enter them again in Kibana.');
  if (ofType('alert')) warnings.push('Restored rules start disabled. Enable them in Kibana after checking their connectors.' + (ofType('alert', 'overwrite') ? ' This also disables the rules being overwritten.' : ''));
  if (writing.some(i => i.section === 'ilm_policies' && i.status === 'overwrite' && i.proposed.phases?.delete)) warnings.push('An overwritten ILM policy has a delete phase. Indices older than its age can be deleted soon after the restore.');
  if (writing.some(i => i.section === 'ingest_pipelines' && i.status === 'overwrite')) warnings.push('Overwritten pipelines apply to every document indexed from then on.');
  if (writing.some(i => i.section === 'indices')) warnings.push('Indices are created empty and without their ILM policy.');
  return {backup:{id:manifest.id, createdAt:manifest.createdAt, cluster:manifest.cluster}, target, sameCluster:target.uuid === manifest.cluster.uuid, warnings, items};
}

// Names and changed paths only. Definitions can hold credentials.
export function summarizePlan({items, ...plan}, limit = 50) {
  const summary = {};
  for (const {section, status} of items) {
    summary[section] ??= {create:0, overwrite:0, kept:0, unchanged:0};
    summary[section][status]++;
  }
  const listed = items.filter(i => i.status !== 'unchanged' && i.reason !== 'managed by Elastic');
  return {...plan, summary, managedKept:items.filter(i => i.reason === 'managed by Elastic').length,
    changes:listed.slice(0, limit).map(({section, space, name, title, status, reason, changedPaths}) => ({section, space, name, title, status, reason,
      ...(changedPaths && {changedPaths:changedPaths.slice(0, 10), changedPathCount:changedPaths.length})})), changesTotal:listed.length, truncated:listed.length > limit};
}

const writable = plan => plan.items.filter(i => ['create','overwrite'].includes(i.status));
export function checkRestoreAccess(plan) {
  const items = writable(plan), inKibana = i => ['spaces','kibana'].includes(i.section);
  if (items.some(i => !inKibana(i))) requireWriteAccess('restore');
  const access = setting('KIBANA_WRITE_ACCESS') ?? 'read';
  if (items.some(inKibana) && access !== 'all') throw Error('Restoring to Kibana requires KIBANA_WRITE_ACCESS=all in the connection. Current setting: ' + access + '.');
}
async function importObjects(space, items, overwrite) {
  const form = new FormData();
  form.append('file', new Blob([items.map(i => i.line + '\n').join('')], {type:'application/ndjson'}), 'import.ndjson');
  const answer = await kibanaRequest(space, 'POST', '/api/saved_objects/_import?overwrite=' + overwrite, form);
  const failed = new Map((answer.errors ?? []).map(e => [objectKey(e), e.error?.type ?? 'unknown error']));
  if (!answer.success && !failed.size) throw Error('Kibana refused the import.');
  return failed;
}
// Applies a plan the user approved. Everything is compared again first, and what changed meanwhile is left alone.
export async function applyRestore(path, options, approved, {progress = () => {}, directory} = {}) {
  checkRestoreAccess(approved);
  const plan = await planRestore(path, options);
  if (plan.target.uuid !== approved.target.uuid || plan.target.connection !== approved.target.connection) throw Error('The target cluster changed since the plan. Nothing was changed.');
  const itemKey = i => JSON.stringify([i.section, i.space, i.name]);
  const fresh = new Map(plan.items.map(i => [itemKey(i), i]));
  const applied = [], failed = [], ready = [];
  const fail = (item, error) => { failed.push({section:item.section, space:item.space, name:item.name, error}); progress(item, error); };
  const done = item => { applied.push({section:item.section, space:item.space, name:item.name, status:item.status}); progress(item); };
  for (const item of writable(approved)) {
    const now = fresh.get(itemKey(item));
    if (now?.state !== item.state || now.status !== item.status || digest(now.proposed) !== digest(item.proposed)) fail(item, 'it changed since the plan, so it was left alone');
    else ready.push(now);
  }
  let safety;
  if (ready.some(i => i.status === 'overwrite')) {
    safety = await createBackup({directory, only:[...new Set(ready.filter(i => i.status === 'overwrite').map(i => i.section))]});
    if (!safety.complete) throw Error('The current configuration could not be saved first, so nothing was changed: ' + safety.problems.map(p => p.section + ' (' + p.error + ')').join('; '));
  }
  for (const section of [...Object.keys(definitions), 'spaces']) for (const item of ready.filter(i => i.section === section)) {
    try {
      if (section === 'spaces') await kibanaRequest('default', 'POST', '/api/spaces/space', item.proposed);
      else await definitions[section].write(encodeURIComponent(item.name), item.proposed);
      done(item);
    } catch (err) { fail(item, err.message); }
  }
  const order = item => objectTypes.indexOf(item.name.split('/')[0]);
  const objects = ready.filter(i => i.section === 'kibana').sort((a, b) => order(a) - order(b));
  const spaces = objects.length ? await readSpaces() : new Map();
  let stopped;
  for (const space of new Set(objects.map(i => i.space))) for (const type of new Set(objects.map(order))) for (const status of ['create','overwrite']) {
    for (const batch of batches(objects.filter(i => i.space === space && order(i) === type && i.status === status), 20)) {
      let errors = new Map(), problem = stopped ?? (spaces.has(space) ? undefined : 'space ' + space + ' does not exist');
      if (!problem) {
        try { errors = await importObjects(space, batch, status === 'overwrite'); }
        catch (err) {
          problem = err.message;
          // An overloaded Kibana must not receive the remaining batches.
          if (!err.status || err.status === 429 || err.status >= 500) stopped = 'not sent, because Kibana failed on an earlier batch';
        }
        await pause(200);
      }
      for (const item of batch) if (problem ?? errors.get(item.name)) fail(item, problem ?? errors.get(item.name)); else done(item);
    }
  }
  return {target:plan.target, applied, failed, ...(safety && {previousConfiguration:safety.path})};
}

// The MCP tool never writes to the cluster. Restoring is done in the terminal, where the user confirms it.
export async function configBackup({operation, backup, only, name, overwrite, includeManaged, limit = 50}) {
  if (operation === 'create') return createBackup({only});
  if (operation === 'list') return listBackups();
  if (operation === 'verify') return verifyBackup(backupPath(backup));
  if (operation !== 'compare') throw Error('Choose create, list, verify or compare.');
  if (!Number.isInteger(limit) || limit < 1 || limit > 500) throw Error('limit must be between 1 and 500.');
  return {...summarizePlan(await planRestore(backupPath(backup), {only, name, overwrite, includeManaged}), limit),
    next:'Nothing was changed. To restore, the user runs in a terminal: elastic-mcp restore ' + backup};
}
