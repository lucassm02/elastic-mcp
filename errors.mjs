// Turns an Elasticsearch or Kibana error body into a short message that names the useful cause.
const clip = (value, max) => {
  const text = String(value).replace(/\s+/g, ' ').trim();
  return text.length > max ? text.slice(0, max) + '…' : text;
};
const list = value => Array.isArray(value) ? value : [];

function describe(cause) {
  if (!cause || typeof cause !== 'object') return '';
  const parts = [[cause.type, cause.reason].filter(Boolean).map(x => clip(x, 400)).join(': ')];
  if (list(cause.script_stack).length) parts.push('script_stack: ' + clip(cause.script_stack.join(' | '), 500));
  return parts.filter(Boolean).join('; ');
}
// The deepest cause usually holds the explanation, so the whole chain is visited.
function chain(cause, found, depth = 0) {
  if (!cause || typeof cause !== 'object' || depth > 6) return;
  const text = describe(cause);
  if (text) found.add(text);
  chain(cause.caused_by, found, depth + 1);
}
export function errorDetail(body, secrets = []) {
  const error = body?.error;
  const found = new Set();
  if (error && typeof error === 'object') {
    chain(error, found);
    for (const shard of list(error.failed_shards).slice(0, 3)) chain(shard?.reason, found);
    for (const cause of list(error.root_cause).slice(0, 3)) chain(cause, found);
  } else {
    // Kibana sends {error:"Not Found", message}; Elasticsearch sends a plain string for unknown routes.
    if (typeof error === 'string') found.add(clip(error, 400));
    if (body?.message) found.add(clip(body.message, 800));
  }
  let text = [...found].slice(0, 8).join(' > ');
  for (const secret of secrets) if (secret) text = text.replaceAll(secret, '[credential]');
  text = text.replace(/\b(ApiKey|Bearer|Basic)\s+[\w.~+/=-]{16,}/gi, '$1 [credential]');
  return clip(text, 2000);
}

// Checked in order. Names follow the privileges listed in the Elasticsearch API specification.
const writePrivileges = [
  [/\/_forcemerge/, 'index "maintenance"'],
  [/\/_delete_by_query/, 'index "read" and "delete"'],
  [/^\/_ingest\/pipeline\/(?!_simulate)/, 'cluster "manage_ingest_pipelines"'],
  [/^\/_ilm\/policy/, 'cluster "manage_ilm", and index "manage" on the indices the policy manages'],
  [/^\/_(component_template|index_template|template)\//, 'cluster "manage_index_templates"'],
  [/^\/[^_/][^/]*$/, 'index "create_index", and "manage" for aliases'],
  [/^\/_data_stream\//, 'index "manage", and "create_index" to create the data stream'],
  [/^\/_aliases/, 'index "manage"'],
  [/^\/_tasks\/.*_cancel/, 'cluster "cancel_task"']
];
const privileges = [
  [/^\/_cat\/(indices|shards)/, 'cluster "monitor" and index "monitor"'],
  [/^\/_(cat\/allocation|cluster|nodes|tasks|health_report)\b/, 'cluster "monitor"'],
  [/^\/_ilm\/policy/, 'cluster "read_ilm"'],
  [/\/_ilm\/explain/, 'index "view_index_metadata"'],
  [/^\/_slm\//, 'cluster "read_slm"'],
  [/^\/_snapshot/, 'cluster "monitor_snapshot"'],
  [/^\/_ingest\/pipeline/, 'cluster "read_pipeline"'],
  [/^\/_(component_template|index_template|template)\b/, 'cluster "manage_index_templates"'],
  [/\/_(segments|stats)\b/, 'index "monitor"'],
  [/^\/_(data_stream|resolve)\b|\/_(mapping|settings|alias)\b/, 'index "view_index_metadata"'],
  [/\/_async_search/, 'index "read" to submit. Only the credential that submitted a search can read it'],
  [/\/_(search|pit|count|field_caps)\b/, 'index "read"']
];
export function privilegeHint(path, method = 'GET') {
  const match = [...(method === 'GET' ? [] : writePrivileges), ...privileges].find(([pattern]) => pattern.test(path));
  return match ? ' Likely missing privilege: ' + match[1] + '.' : '';
}
