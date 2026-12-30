import {setting} from './config.mjs';

// Masks sensitive values in tool output. It never changes what is stored in the cluster.
export const MASK = '[masked]';
// A value already replaced at ingestion is not a secret, and showing it confirms that the replacement worked.
const placeholder = value => /^[\\"'\s]*(?:[[<(]?(?:removed|removido|redacted|masked|filtered)[\])>]?|\*{3,})[\\"'\s]*$/i.test(value);
const isObject = v => !!v && typeof v === 'object' && !Array.isArray(v);
const plain = name => name.toLowerCase().replace(/[-_\s]/g, '');

const sensitiveName = /password|passwd|senha|secret|token|authorization|cookie|apikey|credential|privatekey|accesskey|jwt|email|cardnumber|securitycode|cvv|^(pwd|pass|cpf|cnpj|pan|phone|phonenumber|telefone|celular|birthdate|dateofbirth)$/;
// Inside JSON kept in a string there is no field path, so these names are enough.
const embeddedContainer = /(headers?|body|payload|cookies?)$/;
const sensitivePaths = ['*http.request.headers','*http.response.headers','*http.request.header','*http.response.header','*http.request.body','*http.response.body',
  '*http.request.cookies','*http.request.env','labels.*headers*','labels.*body*','labels.*payload*','*stacktrace.vars'];
// LLM usage counters such as gen_ai.usage.input_tokens are numbers, not credentials.
const counter = (name, value) => /tokens$|tokencount$/.test(name) && (typeof value === 'number' || /^\d+$/.test(value));

const credentialPatterns = [
  [/-----BEGIN [A-Z ]*PRIVATE KEY-----[^]*?(?:-----END [A-Z ]*PRIVATE KEY-----|$)/g, MASK],
  [/\b(Bearer|ApiKey)\s+[\w.~+/=-]{8,}/gi, '$1 ' + MASK],
  [/\b(Basic)\s+[A-Za-z0-9+/=]{16,}/g, '$1 ' + MASK],
  [/\beyJ[\w-]{10,}(?:\.[\w-]*){0,2}/g, MASK],
  [/\b(?:AKIA|ASIA)[A-Z0-9]{16}\b/g, MASK],
  [/\b([a-z][a-z0-9+.-]{1,20}:\/\/)[^\s\/@:"']{0,200}:[^\s\/@"']{1,200}@/gi, '$1' + MASK + '@'],
  [/\b[\w.+-]{1,64}@[a-z0-9-]{1,63}(?:\.[a-z0-9-]{1,63}){1,5}\b/gi, MASK],
  [/\b\d{3}\.\d{3}\.\d{3}-\d{2}\b|\b\d{2}\.\d{3}\.\d{3}\/\d{4}-\d{2}\b/g, MASK]
];
// CPF and CNPJ without punctuation look like any other number, so the check digits decide.
function taxId(digits) {
  if (/^(\d)\1+$/.test(digits)) return false;
  const length = digits.length;
  for (const end of [length - 2, length - 1]) {
    let sum = 0;
    for (let i = 0; i < end; i++) sum += digits[i] * (length === 11 ? end + 1 - i : (end - 1 - i) % 8 + 2);
    if ((sum * 10 % 11) % 10 !== Number(digits[end])) return false;
  }
  return true;
}
const cookieLine = /\b((?:set-)?cookie\s{0,3}[:=]\s{0,3})(?!\[masked\])[^\r\n"'\\]+/gi;
const assignment = /\b([\w-]{0,40}?(?:password|passwd|pwd|senha|secret|token|api[_-]?key|authorization|credential)[\w-]{0,40})(\s{0,3}[=:]\s{0,3})((?:(?:Bearer|Basic|ApiKey|Digest|Token)\s+)?(?:"[^"]*"?|'[^']*'?|[^\s&;,'"\\})\]]+))/gi;

function list(key) {
  const value = setting(key);
  if (value === undefined || value === '') return [];
  let items = value;
  if (typeof value === 'string') {
    if (value.trim().startsWith('[')) {
      try { items = JSON.parse(value); } catch { throw Error(key + ' must be a list of strings.'); }
    } else items = key === 'MASK_PATTERNS' ? [value] : value.split(',').map(x => x.trim()).filter(Boolean);
  }
  if (!Array.isArray(items) || items.some(x => typeof x !== 'string' || !x)) throw Error(key + ' must be a list of strings.');
  return items;
}
const glob = (pattern, tail) => new RegExp('^' + pattern.split('*').map(p => p.replace(/[\\^$.+?()[\]{}|]/g, '\\$&')).join('.*') + tail, 'i');
// A name without dots matches any path segment. A dotted path also covers what is below it, such as .keyword.
function matcher(patterns) {
  const names = patterns.filter(p => !p.includes('.')).map(p => glob(plain(p), '$'));
  const paths = patterns.filter(p => p.includes('.')).map(p => glob(p, '(\\.|$)'));
  return path => names.some(r => path.split('.').some(s => r.test(plain(s)))) || paths.some(r => r.test(path));
}

// Position after the closing quote of a string that opened with `level` backslashes before its quote, or -1 when truncated.
function closing(text, from, level) {
  for (let i = text.indexOf('"', from); i >= 0; i = text.indexOf('"', i + 1)) {
    let slashes = 0;
    while (i - slashes - 1 >= from && text[i - slashes - 1] === '\\') slashes++;
    if (slashes % (2 * (level + 1)) === level) return i + 1;
  }
  return -1;
}
function valueEnd(text, start, level) {
  const quote = '\\'.repeat(level) + '"';
  const end = position => position < 0 ? text.length : position;
  if (text.startsWith(quote, start)) return end(closing(text, start + quote.length, level));
  if (text[start] !== '{' && text[start] !== '[') {
    const rest = /[,}\]\s\\]/g;
    rest.lastIndex = start;
    return end(rest.exec(text)?.index ?? -1);
  }
  let depth = 0;
  for (let i = start; i < text.length; i++) {
    if (text.startsWith(quote, i)) {
      i = closing(text, i + quote.length, level) - 1;
      if (i < 0) return text.length;
    } else if (text[i] === '{' || text[i] === '[') depth++;
    else if ((text[i] === '}' || text[i] === ']') && --depth === 0) return i + 1;
  }
  return text.length;
}

export function createMasker({fields = list('MASK_FIELDS'), patterns = list('MASK_PATTERNS'), allow = list('MASK_ALLOW_FIELDS')} = {}) {
  const own = matcher(fields), allowed = matcher(allow), byPath = matcher(sensitivePaths);
  const ownEmbedded = matcher(fields.map(p => p.slice(p.lastIndexOf('.') + 1)).filter(p => p && p !== '*'));
  const custom = patterns.map(source => {
    try { return [new RegExp(source, 'g'), MASK]; }
    catch { throw Error('MASK_PATTERNS holds an invalid regular expression.'); }
  });
  let masked = 0;
  const where = new Set();
  const note = label => { masked++; if (label) where.add(label); };

  function sensitive(path, value) {
    if (own(path)) return true;
    if (allowed(path) || path.endsWith('.bytes')) return false;
    const segments = path.split('.').map(plain);
    if (counter(segments.at(-1), value)) return false;
    return segments.some(s => sensitiveName.test(s)) || byPath(path);
  }
  const sensitiveEmbedded = (key, value) => ownEmbedded(key) || sensitive(key, value) ||
    (!allowed(key) && key.split('.').some(s => embeddedContainer.test(plain(s))));

  // Works on whole, escaped and truncated JSON alike, and leaves the rest of the text untouched.
  function embeddedJson(text, label) {
    const property = /(\\{0,31})"([^"\\]{1,200})\1"\s*:\s*/g;
    let output = '', copied = 0;
    for (let m = property.exec(text); m; m = property.exec(text)) {
      const start = property.lastIndex, level = m[1].length;
      const end = valueEnd(text, start, level);
      const value = text.slice(start, end);
      if (!sensitiveEmbedded(m[2], value) || placeholder(value) || ['','null','true','false',m[1] + '"' + m[1] + '"'].includes(value)) continue;
      output += text.slice(copied, start) + m[1] + '"' + MASK + m[1] + '"';
      copied = property.lastIndex = end;
      note(label);
    }
    return copied ? output + text.slice(copied) : text;
  }
  function scrub(text, label = 'text') {
    if (text.length < 5) return text;
    const swap = (input, [pattern, replacement]) => input.replace(pattern, (match, ...groups) => {
      if (!match || match.includes(MASK)) return match;
      note(label);
      return replacement.replace('$1', groups[0]);
    });
    let result = custom.reduce(swap, text.includes('"') ? embeddedJson(text, label) : text);
    result = result.replace(assignment, (match, name, separator, value) => {
      const bare = value.replace(/^["']|["']$/g, '');
      const word = plain(name);
      if (allowed(name) || bare.includes(MASK) || placeholder(bare) || /^(\?|\$\d*|:\w+|%s|null|none|true|false|)$/i.test(bare) || counter(word, bare)) return match;
      // "invalid token: expired" is prose. A value after a colon must look like one.
      if (separator.includes(':') && /(token|credential)s?$/.test(word) && !/["'\d]/.test(value) && bare.length < 16) return match;
      note(label);
      return name + separator + MASK;
    }).replace(cookieLine, (match, name) => { note(label); return name + MASK; });
    result = credentialPatterns.reduce(swap, result);
    return result.replace(/(?<![\w.-])(?:\d{14}|\d{11})(?![\w-])/g, match => {
      if (!taxId(match)) return match;
      note(label);
      return MASK;
    });
  }

  // Keeps the structure and property names, so that it stays visible which headers were present.
  function hide(value, label) {
    if (Array.isArray(value)) return value.map(x => hide(x, label));
    if (isObject(value)) return Object.fromEntries(Object.entries(value).map(([k, x]) => [k, k === 'bytes' && typeof x === 'number' ? x : hide(x, label)]));
    if (value === null || value === undefined || value === '' || typeof value === 'boolean' || placeholder(value)) return value;
    note(label);
    return MASK;
  }
  function document(value, path) {
    if (path && sensitive(path, value)) return hide(value, path);
    if (Array.isArray(value)) return value.map(x => document(x, path));
    if (isObject(value)) return Object.fromEntries(Object.entries(value).map(([k, x]) => [k, document(x, path ? path + '.' + k : k)]));
    return typeof value === 'string' ? scrub(value, path || 'text') : value;
  }

  const byField = (value, fields, label = 'aggregation keys') => (fields ?? []).some(f => sensitive(f)) ? hide(value, fields.find(f => sensitive(f))) : typeof value === 'string' ? scrub(value, label) : value;
  function bucketKey(key, info) {
    const fields = info?.fields;
    if (info?.type === 'composite' && isObject(key)) return Object.fromEntries(Object.entries(key).map(([k, v]) => [k, byField(v, fields?.[k])]));
    if (info?.type === 'multi_terms') return Array.isArray(key) ? key.map((v, i) => byField(v, fields?.[i])) : byField(key, fields?.flat());
    return byField(key, fields);
  }
  const counts = new Set(['cardinality','value_count','missing']);
  const structural = new Set(['doc_count','doc_count_error_upper_bound','sum_other_doc_count','bg_count','count','after_key','sort']);
  function aggregation(agg) {
    if (!isObject(agg)) return agg;
    const info = agg.meta?.[metaKey];
    const hidden = Array.isArray(info?.fields) && !counts.has(info.type) && info.type !== 'multi_terms' && info.fields.some(f => sensitive(f));
    const label = hidden ? info.fields.find(f => sensitive(f)) : 'aggregations';
    const result = {};
    for (const [key, value] of Object.entries(agg)) {
      if (key === 'meta') {
        const {[metaKey]:ignored, ...rest} = value ?? {};
        if (Object.keys(rest).length) result.meta = rest;
      } else if (structural.has(key)) result[key] = value;
      else if (key === 'buckets') result.buckets = Array.isArray(value) ? value.map(b => bucket(b, info))
        : Object.fromEntries(Object.entries(value).map(([name, b]) => [name, bucket(b, info)]));
      else if (key === 'hits') result.hits = shape(value);
      else if (key === 'top') result.top = value.map(t => ({...t, metrics:document(t.metrics, '')}));
      else if (key === 'value' && value && typeof value === 'object') result.value = document(value, '');
      else if (hidden && (key === 'values' || !isObject(value))) result[key] = hide(value, label);
      else if (isObject(value) && key !== 'values') result[key] = aggregation(value);
      else result[key] = typeof value === 'string' ? scrub(value, label) : value;
    }
    return result;
  }
  const bucket = (b, info) => Object.fromEntries(Object.entries(b).map(([key, value]) =>
    [key, key === 'key' || key === 'key_as_string' ? bucketKey(value, info) : isObject(value) ? aggregation(value) : value]));

  const documents = new Set(['_source','fields','metadata','highlight','ignored_field_values']);
  // Cursors, sort keys, caller queries and correlation ids must survive unchanged.
  const opaque = new Set(['cursor','sort','search_after','after_key','pit','pit_id','_id','_index','_scroll_id','query','document','trace','traceId','traceIds','expandedTraceIds','search','connection']);
  // Walks the envelope of a response. Field names only apply inside documents.
  function shape(value, key = '') {
    if (opaque.has(key)) return value;
    if (Array.isArray(value)) return value.map(x => shape(x));
    if (typeof value === 'string') return scrub(value);
    if (!isObject(value)) return value;
    if (documents.has(key)) return document(value, '');
    if (key === 'aggregations') return Object.fromEntries(Object.entries(value).map(([name, agg]) => [name, aggregation(agg)]));
    const hides = typeof value.field === 'string' && sensitive(value.field);
    return Object.fromEntries(Object.entries(value).map(([k, x]) => {
      if (hides && ['examples','value'].includes(k)) return [k, hide(x, value.field)];
      // Message flows correlate by [field, value, environment].
      if (k === 'correlation' && Array.isArray(x) && typeof x[0] === 'string' && sensitive(x[0])) return [k, [x[0], hide(x[1], x[0]), ...x.slice(2)]];
      return [k, shape(x, k)];
    }));
  }
  // The instances mode groups by caller-chosen fields and returns their values as a JSON key.
  function instanceKeys(data, fields) {
    if (!Array.isArray(data?.result) || !fields.some(f => sensitive(f))) return data;
    return {...data, result:data.result.map(row => {
      const key = JSON.parse(row.key);
      if (Array.isArray(key[3])) key[3] = key[3].map((v, i) => sensitive(fields[i]) ? hide(v, fields[i]) : v);
      return {...row, key:JSON.stringify(key)};
    })};
  }
  return {
    text:value => scrub(String(value)),
    output(data, args = {}) { return shape(args.mode === 'instances' && args.fields?.length ? instanceKeys(data, args.fields) : data); },
    report() {
      const names = [...where];
      return 'Masking: ' + masked + ' value' + (masked === 1 ? '' : 's') + ' masked' + (names.length ? ' in ' + names.slice(0, 10).join(', ') + (names.length > 10 ? ' and ' + (names.length - 10) + ' more' : '') : '') + '.' +
        (masked ? ' Pass unmasked: true to see the original values.' : '');
    }
  };
}

const metaKey = 'elastic_mcp_source';
const scriptFields = script => {
  const source = typeof script === 'string' ? script : script?.source;
  return typeof source !== 'string' ? [] : [...source.matchAll(/(?:doc|_source|field|\$)\s*[[(]\s*['"]([^'"]+)['"]/g), ...source.matchAll(/_source\.([\w.]+)/g)].map(m => m[1]);
};
// Records the field behind each aggregation in its "meta", which Elasticsearch returns with the result.
// Bucket keys carry no field name, so without this a grouping by a sensitive field could not be recognized.
export function annotateAggregations(body) {
  if (!isObject(body) || !(isObject(body.aggs) || isObject(body.aggregations))) return body;
  const copy = structuredClone(body);
  const expand = names => names.filter(x => typeof x === 'string').flatMap(name => [name, ...scriptFields(copy.runtime_mappings?.[name]?.script)]);
  const sources = config => expand([config?.field, ...[].concat(config?.fields ?? []), ...scriptFields(config?.script)]);
  (function visit(aggs) {
    for (const agg of Object.values(aggs ?? {})) {
      if (!isObject(agg)) continue;
      const type = Object.keys(agg).find(k => !['aggs','aggregations','meta'].includes(k));
      const config = agg[type];
      const fields = type === 'composite' ? Object.fromEntries([].concat(config?.sources ?? []).flatMap(s => Object.entries(s)).map(([name, s]) => [name, sources(Object.values(s)[0])]))
        : type === 'multi_terms' ? (config?.terms ?? []).map(sources) : sources(config);
      if (Object.keys(fields).length) agg.meta = {...agg.meta, [metaKey]:{type, fields}};
      visit(agg.aggs);
      visit(agg.aggregations);
    }
  })({...copy.aggs, ...copy.aggregations});
  return copy;
}
export function stripAnnotations(value) {
  if (Array.isArray(value)) return value.map(stripAnnotations);
  if (!isObject(value)) return value;
  const result = {};
  for (const [key, x] of Object.entries(value)) {
    if (key === 'meta' && isObject(x) && Object.hasOwn(x, metaKey)) {
      const {[metaKey]:ignored, ...rest} = x;
      if (Object.keys(rest).length) result.meta = rest;
    } else result[key] = stripAnnotations(x);
  }
  return result;
}
