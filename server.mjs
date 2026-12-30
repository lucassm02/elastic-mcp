import { createInterface } from 'node:readline';
import * as elastic from './elastic.mjs';
import {inspectResources} from './diagnostics.mjs';
import {withConnection, activeConnection, listConnections} from './config.mjs';
import {investigate, getDependencies, analyzeDependencyImpact, modes} from './investigate.mjs';
import {manageDashboard, manageRule} from './kibana-authoring.mjs';
import {analyzeStorage} from './storage.mjs';
import {prepareMaintenance, executeMaintenance, manageTask, operations as maintenanceOperations} from './maintenance.mjs';
import {createMasker, annotateAggregations, stripAnnotations} from './masking.mjs';
import {asyncSearch} from './async-search.mjs';
import {analyzeHealth} from './health.mjs';
import {configBackup, sections as backupSections} from './backup.mjs';
import {displayResult, resolveZone, setTimeZone} from './time-display.mjs';

const string = {type:'string'};
const integer = {type:'integer'};
const oneOf = (...values) => ({type:'string', enum:values});
const investigationInputs = {
  since:{type:'string',description:'ISO 8601 timestamp with a time zone. Period analyses default to the last 30 minutes.'},until:string,
  index:string,service:string,operation:string,environment:string,origin:string,destination:string,
  query:{type:'object',description:'Additional Query DSL filter applied to documents before reconstruction.'},
  compare:oneOf('previous','day','week'),previousSince:string,previousUntil:string,
  traceId:string,otherTraceId:string,spanId:string,limit:integer,
  fields:{type:'array',items:string},messageFields:{type:'array',items:string},
  businessField:string,businessValue:{type:['string','number']},dataViewId:string,space:string,
  aliases:{type:'object',additionalProperties:string},minutes:integer,weeks:integer,n:integer,maxN:integer,
  cohort:oneOf('slow','error'),slowMs:{type:'number'},minCount:integer,factor:{type:'number'},
  maxDocs:integer,maxPages:integer,maxSeconds:integer
};
const timeZone = {type:'string',description:'Response display zone: UTC, BRT (America/Sao_Paulo), or an IANA identifier.'};
const local = new Set(['setTimeZone','listConnections']);
// Tools always use the active connection. A request that names another one must not run silently on it.
function rejectOtherConnection(requested) {
  const active = activeConnection();
  if (requested != null && requested !== active) {
    throw Error('The active connection is "'+active+'", not "'+requested+'". Change activeConnection with: elastic-mcp use <name>');
  }
}
// Tools that return documents or field values. Their output is masked unless the call opts out.
const masked = new Set(['investigate','getDependencies','analyzeDependencyImpact','analyzeTrace','inspect','search','logs','tracePage','asyncSearch']);
const timed = new Set([...masked,'analyzeStorage','analyzeHealth']);
timed.delete('asyncSearch');
const timeoutSeconds = {type:'integer',description:'Time limit for each Elasticsearch request, 5-300. Defaults to ELASTICSEARCH_TIMEOUT_SECONDS or 60.'};
const unmasked = {type:'boolean',description:'Return credentials and personal data unmasked. Use only when the user asks for the original values.'};
function tool(name, description, properties, required = [], readOnlyHint = true, hints = {}) {
  if (masked.has(name)) properties = {...properties,unmasked};
  if (timed.has(name)) properties = {...properties,timeoutSeconds};
  return {name, description, inputSchema:{type:'object',properties:{timeZone,...properties},required,additionalProperties:false},annotations:{readOnlyHint,...hints}};
}
const maintenanceInputs = {
  operation:oneOf(...maintenanceOperations),
  onlyExpungeDeletes:{type:'boolean',description:'forcemerge: rewrite only segments with many deleted documents. Default when maxNumSegments is absent.'},
  maxNumSegments:{type:'integer',description:'forcemerge: merge down to this many segments. Needs more temporary disk space.'},
  query:{type:'object',description:'delete_by_query: documents to delete. Queries that match everything are refused.'},
  conflicts:{type:'string',enum:['abort','proceed'],description:'delete_by_query: required. abort stops at the first version conflict, proceed skips conflicting documents.'},
  maxDocs:{type:'integer',description:'delete_by_query: maximum documents to delete.'},requestsPerSecond:{type:'number',description:'delete_by_query: throttle in documents per second.'},
  name:{type:'string',description:'put_pipeline and put_ilm_policy: exact name. put_data_stream: the data stream. put_rollover_alias: the alias.'},
  policy:{type:'string',description:'put_data_stream and put_rollover_alias: name of an existing ILM policy.'},definition:{type:'object',description:'put_pipeline and put_ilm_policy: the complete definition. It replaces the current one.'}
};
const taskReference = {type:'object',description:'The task object returned by executeMaintenance.',properties:{id:string,connection:string},required:['id','connection']};
const catalog = [
  tool('listConnections','List the configured cluster connections with their URLs, Kibana space and write access. Credentials are never returned. Every other tool uses the one marked active, which the user sets in the configuration file.',{}),
  tool('setTimeZone','Change the display time zone for this session, or use scope=profile to save the user default across restarts.',{timeZone,scope:oneOf('session','profile')},['timeZone'],false),
  tool('manageRule','Create or update a Kibana alert rule with a native rule body, or enable/disable it by ID. space overrides KIBANA_SPACE. Actions on enabled rules may notify configured connectors.',{
    operation:oneOf('create','update','enable','disable'),space:string,id:string,body:{type:'object'}},['operation'],false),
  tool('manageDashboard','Create a Kibana dashboard or update saved object attributes in the selected space. Update requires id and the current version. On create use libraryPanels to arrange existing visualizations.',{
    operation:oneOf('create','update'),space:string,id:string,attributes:{type:'object'},references:{type:'array',items:{type:'object'}},version:string,
    libraryPanels:{type:'array',items:{type:'object',properties:{id:string,type:oneOf('lens','visualization','search','map')},required:['id','type']}}},['operation','attributes'],false),
  tool('investigate','Investigate latency, trace quality, regressions, span patterns, errors, messaging, metrics, and dependencies. Check complete and coverage before drawing conclusions. Supply traceId for waterfall, errorStory, and quality. For traceDiff, also supply otherTraceId.',{mode:oneOf(...modes),...investigationInputs},['mode']),
  tool('getDependencies','Explore callers and direct or indirect dependency paths. Use service and operation to select entry transactions, origin and destination to navigate the graph, and aliases for equivalent names.',investigationInputs),
  tool('analyzeDependencyImpact','Compare dependency edges and entry outcomes over time. Filter by destination and select a window and reference period to inspect changes, candidate retries, and fallbacks.',investigationInputs),
  tool('analyzeTrace','Analyze all matching documents by trace.id or transaction.id. Returns the longest spans in milliseconds and a chronological sequence with parentId links. Select extra metadata with fields. Pass nextOffset as offset to continue.',{id:string,kind:oneOf('trace','transaction'),index:string,top:integer,offset:integer,limit:integer,fields:{type:'array',items:string}},['id']),
  tool('inspect','Inspect the cluster (read only): health, disk allocation, indices with exact byte sizes, ILM policies and progress, tasks, segments, index and node statistics, snapshots, ingest pipelines, data streams, aliases, mappings, and settings. Lists report total and truncated.',{
    resource:oneOf(...inspectResources),
    index:{type:'string',description:'Index, alias or data stream pattern for index-level resources and data_streams. Required for segments.'},
    name:{type:'string',description:'ILM policy, ingest pipeline, snapshot repository or node name. An exact pipeline name returns its full definition.'},
    id:{type:'string',description:'Task ID (node:number) for tasks.'},
    actions:{type:'string',description:'Task action filter with wildcards, for example *byquery,*forcemerge*.'},
    columns:{type:'array',items:string,description:'Columns for indices, named as in _cat/indices.'},
    sort:{type:'string',description:'Order for indices as column:asc or column:desc. Defaults to store.size:desc.'},
    limit:integer,onlyErrors:{type:'boolean',description:'ilm_explain: only indices with an ILM error.'},onlyManaged:{type:'boolean',description:'ilm_explain: only indices managed by ILM.'}},['resource']),
  tool('analyzeHealth','Diagnose the cluster in one read-only call. Combines the Elasticsearch health report with node load, thread pool queues and rejections, circuit breakers, indexing pressure, shards with the reason they are unassigned, failing or slow ingest pipelines, ILM errors, snapshots, long tasks and Kibana. Reads the counters twice to tell current problems from past ones. Returns findings by severity with evidence and a suggested action. Check notChecked before calling the cluster healthy.',{
    intervalSeconds:{type:'integer',description:'Seconds between the two readings, 2-60. Defaults to 10.'}}),
  tool('analyzeStorage','Measure storage per data stream and index: size, live and deleted documents, and estimated dead space. Optionally sample _source to weigh services, span types, fields and labels, compare with a saved measurement, and forecast when the disk fills. Never changes the cluster; save writes totals to a local file.',{
    index:{type:'string',description:'Index or data stream pattern. Defaults to *.'},
    sort:oneOf('size','dead','deletedPercent','deleted','docs'),limit:integer,
    breakdown:{type:'boolean',description:'Sample documents to estimate the weight of _source by service, event, field and label.'},
    sampleDocuments:{type:'integer',description:'Approximate documents to sample, 100-50000. Defaults to 2000. Larger samples take longer.'},
    since:{type:'string',description:'Start of the sampled window, ISO 8601 or date math.'},until:string,query:{type:'object',description:'Query DSL filter for the sample.'},
    save:{type:'boolean',description:'Record this measurement in the user home directory for later comparison and forecast.'},
    compareWith:{type:'string',description:'previous, oldest, or an ISO 8601 timestamp.'}},[],false,{destructiveHint:false}),
  tool('prepareMaintenance','Dry run for a cluster maintenance operation: force merge, delete by query, create/update an ingest pipeline or ILM policy, put_data_stream (create a data stream or give one its own ILM policy), or put_rollover_alias (put ILM-managed indices behind the alias of an ordinary index). Changes nothing. Returns the concrete indices, document counts, current and proposed definitions, warnings, and an execute object with a confirmation token valid for 5 minutes. Requires ELASTICSEARCH_WRITE_ACCESS.',{
    ...maintenanceInputs,index:{type:'string',description:'forcemerge and delete_by_query: index or data stream pattern to resolve.'},
    sampleIndex:{type:'string',description:'put_pipeline: index or data stream whose latest documents are run through the proposal, to show the fields before and after. Values are masked and nothing is stored.'},
    sampleQuery:{type:'object',description:'put_pipeline: Query DSL filter for the sample, for example documents that have the field.'},
    sampleSize:{type:'integer',description:'put_pipeline: documents to sample, 1-10. Defaults to 3.'}},['operation']),
  tool('executeMaintenance','Run the operation previewed by prepareMaintenance. Show the preview to the user and get approval first, then pass its execute object unchanged. Refused without a valid token, with wildcards, or when the cluster no longer passes the checks. Deletions and force merges cannot be undone.',{
    ...maintenanceInputs,indices:{type:'array',items:string,description:'Concrete index names from the preview.'},confirmationToken:string},['operation','confirmationToken'],false,{destructiveHint:true,idempotentHint:false}),
  tool('manageTask','Follow a task started by executeMaintenance, or cancel a delete by query. Force merges cannot be cancelled.',{operation:oneOf('status','cancel'),task:taskReference},['operation','task'],false,{destructiveHint:false}),
  tool('configBackup','Back up cluster configuration to this machine and check it: ingest pipelines, ILM policies, templates, settings and mappings of standalone indices, and Kibana spaces, dashboards, data views, connectors and rules. Holds no documents. create writes local files only, list and verify read them, and compare shows what a restore to the active connection would create or overwrite. This tool never writes to the cluster: the user restores with the elastic-mcp restore command in a terminal.',{
    operation:oneOf('create','list','verify','compare'),
    backup:{type:'string',description:'verify and compare: the backup id returned by create or list.'},
    only:{type:'array',items:oneOf(...backupSections),description:'create and compare: limit to these sections.'},
    name:{type:'string',description:'compare: exact name or pattern with *. For Kibana, type/id or title.'},
    overwrite:{type:'boolean',description:'compare: show items that differ as overwrites.'},
    includeManaged:{type:'boolean',description:'compare: include definitions managed by Elastic.'},limit:integer},['operation'],false,{destructiveHint:false}),
  tool('kibana','Read Kibana resources in a space. Use rule_types, connectors and library items to prepare alert rules and dashboards. Supply id for one item.',{resource:oneOf('status','spaces','data_views','data_view','dashboards','dashboard','rules','rule','rule_types','connectors','library'),space:string,id:string,page:integer,perPage:integer},['resource']),
  tool('search','Run a Query DSL search with filters, aggregations, and field selection. Reduce size or narrow _source for large results.',{index:string,body:{type:'object'}},['index','body']),
  tool('asyncSearch','Run a heavy Query DSL search in the background. submit returns a search object; pass it to status, result, and delete. Delete the search when done, or to cancel it.',{
    operation:oneOf('submit','status','result','delete'),index:string,body:{type:'object'},
    search:{type:'object',description:'The search object returned by submit.',properties:{id:string,connection:string},required:['id','connection']},
    waitSeconds:{type:'integer',description:'Seconds submit or result waits for completion, 0-30. Defaults to 1.'},
    keepAliveMinutes:{type:'integer',description:'Minutes the search and its result are kept, 1-1440. Defaults to 30 on submit. On status or result it extends the expiry.'}},['operation']),
  tool('logs','Read logs by time range, service, and phrase in message. Defaults to the last 15 minutes.',{index:string,since:string,until:string,service:string,text:string,size:integer}),
  tool('tracePage','Read full documents by trace.id or transaction.id. Repeat with the same filters and the returned cursor until cursor is null. To expand a transaction across services, look up its trace.id.',{kind:oneOf('trace','transaction'),id:string,index:string,size:integer,cursor:{type:'object',properties:{pit:string,after:{type:'array'},connection:string},required:['pit','after']}},['id']),
  tool('closeCursor','Release the point-in-time snapshot when stopping a paginated read early.',{pit:string},['pit'])
];
const resultText = (value, isError = false) => ({isError,content:[{type:'text',text:typeof value === 'string' ? value : JSON.stringify(value)}]});
async function dispatch(req) {
  switch (req.method) {
    case 'initialize': {
      const versions = ['2025-11-25','2025-06-18','2025-03-26','2024-11-05'];
      const requested = req.params?.protocolVersion;
      return {protocolVersion:versions.includes(requested) ? requested : versions[0],capabilities:{tools:{}},serverInfo:{name:'elastic-mcp',version:'1.3.0'}};
    }
    case 'ping': return {};
    case 'tools/list': return {tools:catalog};
    case 'tools/call': {
      const {name,arguments:args = {}} = req.params || {};
      if (!catalog.some(t => t.name === name)) throw Error('Ferramenta desconhecida.');
      const handler = {investigate,getDependencies,analyzeDependencyImpact,manageDashboard,manageRule,analyzeStorage,asyncSearch,analyzeHealth,prepareMaintenance,executeMaintenance,manageTask,configBackup,setTimeZone,listConnections}[name] ?? elastic[name];
      const run = async () => {
        const zone=resolveZone(args.timeZone);
        const {unmasked:optOut,timeoutSeconds:limit,...input}=args;
        if (optOut!==undefined && typeof optOut!=='boolean') throw Error('unmasked must be true or false.');
        // Built before the request, so that an invalid masking setting refuses the call.
        const masker=local.has(name) || (masked.has(name) && optOut) ? null : createMasker();
        if (masked.has(name) && input.body) input.body=annotateAggregations(input.body);
        let data;
        try { data=await elastic.withTimeout(timed.has(name) ? limit : undefined,()=>handler(input)); }
        catch (err) {
          if (local.has(name)) throw err;
          throw Error((masker ? masker.text(err.message.trim()) : err.message.trim())+'\nConnection: '+activeConnection()+'.');
        }
        let masking='';
        if (masked.has(name) && !(name==='inspect' && input.resource!=='tasks')) {
          data=masker ? masker.output(data,input) : stripAnnotations(data);
          masking=masker ? masker.report()+' ' : 'Masking was DISABLED for this call by unmasked: true. The output may hold credentials or personal data. ';
        }
        const response=resultText(displayResult(data,zone));
        const used=local.has(name) ? '' : 'Connection: '+activeConnection()+'. ';
        response.content.push({type:'text',text:used+masking+'Display time zone: '+zone+'. Raw cursors, sort keys, queries and editable object definitions retain their source values.'});
        return response;
      };
      try {
        if (local.has(name)) return await run();
        return await withConnection(undefined, () => { rejectOtherConnection(args.connection); return run(); });
      }
      catch (err) { return resultText(err.message,true); }
    }
    default: throw Object.assign(Error('Método desconhecido.'),{code:-32601});
  }
}
async function handle(line) {
  let id = null;
  let reply;
  try {
    const req = JSON.parse(line);
    if (req.id === undefined) return;
    id = req.id;
    reply = {result:await dispatch(req)};
  } catch (err) {
    reply = {error:{code:err instanceof SyntaxError ? -32700 : err.code || -32602,message:err.message}};
  }
  process.stdout.write(JSON.stringify({jsonrpc:'2.0',id,...reply}) + '\n');
}
createInterface({input:process.stdin}).on('line',handle);
