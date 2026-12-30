# Elastic MCP

Investigate logs, traces, latency regressions, and dependencies, and create alert rules and dashboards in Kibana. Codex and Claude Code expose the same 21 MCP tools. For direct access in Node.js, import `elastic.mjs` for reads, `investigate.mjs` for analysis, `kibana-authoring.mjs` for authoring, `maintenance.mjs` for cluster maintenance, or `backup.mjs` for configuration backups. Each service enforces the permissions of the configured identity.

## Getting started

Elastic MCP runs on Windows and Linux with Node.js 22 or later. Clone the repository and run the setup commands from the project root in PowerShell 7+ on Windows or Bash on Linux.

```powershell
git clone https://github.com/lucassm02/elastic-mcp.git
cd elastic-mcp
```

1. Run `node --version` in the environment that will run the MCP server. The server uses Node.js built-in modules.
2. Keep all the `.mjs` modules together at a stable path. Your MCP client starts the server from its registered location.
3. Have the Elasticsearch and Kibana base URLs, Kibana space ID, and read credentials ready. Connect to your VPN if the services are internal.

## Install the command

From the project root, install the `elastic-mcp` command:

```bash
npm install -g .
```

The command links to this clone, so `git pull` updates it and `elastic-mcp use staging` works from any directory. Run the install again after moving the clone or, with a version manager such as nvm, after switching Node.js versions. To remove it, run `npm uninstall -g elastic-mcp`. Without installing, replace `elastic-mcp` with `node setup.mjs` in the examples.

## Configure the connection

Run the setup command. It asks for the URLs and credentials, hides API keys and passwords while you type, writes the file with owner-only permissions, and offers to test the connection.

```bash
elastic-mcp
```

To create the file first and fill in the credentials in an editor, use `init`:

```bash
elastic-mcp init
```

The file is `.elastic-mcp.json` in the home directory of the user running the server: `%USERPROFILE%\.elastic-mcp.json` on Windows and `$HOME/.elastic-mcp.json` on Linux. A server running inside WSL uses the Linux user's home directory, so run the setup there. Use URLs reachable from that environment and include any reverse proxy path prefix. The server reads the file on each tool call, so changes apply without a restart.

### Multiple clusters

Each entry under `connections` is one cluster. Add another with `elastic-mcp add staging`.

```json
{
  "activeConnection": "prod",
  "DISPLAY_TIME_ZONE": "UTC",
  "connections": {
    "prod": {
      "ELASTICSEARCH_URL": "https://elastic.example.com:9200",
      "ELASTICSEARCH_API_KEY": "encoded-elasticsearch-api-key",
      "KIBANA_URL": "https://kibana.example.com",
      "KIBANA_API_KEY": "encoded-api-key-accepted-by-kibana"
    },
    "staging": {
      "ELASTICSEARCH_URL": "https://elastic.staging.example.com:9200",
      "ELASTICSEARCH_API_KEY": "encoded-staging-api-key",
      "KIBANA_WRITE_ACCESS": "all"
    }
  }
}
```

One connection is active at a time, and `activeConnection` in the file says which. Every tool uses it, for reads and writes, and each response names it. To change it, run `elastic-mcp use staging` or edit `activeConnection`. The change applies to the next call in every open session. A file with several connections and no `activeConnection` is refused. Cursors stay bound to the connection that created them, so restart a paginated read after switching. To compare clusters, run the query, switch, and run it again.

| Command | What it does |
| --- | --- |
| `elastic-mcp add [name]` | Add or edit a connection interactively. Press Enter to keep a saved value. Changing a URL discards the credentials saved for it, and changing the Elasticsearch URL also removes `ELASTICSEARCH_WRITE_ACCESS`. |
| `elastic-mcp init [name]` | Add a connection with empty values. |
| `elastic-mcp import <name> <file>` | Add an existing single-connection JSON file, such as a backup or a copy for another cluster. |
| `elastic-mcp list` | Show connections without credentials. `*` marks the active one. |
| `elastic-mcp use <name>` | Make a connection active. |
| `elastic-mcp test [name]` | Check authentication against Elasticsearch and Kibana. |
| `elastic-mcp remove <name>` | Delete a connection. Activate another before removing the active one. |
| `elastic-mcp backup`, `backups`, `verify`, `restore` | Save and restore configuration. See [Configuration backup](#configuration-backup). |

A file without `connections`, with the properties at the top level, keeps working as a single connection named `default`. Adding a second connection converts it and preserves its values.

The file stores credentials in plain text. Restrict access to your user account. Point `ELASTIC_MCP_CONFIG` at another file to change its location. With a single connection, you can also set the properties as environment variables for the MCP process, and they take precedence over the file. With `connections`, URLs, credentials, space and write access come only from the selected entry; `APM_INDICES` and `DISPLAY_TIME_ZONE` can still be set as environment variables or at the top level of the file. For basic authentication, replace the relevant API key with `ELASTICSEARCH_USER` and `ELASTICSEARCH_PASSWORD` or `KIBANA_USER` and `KIBANA_PASSWORD`. For a private certificate authority, set `NODE_EXTRA_CA_CERTS` in the Node.js environment before startup.

Grant `read` and `view_index_metadata` on the indices you want to inspect. Cluster inspection and CAT indices may require `monitor` privileges on the cluster and indices. [Required privileges](#required-privileges) lists what each feature needs. Kibana access depends on the space and resource privileges. Set `APM_INDICES` to include your deployment’s data streams and aliases, including application logs correlated by `trace.id`.

## Space, write access, and display time zone

Add the following properties to your connection. With `connections`, all of them except `DISPLAY_TIME_ZONE` go inside each entry.

```json
{
  "KIBANA_SPACE": "default",
  "KIBANA_WRITE_ACCESS": "all",
  "DISPLAY_TIME_ZONE": "UTC"
}
```

| Setting | Behavior |
| --- | --- |
| `KIBANA_SPACE` | Default space for Kibana resources. Supply `space` on an individual read or write to override it, including `"default"` when your configured space is different. Use `kibana` with `resource: "spaces"` to list accessible spaces. Elasticsearch searches use index privileges independently of Kibana spaces. |
| `KIBANA_WRITE_ACCESS` | `read` (default), `rules`, `dashboards`, or `all` (both authoring tools). The named setting only activates operations in this client. Kibana must separately authorize the identity in the target space. |
| `ELASTICSEARCH_WRITE_ACCESS` | `read` (default), `all`, or a comma-separated list of `forcemerge`, `delete_by_query`, `put_pipeline`, `put_ilm_policy`, `put_data_stream`, `put_rollover_alias` and `restore`. Enables [cluster maintenance](#cluster-maintenance) and, with `restore`, [restoring a backup](#configuration-backup). `KIBANA_WRITE_ACCESS` never enables it. |
| `ELASTICSEARCH_TIMEOUT_SECONDS` | Limit for each Elasticsearch request, 5–300 (default 60). See [Heavy queries](#heavy-queries). |
| `MASK_FIELDS`, `MASK_PATTERNS`, `MASK_ALLOW_FIELDS` | Adjust [sensitive data masking](#sensitive-data-masking). |
| `FORCEMERGE_MAX_DISK_PERCENT` | Disk use at which force merges are refused, 1–90 (default 80). |
| `DISPLAY_TIME_ZONE` | Persistent MCP display preference. Defaults to `UTC`. Use `BRT` or `America/Sao_Paulo` for Brasília time, or supply another IANA zone. |

Ask **“Show timestamps in BRT for this session”** or **“Save BRT as my default time zone across sessions.”** The second request uses `setTimeZone` with `scope: "profile"` and stores the preference in `.elastic-mcp-timezone.json` in the current user's home directory. Use the same command with UTC to switch back. For a single response pass `timeZone: "BRT"`. Precedence is per-call override, session preference, saved user preference, configuration, then UTC. Each successful tool response includes its display zone. For example, `2026-11-27T01:48:54.216Z` displays as `2026-11-26T22:48:54.216-03:00` in São Paulo. Query bounds, sort keys, cursors, rule parameters and editable saved object attributes retain their original values. Raw JavaScript client calls return source values. Use `displayResult(value, resolveZone("BRT"))` from `time-display.mjs` for a localized JavaScript presentation.

## Register with Codex

From the project root, register the server, check the script path, and open a new Codex chat.

**Windows (PowerShell)**

```powershell
codex mcp add elastic-mcp -- (Get-Command node.exe).Source (Resolve-Path ./server.mjs).Path
codex mcp get elastic-mcp
```

**Linux (Bash)**

```bash
codex mcp add elastic-mcp -- "$(node -p 'process.execPath')" "$PWD/server.mjs"
codex mcp get elastic-mcp
```

## Register with Claude Code

Run the commands for your operating system from the project root. User scope makes the server available across your local projects. Both clients can use the same credentials file when running as the same OS user.

**Windows (PowerShell)**

```powershell
claude --version
$elasticServer = (Resolve-Path ./server.mjs).Path
$elasticNode = (Get-Command node.exe).Source
claude mcp add --transport stdio --scope user elastic-mcp -- $elasticNode $elasticServer
claude mcp get elastic-mcp
```

**Linux (Bash)**

```bash
claude mcp add --transport stdio --scope user elastic-mcp -- "$(node -p 'process.execPath')" "$PWD/server.mjs"
claude mcp get elastic-mcp
```

Start `claude` in your project and open `/mcp` to check the connection. Ask **“Use elastic-mcp to list the data views in my Kibana space and check Elasticsearch cluster health.”** These two requests exercise each service independently. To remove the Claude Code registration, run `claude mcp remove --scope user elastic-mcp`. [Claude Code MCP reference](https://code.claude.com/docs/en/mcp)

## Investigate a slow request

1. **Find the transaction.** Ask “Find transactions from the checkout service in the last 30 minutes. Sort them by duration and show their names, types, transaction IDs, and trace IDs.” Skip this step if you already have the ID.
2. **Choose the scope.** Use `kind: "transaction"` for documents carrying a specific `transaction.id`. To follow a request across services, use the returned `trace.id` with `kind: "trace"`.
3. **Rank the spans.** Ask “Which five spans took the longest in trace T? Include the service, operation, type, subtype, and duration in milliseconds.” Substitute your trace ID for T.
4. **Follow the sequence.** Ask “Show the transactions and spans in start order and identify each event’s parent, including parents in other services.” Start times come from `@timestamp` and parent links from `parent.id`. Siblings can overlap, and a parent’s duration can include its children. Adding these durations can count the same interval twice.
5. **Inspect the slowest span.** Ask for its region, environment, destination, and nearby errors or logs in the same trace. Use `tracePage` or `search` for the original document.

### Trace analysis arguments

Example `analyzeTrace` request, with a placeholder for your trace ID:

```json
{
  "id": "TRACE_ID",
  "kind": "trace",
  "top": 5,
  "offset": 0,
  "limit": 50,
  "fields": ["service.environment", "labels.region", "span.destination.service.resource", "transaction.sampled"]
}
```

| Result | Interpretation |
| --- | --- |
| `counts` | Documents read, transactions, spans, and spans without a valid duration. Correlated logs contribute to the document count. |
| `slowestSpans` | Ranking across the entire result set. The reader converts `span.duration.us` or ECS `event.duration` (nanoseconds) to milliseconds. Spans without a duration still appear in the sequence. |
| `sequence` | Transactions and spans ordered by start time, with zero-based position, ID, service, name, type, duration, and any requested fields present. Spans may include subtype and action. |
| `parentStatus` | `observed` means the parent was found, `missing` means a parent ID has no matching event in the result, and `unspecified` means the event has no parent ID. |
| `nextOffset` | If numeric, pass it as `offset` on the next call. Each analysis opens a fresh index snapshot. Use `tracePage` to keep the same snapshot while paging. |

Defaults are the ten slowest spans and up to 100 sequence rows. Set `limit: 0` for counts and rankings only. Maximum values are 100 for `top`, 500 for `limit`, and 20 paths for `fields`. The tool recognizes Elastic APM events whose `processor.event` is `span` or `transaction`. Rankings use recorded duration, including child operations. Retention, sampling, instrumentation, permissions, and index selection affect coverage. [Elastic APM span fields](https://www.elastic.co/guide/en/apm/server/current/exported-fields-apm-span.html)

## MCP tool reference

| Tool | Purpose and arguments |
| --- | --- |
| `listConnections` | List configured clusters with URLs, space and write access, without credentials, and show which is active. |
| `setTimeZone` | Set `timeZone` for this session or save it across restarts with `scope: "profile"`. |
| `manageRule` | Create, update, enable, or disable an alert rule in the selected space. |
| `manageDashboard` | Create a dashboard with library or inline panels, or update its saved object attributes using the current version. |
| `investigate` | Run one of the 23 investigation modes below. Returns the executed query, coverage, and results. |
| `getDependencies` | Find callers, destinations, and paths, with examples of outgoing calls and receiving transactions. |
| `analyzeDependencyImpact` | Compare dependency edges across periods and relate downstream failures to entry transaction outcomes. |
| `inspect` | Choose a `resource` from [Cluster diagnostics](#cluster-diagnostics). Use `index` to narrow index operations and `name` for policies, pipelines, repositories and nodes. |
| `analyzeHealth` | Diagnose the cluster in one call, with findings by severity. See [Health analysis](#health-analysis). |
| `analyzeStorage` | Measure size, deleted documents and estimated dead space per data stream and index. See [Storage analysis](#storage-analysis). |
| `kibana` | Choose `status`, `spaces`, `data_views`, `data_view`, `rules`, `rule`, `rule_types`, `connectors`, `dashboards`, `dashboard`, or `library`. Pass `id` for one resource and `space` to override the default. For rules, dashboard lists and library items, use `page` and `perPage` (default 20, maximum 100). |
| `logs` | Filter by `index`, `since`, `until`, `service`, `text`, and `size`. |
| `search` | Pass an `index` and a Query DSL `body`. Select fields with `_source` and summarize results with `aggs`. |
| `asyncSearch` | Run a heavy search in the background with `submit`, `status`, `result` and `delete`. See [Heavy queries](#heavy-queries). |
| `analyzeTrace` | Supply `id` and optionally `kind`, `index`, `fields`, `top`, `limit`, and `offset`. |
| `tracePage` | Supply `id`, `kind`, and optionally `index`, `size` (1–500), and the previous page’s `cursor`. |
| `prepareMaintenance` | Dry run of a [maintenance operation](#cluster-maintenance). Returns the preview and a confirmation token. |
| `executeMaintenance` | Run a previewed operation with its token. |
| `manageTask` | Follow a maintenance task, or cancel a delete by query. |
| `configBackup` | `create`, `list`, `verify` or `compare` a [configuration backup](#configuration-backup) on this machine. Never writes to the cluster. |
| `closeCursor` | Pass the cursor’s `pit` to release an unfinished read. |

## Cluster diagnostics

`inspect` only reads. Lists return `total`, `returned` and `truncated`, and accept `limit`.

| `resource` | What it returns |
| --- | --- |
| `health`, `cluster_settings`, `resolve`, `mappings`, `settings` | The Elasticsearch response as is. |
| `allocation` | Disk used, available, total and percent per node, with cluster totals. |
| `indices` | One row per index with exact sizes in bytes. Choose `columns` (named as in `_cat/indices`) and `sort`, such as `docs.deleted:desc`. Returns the 100 largest by default. |
| `ilm_policy` | Phases, `deleteAfter` (retention) and usage per policy. Filter with `name`. |
| `ilm_explain` | Current phase, step and error per index. Use `onlyErrors` or `onlyManaged`. |
| `tasks` | Running tasks, longest first. Filter with `actions`, such as `*byquery,*forcemerge*`, or pass `id` for one task. |
| `segments` | Segment count, deleted documents and largest segments on primary shards. Requires `index`. |
| `index_stats` | Documents, size, indexing, search and merge counters per index. |
| `node_stats` | CPU, heap, filesystem and I/O per node. |
| `snapshots` | SLM policies and the latest snapshots. Use `name` to select a repository. |
| `ingest_pipelines` | Pipelines and their processors. An exact `name` returns the full definition. |
| `data_streams` | ILM policy, generation, backing index count and write index. |

`indices` returns `{total, returned, truncated, sort, sizes, indices}`. Earlier versions returned a bare array with rounded sizes. Row fields keep the `_cat/indices` names.

Failed requests include the reason, root cause, shard failures and Painless `script_stack` sent by Elasticsearch, limited to about 2,000 characters. A 403 also names the privilege that is probably missing.

## Health analysis

`analyzeHealth` only reads statistics, never documents. It returns a `verdict`, `findings` sorted by severity with evidence and a suggested action, and the values behind them in `checks`.

| Check | What it looks for |
| --- | --- |
| `healthReport` | Problems, causes and actions from the Elasticsearch health report, including disk limits and shard capacity |
| `nodes` | Restarts, CPU, heap, garbage collection, thread pool queues and rejections, circuit breakers and indexing pressure. Also gives current search and indexing rates. |
| `shards` | Unassigned shards with the reason for up to three of them, primary shards above 50 GB, and too many small shards |
| `slowestPipelines` | Ingest pipelines by total time. Failing pipelines become findings that name the processor. |
| `lifecycle`, `snapshots`, `tasks` | ILM errors, failed or missing snapshots, operations running for more than 10 minutes, and delayed cluster changes |
| `kibana` | Overall status, memory and recent restarts |

Most Elasticsearch counters start with the node. The tool reads them twice, `intervalSeconds` apart (2–60, default 10), and marks a finding as `current` when the problem was seen now. Otherwise it happened at some point since the node started. Run it at peak hours to catch problems that depend on load.

`verdict` is `critical`, `warning`, `healthy`, or `incomplete` when nothing was found but a check could not run. `notChecked` lists those checks with the error. Dead space and the disk forecast are in [Storage analysis](#storage-analysis).

## Storage analysis

`analyzeStorage` never changes the cluster. It reports totals, then `dataStreams` and `indices` sorted by `sort` (`size`, `dead`, `deletedPercent`, `deleted` or `docs`) and capped by `limit`. Totals always cover every matching index.

| Value | How it is obtained |
| --- | --- |
| `sizeBytes`, `primarySizeBytes`, `liveDocs`, `deletedDocs` | Exact, from index statistics. `sizeBytes` includes replicas. Document counts come from primary shards and include nested objects. |
| `estimatedDeadBytes` | Estimated as size × deleted / (live + deleted) for each index. Earlier versions of updated documents also count as deleted, and so does the small marker that each recent deletion leaves, so the estimate can be too high. The space returns when segments are merged. |
| `sourceBreakdown` | Estimated. Set `breakdown: true` to sample about `sampleDocuments` documents (default 2,000) and weigh services, span types, fields and labels. Lengths are characters of `_source` before compression, not disk usage. The response reports the actual sample size. |

Narrow the sample with `since`, `until` and `query`. Sampling reads `_source`, so larger samples take longer. It uses the `random_sampler` aggregation, a technical preview feature in Elasticsearch.

Set `save: true` to record the totals. Later calls can use `compareWith` (`previous`, `oldest` or a timestamp) with the same `index`. After three measurements spanning at least one day, `forecast` estimates the days until the disk reaches 90% and 100% with a linear trend. Measurements stay in `.elastic-mcp-storage` in your home directory, one file per connection and cluster address with owner-only permissions (on Windows, those of your profile). They hold totals and data stream names, never documents or credentials.

## Sensitive data masking

`search`, `logs`, `tracePage`, `analyzeTrace`, `investigate`, `getDependencies`, `analyzeDependencyImpact` and `inspect` with `resource: "tasks"` mask credentials and personal data by default. Each response reports how many values were masked and in which fields. Masked values appear as `[masked]`.

| Masked by default | How it is recognized |
| --- | --- |
| Passwords, secrets, tokens, API keys, cookies, email addresses, CPF, CNPJ, card and phone numbers | By field name, at any depth, including APM labels. |
| HTTP headers and bodies, and labels whose name contains `headers`, `body` or `payload` | By field path. Header names stay visible. |
| JSON stored as text, including escaped or truncated JSON | By property name. The remaining text is unchanged. |
| Bearer, Basic and API key credentials, JWTs, private keys, credentials in URLs, `password=…` assignments, email addresses, CPF and CNPJ | By format, in any text, including error messages. |
| Aggregation bucket keys and metric values | By the field behind the aggregation. |

Adjust the rules per connection:

```json
{
  "MASK_FIELDS": ["labels.customer", "document*"],
  "MASK_PATTERNS": ["ORD-\\d{6}"],
  "MASK_ALLOW_FIELDS": ["labels.token_type"]
}
```

| Setting | Behavior |
| --- | --- |
| `MASK_FIELDS` | More fields to mask. A name without dots matches at any depth. A dotted path also covers what is below it. `*` is a wildcard. |
| `MASK_PATTERNS` | More regular expressions, in JavaScript syntax. An invalid one refuses the call. |
| `MASK_ALLOW_FIELDS` | Fields released from the default name rules. Text in them is still checked by format. |

As environment variables, separate fields with commas and write `MASK_PATTERNS` as a JSON array or a single expression.

To see the original values, pass `unmasked: true` on one call. The response states that masking was disabled.

Masking is a safeguard on output. Know its limits:

- The data stays in Elasticsearch, readable by anyone with access. Remove it at ingestion, in the application, the APM agent or an ingest pipeline.
- Sensitive values under an ordinary name and without a recognizable format are not detected. Add them to `MASK_FIELDS`. The same applies to script fields, runtime fields computed from `_source`, and mapping aliases.
- Cursors, `sort` values, `after_key`, document IDs and the queries you send are never masked, so that paging and correlation keep working. Avoid sorting by a sensitive field.
- Kibana objects, ingest pipelines and ILM policies are returned as stored, because masked definitions could not be edited safely.
- Direct JavaScript calls return the original values. Use `createMasker().output(value)` from `masking.mjs` to mask them, and `annotateAggregations(body)` before searching to cover bucket keys.

## Heavy queries

Each Elasticsearch request has 60 seconds to finish. Set `ELASTICSEARCH_TIMEOUT_SECONDS` in a connection, or pass `timeoutSeconds` on one call, to use another limit from 5 to 300 seconds.

When the limit is reached, the server closes the connection, and Elasticsearch cancels the search. Searches also carry a server-side `timeout` two seconds below the limit, which helps when a proxy keeps the connection open. Elasticsearch checks that timeout while it collects documents, so a long final reduce can exceed it. A `timeout` in your own `body` is kept.

For anything longer, use `asyncSearch`:

1. `operation: "submit"` with `index` and `body`. It waits up to `waitSeconds` (default 1, maximum 30) and returns a `search` object. The response is included if the search already finished.
2. `operation: "status"` with that `search` object, to follow progress.
3. `operation: "result"`, to read the response. While the search runs, the response is partial and marked as such.
4. `operation: "delete"`, to free the stored result or cancel a running search.

Elasticsearch keeps the search for `keepAliveMinutes` (default 30, maximum 1,440) in an internal index and then removes it. Passing the argument on `status` or `result` extends the expiry. A search belongs to the connection and credential that submitted it. Results are masked like those of `search`.

## Cluster maintenance

These tools change the cluster. They stay off until you add `ELASTICSEARCH_WRITE_ACCESS` to the connection in the configuration file. Grant only the operations you need, for example `"ELASTICSEARCH_WRITE_ACCESS": "forcemerge"`.

| Operation | Arguments |
| --- | --- |
| `forcemerge` | `index`, and either `onlyExpungeDeletes` (default) or `maxNumSegments`. |
| `delete_by_query` | `index`, `query`, `conflicts` (`abort` or `proceed`, required), and optionally `maxDocs` and `requestsPerSecond`. |
| `put_pipeline` | `name` and the complete `definition`. Optionally `sampleIndex`, `sampleQuery` and `sampleSize` (1–10, default 3) in the preview. |
| `put_ilm_policy` | `name` and the complete `definition`, with `phases`. |
| `put_data_stream` | `name` and `policy`, an existing ILM policy. Creates the data stream when it is missing, and gives it its own policy. |
| `put_rollover_alias` | `name`, an alias of one ordinary index, and `policy`, with a rollover action. |

1. **Preview.** `prepareMaintenance` changes nothing. It returns the concrete indices, matching document counts or the current and proposed definitions, warnings, and an `execute` object. `refused` lists each excluded index with the reason.
2. **Approve.** Review the preview. Its token lasts 5 minutes, works once, and is bound to the connection, operation, targets and arguments. A server restart invalidates it.
3. **Execute.** `executeMaintenance` takes the `execute` object unchanged, repeats every check, and starts the operation.
4. **Follow.** Force merges and deletions run as tasks. Pass the returned `task` to `manageTask` with `operation: "status"`. A delete by query started by this server can be stopped with `operation: "cancel"`. Elasticsearch cannot cancel a force merge.

The tools refuse:

- Wildcards, aliases and data stream names at execution, and more than 20 indices per operation.
- System and hidden indices, except backing indices of data streams.
- An index with a force merge, delete by query or update by query already running on it. The check and the start are separate requests, so an operation started elsewhere in between is not detected.
- Force merges on the write index of a data stream or alias, on indices whose shards are not all started, on a node whose disk use reached `FORCEMERGE_MAX_DISK_PERCENT`, or when the merge could push a node above 90%. The estimate counts one extra copy of the index, or two with `maxNumSegments`.
- Deletions whose query matches every document.
- Definitions that changed after the preview, are identical to the current one, or hold a masked value.

A deletion never removes more documents than the preview counted. It frees disk space only when segments are merged. `onlyExpungeDeletes` rewrites segments in which more than 10% of the documents are deleted (`index.merge.policy.expunge_deletes_allowed`), so it may return less than the estimate. Elasticsearch also keeps recent deletions for a while, usually under a minute, so wait before merging after a deletion. If the merge returned no space, run it again.

With `sampleIndex`, the preview of a pipeline runs the proposal on the latest matching documents through the Elasticsearch simulate API, which stores nothing. `sample` shows each changed field before and after, with sensitive values masked, and reports documents that would fail or be dropped. This needs index `read`. For example, this processor removes a token from JSON stored as text and keeps the field as text, even when the JSON is truncated inside the token:

```json
{"gsub": {
  "field": "labels.context",
  "pattern": "(\"token\"\\s*:\\s*)\"[^\"\\\\]*+(?:\\\\.[^\"\\\\]*+)*+(?:\"|$)",
  "replacement": "$1\"[removed]\"",
  "ignore_missing": true
}}
```

Saving a pipeline or policy replaces the whole definition. The response of an update includes `previousDefinition`, so you can restore it.

## Configuration backup

Save the configuration of a cluster to your machine, and restore it to the same cluster or to another one. A backup holds no documents, so it complements snapshots and does not replace them.

```bash
elastic-mcp backup
elastic-mcp backups
elastic-mcp restore prod-20260115T093000000Z --connection staging --dry-run
```

| Section | Contents |
| --- | --- |
| `ilm_policies`, `ingest_pipelines` | Every policy and pipeline |
| `component_templates`, `index_templates`, `legacy_templates` | Every template |
| `indices` | Settings, mappings and aliases of open indices outside data streams. Hidden and system indices are left out. |
| `spaces` | Kibana spaces |
| `kibana` | Data views, dashboards, visualizations, Lens, maps, saved searches and queries, tags, links, annotation groups, Canvas, connectors and rules of every space. Objects managed by Elastic are left out. |

`backup` accepts `--connection`, `--only` with comma-separated sections, and `--out` with a directory. Backups go to `.elastic-mcp-backups` in your home directory, with owner-only permissions on Linux. Elasticsearch definitions are one JSON file each, convenient to compare or keep in Git, and Kibana objects are NDJSON. `manifest.json` lists the counts and a SHA-256 checksum per file. `verify` checks them. A section that cannot be read is reported, the backup is marked incomplete, and the command exits with status 1.

The files are **not encrypted**. Kibana omits connector secrets and rule API keys, but a definition can hold a credential written in it. Keep the files private.

A Kibana export is built in Kibana's memory, and exporting a whole space at once can crash a small instance. The command lists the objects first, exports 20 at a time, and stops at the first failure. Use `--only` to leave `kibana` out.

`restore` compares the backup with the target, prints what it would write, and asks you to type the connection name. `--dry-run` stops after the comparison. Then it compares again and leaves alone anything that changed meanwhile.

- Missing items are created. Items that differ are kept unless you add `--overwrite`. Before overwriting, the current configuration of those sections is saved as a new backup, and the restore stops if that fails.
- `--only` limits the sections, and `--name 'logs-*'` the items. Letter case is ignored. For Kibana, the pattern matches `type/id` or the title.
- Definitions managed by Elastic, or whose name starts with a dot, are left alone unless you add `--include-managed`.
- `indices` are restored only with `--only indices`. They are created empty and without an ILM policy, even when an index template sets one. An existing index or space is never changed.
- Existing connectors are never replaced, because that would erase their secrets. New connectors need their secrets entered again.
- Restored rules start disabled, including rules that are overwritten.
- Nothing is deleted. Items that exist only in the target stay there.
- The target must run the same Elasticsearch version or a later one.

Restoring needs `ELASTICSEARCH_WRITE_ACCESS` with `restore` or `all`, and `KIBANA_WRITE_ACCESS` set to `all` for spaces and Kibana objects. In a chat, `configBackup` creates, lists, verifies and compares backups. It cannot restore: that runs only in the terminal.

SLM policies, snapshot repositories, enrich policies, cluster settings, users and roles are not included. A pipeline that uses an enrich policy needs that policy in the target first.

### Retention without scheduled deletions

Deleting documents every day leaves dead space, and removing a field rewrites the whole document. When data that expires at different ages is kept in separate data streams, ILM deletes whole indices instead.

1. Create one policy per retention with `put_ilm_policy`. Documents are deleted between `min_age` and `min_age` plus the rollover `max_age` after they arrive, so choose a `max_age` that is a small part of the retention.
2. Create one data stream per retention with `put_data_stream`. The name must match an existing data stream template, for example `traces-apm-short`. The policy is set on that data stream only, so no template is cloned. This needs Elasticsearch 8.19, 9.1 or later.
3. Route documents with a `reroute` processor in a custom pipeline such as `traces-apm@custom`, using `put_pipeline`. Pass `sampleIndex` to see the destination of real documents in `routedTo`.

```json
{"processors": [
  {"remove": {"field": "labels.debug", "ignore_missing": true}},
  {"reroute": {
    "if": "ctx.data_stream?.namespace == 'default' && ['checkout'].contains(ctx.service?.name)",
    "namespace": "short"
  }}
]}
```

Put `remove` before `reroute`, because the processors after a reroute are skipped. The client that sends the documents needs permission to write to the new data stream, or Elasticsearch rejects them, so start with one low-volume service. New rules do not move documents that are already stored.

On an existing data stream, the policy applies to every backing index. The preview lists in `deletedSoon` the indices that are already old enough to be deleted.

`put_rollover_alias` is for an ordinary index written through an alias. It creates an index template and a first index with the same settings and mappings, and moves the writes of the alias to it in one request. The old index stays readable through the alias and is not covered by the policy. Clients that write to the old index by name, or update documents by ID, need to be changed first.

### Required privileges

| Feature | Privilege |
| --- | --- |
| Searches, async searches, logs, traces and investigations | Index `read`. An async search can be read and deleted by the credential that submitted it. |
| `health`, `cluster_settings`, `allocation`, `tasks`, `node_stats` | Cluster `monitor` |
| `indices` | Cluster `monitor` and index `monitor` |
| `analyzeHealth` | Cluster `monitor` and `read_slm`, index `monitor` and `view_index_metadata`, and access to the Kibana status |
| `segments`, `index_stats` | Index `monitor` |
| `mappings`, `settings`, `resolve`, `data_streams`, `ilm_explain` | Index `view_index_metadata` |
| `analyzeStorage` | Index `view_index_metadata` and `monitor`. Add index `read` for `breakdown` and cluster `monitor` for disk use and forecast. |
| `prepareMaintenance` for `forcemerge` | Cluster `monitor`. Index `view_index_metadata` and `monitor`. |
| `prepareMaintenance` for `delete_by_query` | Cluster `monitor`. Index `view_index_metadata` and `read`. |
| `executeMaintenance` | The privileges of the preview, plus index `maintenance` (`forcemerge`), index `delete` (`delete_by_query`), cluster `manage_ingest_pipelines` (`put_pipeline`), cluster `manage_ilm` with index `manage` on the managed indices (`put_ilm_policy`), index `manage` and `create_index` (`put_data_stream`), or cluster `manage_index_templates` with index `manage` and `create_index` (`put_rollover_alias`) |
| `manageTask` | Cluster `monitor`, plus `cancel_task` to cancel |
| `ilm_policy`, preview of `put_ilm_policy` | Cluster `read_ilm` |
| `snapshots` | Cluster `read_slm` for policies and `monitor_snapshot` for snapshots. With only one of them, the response has that half and an `errors` entry. |
| Preview of `put_data_stream` and `put_rollover_alias` | Cluster `read_ilm` and `manage_index_templates`, index `view_index_metadata`, and index `manage` for an existing data stream |
| `ingest_pipelines`, preview of `put_pipeline` | Cluster `read_pipeline` |
| `backup` and comparisons | Cluster `monitor`, `read_ilm`, `read_pipeline` and `manage_index_templates`, index `view_index_metadata`, and read access to the Kibana features, saved objects management, rules and connectors |
| `restore` | The privileges above, plus cluster `manage_ilm`, `manage_ingest_pipelines` and `manage_index_templates`, index `create_index` and `manage` for `indices`, and Kibana write access to spaces and the imported objects |

## Chat examples

### Create and edit in Kibana

For dashboards, grant dashboard write access in the target space and read access to the referenced library items and data. For alerting, the rule type and its consumer determine the required feature privileges. The rule needs access to the indices it evaluates. Actions also need access to their connectors. Ask your Elastic administrator to grant these privileges to the identity behind the Kibana credential. A 403 from Kibana identifies a server-side authorization failure. [Kibana alerting APIs](https://www.elastic.co/docs/api/kibana/group/endpoint-alerting)

**Dashboard example.** First ask for `resource: "library"` in the desired space. Use a returned Lens ID to create a dashboard:

```json
{
  "operation": "create",
  "space": "payments",
  "id": "gateway-overview",
  "attributes": {"title": "Gateway overview", "description": "Payment operations"},
  "libraryPanels": [{"type": "lens", "id": "EXISTING-LENS-ID"}]
}
```

Read it back with `kibana` using `resource: "dashboard"`, its ID, and the same space. To edit its title, call `manageDashboard` with `operation: "update"`, `id`, `space`, the returned saved object `version`, and `attributes: {"title":"New title"}`. Omitted attributes stay intact. For a panel edit, use valid Kibana `panelsJSON` and carry forward the corresponding references. On a version conflict, fetch the latest object before editing again. Dashboard authoring targets Kibana 9.3.x through the documented legacy saved objects API. [Saved object update API](https://www.elastic.co/docs/api/kibana/operation/operation-put-saved-objects-type-id)

**Rule example.** List `rule_types` in the target space to check available types, authorized consumers and action groups. This index threshold rule checks every minute for more than 10 error logs in five minutes. It starts disabled and has no notification actions.

```json
{
  "operation": "create",
  "space": "payments",
  "id": "payment-log-errors",
  "body": {
    "name": "Payment error log count",
    "rule_type_id": ".index-threshold",
    "consumer": "alerts",
    "enabled": false,
    "schedule": {"interval": "1m"},
    "params": {
      "index": ["logs-*"], "timeField": "@timestamp",
      "aggType": "count", "groupBy": "all", "thresholdComparator": ">",
      "threshold": [10], "timeWindowSize": 5, "timeWindowUnit": "m",
      "filterKuery": "service.name: paymentgateway-api-gateway and log.level: error"
    },
    "actions": [], "tags": ["payments"]
  }
}
```

Use `manageRule` with `operation: "enable"` or `"disable"`, the same ID and space to control execution. For `update`, submit the native rule update body, including the schedule, parameters and actions you intend to retain. To deliver notifications, use an existing connector from `resource: "connectors"` and an action group supported by the rule type. Creating a rule defines the condition; Kibana generates alert instances when it evaluates that condition. Providing your own stable ID on create lets you look it up after an interrupted request. [Kibana rule creation API](https://www.elastic.co/docs/api/kibana/operation/operation-post-alerting-rule-id)

### Read and investigate

- “Which indices and data streams match `logs-*`? Show the mapping for `service.name`.”
- “Group errors by service for the last 30 minutes and show one example message per service.”
- “Look up this transaction ID, extract its trace ID, and read all pages. Show the sequence of services, spans, and errors.”

`search` accepts an Elasticsearch Search API body and returns the response, including aggregations, totals, and timeout indicators, with [sensitive values masked](#sensitive-data-masking). `logs` uses ECS fields and defaults to up to 100 events. Use `search` for custom schemas.

`tracePage` returns full documents, with sensitive values masked, and sorts by timestamp with a point-in-time (PIT) tiebreaker. Resubmit the cursor with the same ID, kind, and index until `cursor: null`. If you stop early, pass `pit` to `closeCursor`. The cursor expires after two minutes of inactivity. Restart the read if it expires. The results cover retained, visible documents in the selected indices. Cross-service correlation uses `trace.id`.

## Use from JavaScript

Save this example as `summary.mjs` next to `elastic.mjs`, or adjust the import path. Run `node ./summary.mjs YOUR_TRACE_ID`. The generator reads every page and releases the snapshot when iteration ends. This example counts events by service without printing every document.

```js
import { events } from './elastic.mjs';

const counts = new Map();
for await (const { _source } of events({ kind: 'trace', id: process.argv[2] })) {
  const service = _source.service?.name ?? _source['service.name'] ?? '(unknown service)';
  counts.set(service, (counts.get(service) ?? 0) + 1);
}
console.table(Object.fromEntries(counts));
```

To print the three longest spans without the full sequence, run this command in PowerShell or Bash:

```powershell
node --input-type=module -e "import { analyzeTrace } from './elastic.mjs'; const r = await analyzeTrace({id:process.argv[1],top:3,limit:0}); console.table(r.slowestSpans);" YOUR_TRACE_ID
```

To query a connection other than the active one from JavaScript, wrap the call: `await withConnection('staging', () => search({index: 'logs-*', body: {size: 1}}))`. Import `withConnection` from `config.mjs`.

## Advanced investigations

Open a new Codex chat or reconnect the server in Claude Code to refresh the tool list. Ask a question in natural language or pass one of the following `mode` values to `investigate`.

### A single request

| Mode | What it shows |
| --- | --- |
| `waterfall` | Pass `traceId` to see relative start, parent, duration, own time, and uncovered intervals. Own time subtracts the union of visible direct-child intervals inside the parent. The candidate critical chain follows the last contained child to finish at each level. Check for parallel or asynchronous work before drawing causal conclusions. |
| `quality` | Find duplicate IDs, missing parents, invalid durations, spans outside the parent interval, and signs of sampling or dropped spans. An asynchronous child may legitimately finish after its parent. |
| `traceDiff` | Compare `traceId` (before) with `otherTraceId` (after). Events are aligned by service, operation, type, subtype, destination, and occurrence number. Results include added and removed calls and duration changes. |
| `errorStory` | See the first observed failure, propagation, candidate retries, entry outcome, and correlated logs. Set `spanId` to focus on an exact link. Logs without a trace ID may be matched approximately by service within five seconds. |

### Compare requests and periods

| Mode | What it shows |
| --- | --- |
| `period` | Compare counts, failures, mean latency, and p50/p95/p99 by operation. Results include traffic share, the effect of traffic mix on the mean, changes within operations, and estimated total excess time in milliseconds. Negative excess time indicates a reduction. |
| `baseline` | Compare the same UTC window across 1–8 prior weeks using `weeks`. Returns weekly volumes and the empirical range of observed p95 values. |
| `onset` | Find the first two consecutive degraded intervals relative to the reference window. Set `minutes`, `factor` (default 1.5), and `minCount` (default 5). The series includes empty intervals, volumes, and examples. |
| `versions` | Compare versions by environment, service, and operation. The `simultaneous` result covers intervals in which at least two versions received traffic. |
| `instances` | Examine concentration by node, pod, or host. Pass field names in `fields` to compare zones or replicas. Results include volume, error rate, percentiles, and examples. |
| `metrics` | Specify numeric `fields` and an `index` pattern covering both metrics and transactions. Compare bucket means with p95 latency, inspect peaks and the first rise of at least 50%, and check Pearson correlation when at least three paired buckets have sufficient variance. |
| `examples` | Find typical, near-p95, and failed traces, plus examples of each observed trace shape. |

Pass `since` (inclusive) and `until` (exclusive) as ISO 8601 timestamps with a time zone. Period analyses default to the last 30 minutes. Omitting both bounds on a trace-specific analysis searches the available history. Use `compare: "previous"`, `"day"`, or `"week"` for a reference window of equal duration. Set `previousSince` and `previousUntil` for explicit bounds, including when local time has changed. For completed periods, supply two absolute timestamps in the past.

### Patterns, databases, errors, and messaging

| Mode | What it shows |
| --- | --- |
| `patterns` | Compare slow and typical traces for an operation, or use `cohort: "error"` to group failed entries. Set `slowMs` or use the observed p95. Use `n` and `maxN` for lengths of 2–12 spans. The analysis counts parent–child chains and nonoverlapping sibling sequences. Inspect occurrences, distinct traces per cohort, prevalence differences, examples, shapes, and the first position where the most common operations differ. |
| `repetitions` | Find possible N+1 calls and retries grouped by trace, transaction, parent, service, destination, and normalized operation. Review repetition counts, overlap, occupied time, and intervals between attempts. Results identify retries inferred from a preceding failure. |
| `database` | Compare normalized database queries across periods. Inspect frequency, duration per execution, and summed span time to distinguish changes in cost from changes in volume. |
| `errors` | Group by Elastic error key or normalized message, type, cause, and available stack frames. Inspect hourly history, versions, services, and first and last occurrences observed in the selected windows. |
| `masked` | Find successful entries with an internal failure or observed retry. Inspect examples for recovery, fallback, or an independent parallel failure. |
| `messages` | Correlate publishing and consumption by message ID. Use `messageFields` for custom fields. Inspect explicit cross-trace links, queue time, processing time, repeated consumption, and redelivery flags. A conversation ID can group several messages. Check the documents before concluding that delivery was duplicated. |
| `business` | Pass `businessField` and `businessValue` to look up an order, NSU, or other exact identifier. Returns matches and expands up to 1,000 discovered trace IDs within the window and budget. Choose a field mapped for exact matching. |
| `fields` | Inspect mapping types, search and aggregation capabilities, document coverage, and example values. Use `fields` for custom metadata. Capabilities come from the field capabilities API. Coverage is measured over the documents read. |

### Dependencies

Ask **“Which Gateway operations called Provider A directly or indirectly? Open an example of each path.”** In `getDependencies`, set `destination` to find callers, `origin` to inspect outbound calls, or both to search for paths. Use `service` and `operation` to select the entry transaction. Omit them to include entries from multiple services.

```json
{
  "origin": "Gateway",
  "destination": "Provider A",
  "environment": "prod",
  "since": "2026-11-26T14:00:00-03:00",
  "until": "2026-11-26T14:30:00-03:00",
  "aliases": {"api.provider-a.example": "Provider A"}
}
```

| Result | How to use it |
| --- | --- |
| `edges` | Compare callers, source operations, destinations, environments, call volume, distinct traces, failures, p95, and examples per pair. An exit span identifies its recorded target. A parent link to a receiving transaction lets you compare both sides using `deltaMs`. |
| `observedPaths` | Follow direct or indirect paths reconstructed through parent links within one trace. Each hop includes its evidence. |
| `asyncPaths` | Follow a producer, queue when identified, and consumer, including across traces. Results preserve the field and value used for correlation. |
| `composedPaths` | Explore possible routes built from edges across multiple traces. The search explores up to five hops and reports its budget. |
| `conditionalUsage` and `ordering` | Compare exposed entries, calls per entry, and timing between consecutive calls. Select an entry service and operation to measure usage for that operation. |
| `messages` mode | Inspect messaging alongside the dependency graph. Correlation fields and span links can connect separate traces. |

Use `analyzeDependencyImpact` with the same filters and `compare` to investigate an incident. It compares new, missing, and existing edges, counts exposed and failed entries, and shows observed recoveries and candidate retries or fallbacks. The time series relates edge health to entry outcomes and volume. Use the `dependencies`, `dependenciesDiff`, and `impact` modes for these analyses through `investigate`.

For example, a failed call to Provider A followed by a successful call to B under the same parent is a fallback candidate. Check the evidence against application behavior. If only the caller is instrumented, you can measure caller-observed time. Separating network time from remote execution requires additional evidence.

### Generate a reproducible report

`report` returns Markdown in `result.markdown` with the time window, per-operation metrics, IDs, filters, executed queries, and coverage. Set `KIBANA_URL` and pass a `dataViewId` covering the relevant indices to include Discover document links. Run the following as an `.mjs` file alongside the modules to save the report locally.

```js
import { writeFile } from 'node:fs/promises';
import { investigate } from './investigate.mjs';

const args = {
  mode: 'report', service: 'Gateway', environment: 'prod',
  since: '2026-11-26T14:00:00-03:00', until: '2026-11-26T14:30:00-03:00',
  compare: 'previous', maxDocs: 20000, maxPages: 50
};
const { result, complete, coverage } = await investigate(args);
await writeFile('incident.md', result.markdown, 'utf8');
console.log({ complete, coverage });
```

### Query budgets and interpretation

- `maxDocs` caps documents across the investigation (default 5,000, maximum 100,000). `maxPages` caps pages (default 30, maximum 1,000). `maxSeconds` controls when new pages can start (default 45, maximum 600). An in-flight request or snapshot cleanup can extend past that deadline. The reader reserves part of the budget for reference and correlation queries.
- Each search uses a PIT sorted by ascending timestamp. `coverage` includes the index, query, eligible documents, documents read, pages, and distinct observed traces. `complete: false` means at least one search was incomplete. A chronological cutoff can bias percentiles and patterns. Narrow the window or index selection, or increase the budget.
- `limit` caps example tables (default 25, maximum 250). Search completeness applies to the query. Retention, sampling, instrumentation, and window boundaries can still leave a trace with missing parents or children.
- `query` accepts an additional Query DSL filter applied before reconstruction. Filtering documents by span type, service, or message ID can remove events needed for the graph. To scope an entry operation while retaining downstream calls, use the `service` and `operation` arguments.
- For large pattern searches, start with small `n` and `maxN` values and select the relevant service and operation. Timestamps, durations, and outcomes use Elastic APM/ECS fields. Supply custom metric, business ID, and messaging fields according to your mappings.

### Run the tests

From the project root, run the suites. The first exercises every investigation mode against simulated Elasticsearch responses. The second starts the MCP process over stdio and uses a temporary loopback HTTP server. The third covers the setup command and multiple connections. The others cover one feature each. All use test data and never contact a real cluster.

```powershell
node ./tests/investigation-test.mjs
node ./tests/test-elastic.mjs
node ./tests/config-test.mjs
node ./tests/diagnostics-test.mjs
node ./tests/storage-test.mjs
node ./tests/masking-test.mjs
node ./tests/async-search-test.mjs
node ./tests/maintenance-test.mjs
```

## Troubleshooting

| Symptom | What to check |
| --- | --- |
| The MCP client connects, but the first query asks for a URL | Run `elastic-mcp list` as the user running the client to see the file in use, then `elastic-mcp test`. |
| HTTP 401 or 403 | Check the credential for the requested service, its expiration, and index or space privileges. See [Required privileges](#required-privileges). If cluster monitoring is restricted, try a search on an authorized index. |
| `no complete response within … s` | Narrow the time range or index, raise `timeoutSeconds`, or use `asyncSearch`. |
| Connection or certificate failure | Check the VPN, host, port, proxy prefix, and CA. The server accepts remote HTTPS and loopback HTTP. |
| Documents are returned but there are no spans | Inspect `_source` with `tracePage`. Check `processor.event`, APM index patterns, and `transaction.sampled`. Use `search` with the actual field names for custom schemas. |
| A transaction query returns a missing parent | Repeat the lookup by `trace.id` to include the calling service. Check index coverage and retention if the parent is still missing. |
| Claude Code cannot find the server | Run `claude mcp get elastic-mcp` as the same user. Verify the Node.js and script paths, then inspect the connection in `/mcp`. |

## Migrate from earlier names

The project was previously named Elastic Code Mode and, before that, Elastic Reader. Register `elastic-mcp` in your client and verify the connection. Then remove the old registration in the corresponding client, for example `codex mcp remove elastic-code-mode` or `claude mcp remove --scope user elastic-code-mode` (use `elastic-reader` for the oldest name).

For an explicit configuration path, the server checks `ELASTIC_MCP_CONFIG` first, then the legacy `ELASTIC_CODE_MODE_CONFIG` and `ELASTIC_READER_CONFIG`. Otherwise, it uses `.elastic-mcp.json` in your user profile and falls back to `.elastic-code-mode.json` and then `.elastic-reader.json`. A saved display time zone in `.elastic-code-mode-timezone.json` is still read until you save a new one, which is written to `.elastic-mcp-timezone.json`. Rename the files in your profile to adopt the new name.
