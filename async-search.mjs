import {es, indexPath, activeConnection} from './elastic.mjs';

function whole(value, fallback, min, max, label) {
  const n = value ?? fallback;
  if (!Number.isInteger(n) || n < min || n > max) throw Error(label + ' must be between ' + min + ' and ' + max + '.');
  return n;
}
const iso = millis => Number.isFinite(millis) ? new Date(millis).toISOString() : undefined;
const describe = (r, connection) => ({search:{id:r.id, connection}, running:r.is_running, partial:r.is_partial, startedAt:iso(r.start_time_in_millis),
  completedAt:iso(r.completion_time_in_millis), expiresAt:iso(r.expiration_time_in_millis)});

export async function asyncSearch({operation, index, body, search, waitSeconds, keepAliveMinutes}) {
  const connection = activeConnection();
  const keepAlive = fallback => whole(keepAliveMinutes, fallback, 1, 1440, 'keepAliveMinutes') + 'm';
  const wait = fallback => whole(waitSeconds, fallback, 0, 30, 'waitSeconds') + 's';
  if (operation === 'submit') {
    if (!body || Array.isArray(body) || typeof body !== 'object') throw Error('Informe um objeto Query DSL.');
    // keep_on_completion guarantees an ID even when the search finishes within the wait.
    const r = await es('POST', '/' + indexPath(index) + '/_async_search?keep_on_completion=true&allow_partial_search_results=false&wait_for_completion_timeout=' + wait(1) + '&keep_alive=' + keepAlive(30), body);
    return {...describe(r, connection), response:r.is_running ? undefined : r.response,
      next:r.is_running ? 'Call status or result with this search object, then delete it.' : 'Finished. Call delete with this search object to free the stored result.'};
  }
  if (!['status','result','delete'].includes(operation)) throw Error('Choose submit, status, result or delete.');
  if (!search || typeof search.id !== 'string' || !/^[a-zA-Z0-9_=-]{1,2000}$/.test(search.id) || typeof search.connection !== 'string') {
    throw Error('Pass the search object returned by submit, with id and connection.');
  }
  if (search.connection !== connection) throw Error('This search belongs to connection "' + search.connection + '", which is no longer active.');
  const id = encodeURIComponent(search.id);
  try {
    if (operation === 'delete') {
      await es('DELETE', '/_async_search/' + id);
      return {search, deleted:true, note:'The stored result was removed. A search still running was cancelled.'};
    }
    const extend = keepAliveMinutes === undefined ? '' : '&keep_alive=' + keepAlive();
    if (operation === 'status') {
      const r = await es('GET', '/_async_search/status/' + id + extend.replace('&', '?'));
      return {...describe(r, connection), shards:r._shards, completionStatus:r.completion_status};
    }
    const r = await es('GET', '/_async_search/' + id + '?wait_for_completion_timeout=' + wait(1) + extend);
    return {...describe(r, connection), response:r.response, ...(r.is_running && {note:'Still running. Any hits or aggregations shown are partial.'})};
  } catch (err) {
    if (err.status === 404) throw Error('The search was not found. It expired, was deleted, or was submitted with another credential.');
    throw err;
  }
}
