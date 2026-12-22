// A private log of what the browser sent while an application was open (background worker only).
// It is how "did the Submit click really send the form?" is read from facts instead of inferred.
// Metadata only: method, address without query string, type, status, time, and the NAMES of posted form
// fields. Never kept: values, cookies, headers, response bodies. Diagnosis only: nothing decides on it.
// "Copy all reports" in the scan panel copies it with the click log; both are matched by time (field "at").

const _requestStart = new Map();   // requestId -> what is known when the request leaves; gone when it ends
let _requestRows = [];             // finished, not yet written
let _requestFlush = null;
let _requestWriting = Promise.resolve();

function _pageHost(details) {
  try { return new URL(details.initiator || details.url).hostname; } catch (_) { return ''; }
}

function _noQuery(url) {
  try { const u = new URL(url); return u.origin + u.pathname; } catch (_) { return ''; }
}

// Names of the form fields a request posts (a JSON or file body has none to name).
function _postedFields(body) {
  if (!body) return undefined;
  if (body.formData) return Object.keys(body.formData).slice(0, AUTOFILL_REQUEST_FIELDS_MAX);
  return [];
}

function _writeRequests() {
  _requestFlush = null;
  const rows = _requestRows;
  _requestRows = [];
  _requestWriting = _requestWriting.then(async () => {
    const stored = (await chrome.storage.local.get(AUTOFILL_REQUEST_LOG_KEY))[AUTOFILL_REQUEST_LOG_KEY] || [];
    await chrome.storage.local.set({ [AUTOFILL_REQUEST_LOG_KEY]: [...stored, ...rows].slice(-AUTOFILL_MAX_REQUESTS) });
  }).catch((e) => console.warn('[autofill] request log not written:', e.message));
}

function _finishRequest(details, error) {
  const start = _requestStart.get(details.requestId);
  _requestStart.delete(details.requestId);
  _requestRows.push({
    at: new Date(start?.at || details.timeStamp).toISOString(),
    ms: start ? Math.round(details.timeStamp - start.at) : undefined,
    tab: details.tabId,
    frame: details.frameId,
    from: _pageHost(details),
    method: details.method,
    type: details.type,
    url: _noQuery(details.url),
    status: error ? undefined : details.statusCode,
    error: error ? details.error : undefined,
    fields: start?.fields,
  });
  _requestFlush ||= setTimeout(_writeRequests, AUTOFILL_REQUEST_FLUSH_MS);
}

const _logged = (details) => details.tabId >= 0 && !AUTOFILL_REQUEST_SKIP_TYPES.includes(details.type)
  && autofillFollowsHost(_pageHost(details));

const _requestFilter = { urls: ['https://*/*'] };
chrome.webRequest.onBeforeRequest.addListener((details) => {
  if (!_logged(details)) return;
  _requestStart.set(details.requestId, { at: details.timeStamp, fields: _postedFields(details.requestBody) });
}, _requestFilter, ['requestBody']);
chrome.webRequest.onCompleted.addListener((details) => { if (_logged(details)) _finishRequest(details, false); },
  _requestFilter);
chrome.webRequest.onErrorOccurred.addListener((details) => { if (_logged(details)) _finishRequest(details, true); },
  _requestFilter);
