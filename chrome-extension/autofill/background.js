// Autofill's part of the background worker (loaded by ../background.js).
// A web page cannot call the server on this PC, so the pages ask here.

// ── Open the panel on a page where it did not appear by itself ──────────────

chrome.runtime.onInstalled.addListener(() => {
  chrome.contextMenus.removeAll(() => chrome.contextMenus.create({
    id: 'open-fill-panel', title: 'Open autofill panel', contexts: ['all'],
  }));
});

// Run as a script, not a message: fill.js listening for messages would swallow SHOW_OVERLAY.
chrome.contextMenus.onClicked.addListener((info, tab) => {
  if (info.menuItemId !== 'open-fill-panel') return;
  chrome.scripting.executeScript({
    target: { tabId: tab.id, frameIds: [info.frameId || 0] },
    func: () => window.__openFillPanel?.(),
  }).catch(() => {});
});

// ── Relay to the local server ───────────────────────────────────────────────

function _askServer(path, body) {
  return fetch(AUTOFILL_SERVER + path, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify(body),
  });
}

// One line in the server's log from the background worker (the same as F.log in a page).
function _log(where, what, level = 'info') {
  _askServer('/log', { where, what: String(what), level, host: 'background' }).catch(() => {});
}

chrome.runtime.onMessage.addListener((msg, sender, sendResponse) => {
  if (msg.type !== 'AUTOFILL') return false;
  _askServer(msg.path, msg.body)
    .then((r) => r.json())
    .then(sendResponse)
    .catch((e) => {
      console.warn('[autofill] server not reached:', msg.path, e.message);   // the server's own log cannot hold this one: it is down
      sendResponse({ error: AUTOFILL_SERVER_DOWN });
    });
  return true;   // the reply comes later
});

// ── Drafts: kept until you submit, then until the server has them ───────────
// docs/autofill-question-matching-design.md, "Drafts and commit".

const _DRAFT_PREFIX = 'af-draft:';
const _OUTBOX_KEY = 'af-outbox';          // submitted, not yet confirmed by the server
const _RETRY_ALARM = 'af-send';
let _draftTurn = Promise.resolve();
let _sending = null;

// One change to storage at a time: two quick messages must not overwrite each other.
function _inTurn(job) {
  const run = _draftTurn.then(job);
  _draftTurn = run.catch(() => {});
  return run;
}

async function _readDraft(key) {
  const name = _DRAFT_PREFIX + key;
  const draft = (await chrome.storage.local.get(name))[name];
  return draft && Date.now() - draft.edited < AUTOFILL_DRAFT_KEEP_MS ? draft : null;
}

async function _outbox() {
  return (await chrome.storage.local.get(_OUTBOX_KEY))[_OUTBOX_KEY] || [];
}

// answers: the fields on the page now; an empty value means the user cleared that field.
async function _keepDraft({ key, company, answers, submitted }) {
  const name = _DRAFT_PREFIX + key;
  const old = await _readDraft(key);
  const fields = new Map(old?.fields || []);
  let changed = false;
  for (const { field, ...answer } of answers) {
    if (!answer.value) {
      changed = fields.delete(field) || changed;
    } else if (fields.get(field)?.value !== answer.value) {
      // An unchanged value keeps what was first known about it, e.g. that the user typed it.
      fields.delete(field);               // the latest edit goes last: the server takes them in order
      fields.set(field, answer);
      changed = true;
    }
  }
  const draft = {
    company: company || old?.company || '',
    fields: [...fields],
    edited: changed || !old ? Date.now() : old.edited,
  };
  if (!submitted) {
    if (fields.size) await chrome.storage.local.set({ [name]: draft });
    else await chrome.storage.local.remove(name);
    return { count: fields.size };
  }
  if (!fields.size) return { count: 0 };
  const id = `${Date.now()}-${Math.random()}`;
  const outbox = [...await _outbox(), { id, company: draft.company, answers: [...fields.values()] }];
  await chrome.storage.local.set({ [_OUTBOX_KEY]: outbox });
  await chrome.storage.local.remove(name);
  return { count: fields.size, id };
}

// Oldest first, and stop at the first failure: the latest submit must win.
function _sendOutbox() {
  _sending ||= (async () => {
    for (;;) {
      const [next] = await _outbox();
      if (!next) return;
      const response = await _askServer('/save', { company: next.company, answers: next.answers });
      const reply = await response.json();
      if (!response.ok || reply.error) {
        _log('outbox', `the server did not take ${next.answers.length} answers (HTTP ${response.status}${reply.error ? `, ${String(reply.error).slice(0, 120)}` : ''}): kept, will retry`, 'warn');
        return;
      }
      _log('outbox', `the server took ${next.answers.length} answers for an application (saved ${reply.saved ?? '?'})`);
      await _inTurn(async () => chrome.storage.local.set({
        [_OUTBOX_KEY]: (await _outbox()).filter((item) => item.id !== next.id),
      }));
    }
  })().catch((e) => _log('outbox', `could not send saved answers (${e.message}): kept, will retry`, 'warn'))
    .finally(() => { _sending = null; });   // server off: the alarm tries again
  return _sending;
}

async function _dropOldDrafts() {
  const all = await chrome.storage.local.get(null);
  const old = Object.keys(all).filter((name) => name.startsWith(_DRAFT_PREFIX)
    && Date.now() - all[name].edited >= AUTOFILL_DRAFT_KEEP_MS);
  if (old.length) await chrome.storage.local.remove(old);
}

chrome.runtime.onMessage.addListener((msg, sender, sendResponse) => {
  if (msg.type === 'AUTOFILL_DRAFT_GET') {
    _inTurn(() => _readDraft(msg.key))
      .then((draft) => sendResponse({ fields: draft?.fields || [] }))
      .catch((e) => { _log('draft', `could not read the draft (${e.message})`, 'error'); sendResponse({ fields: [] }); });
    return true;
  }
  if (msg.type !== 'AUTOFILL_DRAFT') return false;
  _inTurn(() => _keepDraft(msg))
    .then(async ({ count, id }) => {
      if (id) await _sendOutbox();
      const queued = !!id && (await _outbox()).some((item) => item.id === id);
      sendResponse({ count, queued });
    })
    .catch((e) => { _log('draft', `could not keep the draft (${e.message})`, 'error'); sendResponse({ error: e.message }); });
  return true;
});

chrome.alarms.create(_RETRY_ALARM, { periodInMinutes: AUTOFILL_SEND_RETRY_MINUTES });
chrome.alarms.onAlarm.addListener((alarm) => {
  if (alarm.name !== _RETRY_ALARM) return;
  _sendOutbox();
  _inTurn(_dropOldDrafts);
});
_sendOutbox();
