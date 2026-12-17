// The application log, storage side (design 11.8), in the background worker (loaded by ../background.js).
// The fills of an application not yet submitted are "open": kept here, recounted as the page changes,
// never sent. Submit makes them "ready": they move to the outbox (fill-send.js). An open fill that
// is never submitted is dropped after the same time as a draft. Uses _inTurn from autofill/background.js.

const _FILLS_PREFIX = 'af-fills:';

async function _openFills(key) {
  const name = _FILLS_PREFIX + key;
  const kept = (await chrome.storage.local.get(name))[name];
  return kept && Date.now() - kept.edited < AUTOFILL_DRAFT_KEEP_MS ? kept.fills : [];
}

// One message of fill-log.js: a new fill, what the boxes hold now, and/or "the application was sent".
async function _logFills({ key, fill, values, sent }) {
  const before = await _openFills(key);
  let fills = fill && !before.some((f) => f.id === fill.id) ? [...before, fill] : before;
  if (values) fills = fills.map((f) => FillCount.recount(f, values));
  const name = _FILLS_PREFIX + key;
  if (sent && fills.length) {
    await _fillOutboxAdd(fills.map(FillCount.toRow));
    await chrome.storage.local.remove(name);
    return { open: 0, ready: true };
  }
  if (!fills.length) {
    await chrome.storage.local.remove(name);
  } else if (JSON.stringify(fills) !== JSON.stringify(before)) {
    await chrome.storage.local.set({ [name]: { edited: Date.now(), fills } });
  }
  return { open: fills.length, ready: false };
}

async function _dropOldFills() {
  const all = await chrome.storage.local.get(null);
  const old = Object.keys(all).filter((name) => name.startsWith(_FILLS_PREFIX)
    && Date.now() - all[name].edited >= AUTOFILL_DRAFT_KEEP_MS);
  if (old.length) await chrome.storage.local.remove(old);
}

chrome.runtime.onMessage.addListener((msg, sender, sendResponse) => {
  if (msg.type !== 'AUTOFILL_FILL_LOG') return false;
  _inTurn(() => _logFills(msg))
    .then(({ open, ready }) => {
      sendResponse({ open });
      if (ready) sendFills();
    })
    .catch((e) => sendResponse({ error: e.message }));
  return true;
});

chrome.alarms.onAlarm.addListener((alarm) => {
  if (alarm.name === _FILL_SEND_ALARM) _inTurn(_dropOldFills);
});
