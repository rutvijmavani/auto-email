// The application log, sending side (design 11.8), in the background worker (loaded by ../background.js).
// Ready fills (numbers only) wait in the outbox until the VM confirms them, then they are removed. If
// the VM cannot be reached, or nobody is signed in, they stay and are sent again at the next Submit,
// when the browser starts and on the retry alarm. The VM ignores a fill it already has.
// Uses _inTurn from autofill/background.js and Account from account.js.

const _FILL_OUTBOX_KEY = 'af-fill-outbox';   // [{ row, ready }]: ready = when Submit happened
const _FILL_SEND_ALARM = 'af-fill-send';
let _fillSending = null;

async function _fillOutbox() {
  return (await chrome.storage.local.get(_FILL_OUTBOX_KEY))[_FILL_OUTBOX_KEY] || [];
}

async function _fillOutboxAdd(rows) {
  const waiting = await _fillOutbox();
  const known = new Set(waiting.map((item) => item.row.fill_id));
  const fresh = rows.filter((row) => !known.has(row.fill_id)).map((row) => ({ row, ready: Date.now() }));
  await chrome.storage.local.set({ [_FILL_OUTBOX_KEY]: [...waiting, ...fresh] });
}

async function _fillOutboxRemove(ids) {
  const gone = new Set(ids);
  await chrome.storage.local.set({
    [_FILL_OUTBOX_KEY]: (await _fillOutbox()).filter((item) => !gone.has(item.row.fill_id)),
  });
}

// The next fills to send. A fill the VM never took for AUTOFILL_FILL_LOG_KEEP_MS is dropped.
async function _fillBatch() {
  const fresh = (await _fillOutbox()).filter((item) => Date.now() - item.ready < AUTOFILL_FILL_LOG_KEEP_MS);
  await chrome.storage.local.set({ [_FILL_OUTBOX_KEY]: fresh });
  return fresh.slice(0, AUTOFILL_FILL_LOG_BATCH);
}

async function _postFills(token, rows) {
  return fetch(`${await Account.getApiBase()}${AUTOFILL_FILL_LOG_PATH}`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json', Authorization: `Bearer ${token}` },
    body: JSON.stringify({ fills: rows }),
    signal: AbortSignal.timeout(FETCH_TIMEOUT_MS),
  });
}

// One send at a time. Stops at the first failure; the alarm tries again.
function sendFills() {
  _fillSending ||= (async () => {
    for (;;) {
      const batch = await _inTurn(_fillBatch);
      if (!batch.length) return;
      const token = await Account.token();
      if (!token) return;   // not signed in: they wait
      const response = await _postFills(token, batch.map((item) => item.row));
      // A 400 says the message itself is wrong: sending it again would block every later fill.
      if (!response.ok && response.status !== 400) return;
      // Remove only what the VM says it took (the first `taken` fills); a 400 takes the whole batch off.
      let taken = batch.length;
      if (response.ok) {
        const answer = await response.json().catch(() => ({}));
        taken = Number.isInteger(answer.taken) ? Math.min(answer.taken, batch.length) : batch.length;
        if (taken <= 0) return;   // nothing taken: try again later
      }
      await _inTurn(() => _fillOutboxRemove(batch.slice(0, taken).map((item) => item.row.fill_id)));
    }
  })().catch(() => {}).finally(() => { _fillSending = null; });
  return _fillSending;
}

chrome.alarms.create(_FILL_SEND_ALARM, { periodInMinutes: AUTOFILL_SEND_RETRY_MINUTES });
chrome.alarms.onAlarm.addListener((alarm) => {
  if (alarm.name === _FILL_SEND_ALARM) sendFills();
});
sendFills();
