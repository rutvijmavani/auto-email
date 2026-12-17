// Finds ids in a request or a reply (an application id, a draft id, ...). A site that saves each
// page must tie the pages together somehow, and that tie is such an id. F.stepIds.track() says, for
// each request, which ids it sent, which came back, and which were already seen on an earlier click.
((F) => {
  const GUID = '[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}';
  const MIXED = '(?=[A-Za-z0-9_-]*\\d)(?=[A-Za-z0-9_-]*[A-Za-z])[A-Za-z0-9_-]{12,64}';   // letters and digits together
  const NUMBER = `\\d{${AUTOFILL_ID_MIN_LEN},}`;
  const PATTERN = new RegExp(`\\b(?:${GUID}|${MIXED}|${NUMBER})\\b`, 'gi');
  const MEMORY_KEY = 'jco-ids';

  const idsIn = (text) => [...new Set(String(text || '').match(PATTERN) || [])];

  let known = new Set();
  try { known = new Set(JSON.parse(sessionStorage.getItem(MEMORY_KEY) || '[]')); } catch (_) { /* locked frame */ }
  const remember = (ids) => {
    ids.forEach((id) => { known.delete(id); known.add(id); });   // newest last
    known = new Set([...known].slice(-AUTOFILL_ID_MEMORY));
    try { sessionStorage.setItem(MEMORY_KEY, JSON.stringify([...known])); } catch (_) { /* locked frame */ }
  };

  F.stepIds = {
    idsIn,
    // One finished request: { url, text, reply } -> { sent, received, reused } (all of them; the log trims).
    track: (request) => {
      const sent = idsIn(`${request.url} ${decodeURIComponentSafe(request.text)}`);
      const received = idsIn(request.reply);
      const reused = sent.filter((id) => known.has(id));
      remember([...sent, ...received]);
      return { sent, received, reused };
    },
    // What goes in the click log: your own answers are never ids.
    forLog: (ids, answers) => Object.fromEntries(Object.entries(ids).map(([kind, list]) =>
      [kind, list.filter((id) => !answers.includes(F.norm(id))).slice(0, AUTOFILL_ID_PER_REQUEST)])),
  };

  function decodeURIComponentSafe(text) {
    try { return decodeURIComponent(String(text || '').replace(/\+/g, ' ')); } catch (_) { return String(text || ''); }
  }
})(window.JcoFill);
