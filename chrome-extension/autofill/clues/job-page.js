// Gets the job's own page in the background and reads it with the same reading as this page
// (clues/read.js). A page the server builds is read from the reply; a page drawn by script
// (Oracle) comes back as an empty shell, so it is opened in a hidden frame of the same site and
// read once it settles. It decides nothing; a platform may name the page ("jobPageUrl").
((F) => {
  const { wordsOf, readDocument } = F.clueRead;

  const jobPageUrl = () => {
    const own = F.platforms.map((p) => p.jobPageUrl?.()).find(Boolean);
    if (own) return own;
    const params = new URLSearchParams(location.search);
    const ids = new URLSearchParams(AUTOFILL_DRAFT_ID_PARAMS.filter((name) => params.has(name)).map((name) => [name, params.get(name)]));
    const path = location.pathname.replace(AUTOFILL_DRAFT_PAGE_PATH, '');
    // Nothing names a job and the path is this page's own: the "job page" would be this site's bare portal
    // address, and opening that signs the person out (SuccessFactors). There is no job page to read then.
    if (!ids.size && path === location.pathname) return null;
    return `${location.origin}${path}${ids.size ? `?${ids}` : ''}`;
  };

  const fromReply = async (url) => {
    const reply = await fetch(url, { credentials: 'omit' });
    return reply.ok ? new DOMParser().parseFromString(await reply.text(), 'text/html') : null;
  };

  const fromFrame = (url) => new Promise((resolve) => {
    const frame = document.createElement('iframe');
    frame.name = AUTOFILL_CLUE_FRAME_NAME;
    frame.style.cssText = 'position:fixed;width:1px;height:1px;opacity:0;pointer-events:none;border:0';
    frame.src = url;
    let last = -1;
    let tries = 0;
    const poll = setInterval(() => {
      let doc = null;
      try { doc = frame.contentDocument; } catch (e) { /* another site's page: unreadable */ }
      const size = doc?.body ? wordsOf(doc).length : 0;
      const settled = size >= AUTOFILL_CLUE_SHELL_CHARS && size === last;
      last = size;
      tries += 1;
      if (settled || tries >= AUTOFILL_CLUE_FRAME_TRIES) {
        clearInterval(poll);
        const record = doc?.body ? readDocument(doc) : null;
        frame.remove();
        resolve(record);
      }
    }, AUTOFILL_CLUE_FRAME_WAIT_MS);
    document.body.append(frame);
  });

  // The job page as a record: from the reply when it has words, else from a hidden frame.
  const record = async () => {
    const url = jobPageUrl();
    if (!url) return null;
    const doc = await fromReply(url);
    const read = doc && readDocument(doc);
    return read && read.text.length >= AUTOFILL_CLUE_SHELL_CHARS ? read : fromFrame(url);
  };

  F.clueJobPage = { record };
})(window.JcoFill);
