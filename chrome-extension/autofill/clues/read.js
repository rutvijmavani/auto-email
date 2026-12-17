// Reads one page into a clue record: where a company's name may stand ("names"), where the job's
// name may stand ("titles") and the page's words ("text"). It reads only. It fetches nothing,
// decides nothing and knows no site: getting pages is clues/job-page.js, deciding is clues/decide.js.
((F) => {
  // The outer page when this page is a frame inside a page of the same site (a form drawn inside
  // a frame keeps the company's name on the page around it). Null when there is none or it is
  // another site's (the browser then refuses the read).
  const wallDocument = () => {
    if (window === window.top) return null;
    try { return window.top.document?.body ? window.top.document : null; } catch (e) { return null; }
  };

  // This page first, then the page around it: every clue is read from each of them.
  const documents = () => [document, wallDocument()].filter(Boolean);

  const meta = (doc, name) => F.clean(doc.querySelector(`meta[property="${name}"], meta[name="${name}"]`)?.content);

  // The words of a page. A page that is shown has them as the eye sees them; a page only read
  // from a reply has no layout, so its scripts and styles are cut out of what is left.
  const wordsOf = (doc) => {
    if (doc.defaultView) return doc.body?.innerText || '';
    const body = doc.body?.cloneNode(true);
    body?.querySelectorAll('script,style,noscript,template').forEach((n) => n.remove());
    return body?.textContent || '';
  };

  // Each JobPosting block on the page, however it is nested.
  const jobPostings = (doc) => {
    const found = [];
    const walk = (node) => {
      if (Array.isArray(node)) return node.forEach(walk);
      if (!node || typeof node !== 'object') return;
      if ([].concat(node['@type']).includes('JobPosting')) found.push(node);
      walk(node['@graph']);
    };
    for (const script of doc.querySelectorAll('script[type="application/ld+json"]')) {
      try { walk(JSON.parse(script.textContent)); } catch (e) { /* a broken block is no clue */ }
    }
    return found;
  };

  const orgName = (org) => F.clean(typeof org === 'string' ? org : org?.name);

  // A job's description may sit only in the page's JobPosting block (a page drawn by script has
  // no words in its body but gives the block in its head).
  const describedBy = (posting) => new DOMParser().parseFromString(posting.description || '', 'text/html').body.textContent;

  // The line after the copyright sign, without the year and the legal sentence that follows the name.
  const copyrightName = (text) => {
    const line = text.match(/(?:©|&copy;|\(c\))[^\n]*/i)?.[0] || '';
    return F.clean(line.replace(/^(?:©|&copy;|\(c\))\s*(?:\d{4}\s*(?:[-–]\s*\d{4})?)?/i, '').split(AUTOFILL_CLUE_LEGAL_SENTENCE)[0]);
  };

  // The name carried in the page's own address: "for=lucidmotors".
  const addressNames = () => [new URLSearchParams(location.search).get('for')].map(F.clean).filter(Boolean);

  // The parts of a page title that sit between separators: the job and the company are in there.
  const titleParts = (doc) => doc.title.split(AUTOFILL_CLUE_TITLE_SEPARATORS).map(F.clean).filter(Boolean);

  // One page as a record. Its copyright line is a clue, so it is left out of the text the clues
  // are counted in: otherwise a name would always find itself there once.
  const readDocument = (doc) => {
    const postings = jobPostings(doc);
    const text = `${wordsOf(doc)}\n${postings.map(describedBy).join('\n')}`;
    return {
      names: {
        ldOrganization: postings.map((p) => orgName(p.hiringOrganization)),
        ogSite: [meta(doc, 'og:site_name')],
        copyright: [copyrightName(text)],
        titleParts: titleParts(doc),
        logoAlt: [...doc.querySelectorAll('img[alt]')].map((i) => F.clean(i.alt.replace(/\blogo\b/gi, ''))),
      },
      titles: [meta(doc, 'og:title'), ...postings.map((p) => F.clean(p.title)), F.clean(doc.querySelector('h1')?.textContent)],
      text: text.replace(/(?:©|&copy;|\(c\))[^\n]*/gi, ' '),
    };
  };

  // Several records as one.
  const merge = (records) => {
    const names = {};
    for (const record of records) {
      for (const [field, list] of Object.entries(record.names)) names[field] = [...(names[field] || []), ...list];
    }
    return { names, titles: records.flatMap((r) => r.titles), text: records.map((r) => r.text).join('\n') };
  };

  F.clueRead = { documents, wordsOf, readDocument, merge, addressNames };
})(window.JcoFill);
