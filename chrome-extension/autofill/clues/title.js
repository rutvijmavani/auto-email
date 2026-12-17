// The job's title from the clue record (clues/collect.js), by the rules alone. Every clue that may
// hold it (the page's own title, a JobPosting block, the main heading, the tab title) is cleaned of
// the company's name and of the words that are no part of a name, and each clue votes for the
// titles it holds: "Software Engineer (US)" is held by "Onehouse - Software Engineer (US)" too.
// The title most clues hold wins. A tie that the text does not settle gives nothing: a blank box
// you fill in is better than a wrong title. It knows no site.
((F) => {
  const { tokens, flat, mentions } = F.clueWords;

  const wordsOf = (s) => tokens(s);

  // One clue cut at the separators; a piece that is only the company or only a word that is no part
  // of a name ("Oracle Careers") goes, the rest is joined again.
  const withoutCompany = (clue, company) => {
    const companyWords = new Set(wordsOf(company));
    const keep = clue.split(AUTOFILL_CLUE_TITLE_SEPARATORS).map((p) => p.trim()).filter((piece) => wordsOf(piece)
      .some((w) => !companyWords.has(w) && !AUTOFILL_NOT_COMPANY.test(w)));
    return keep.length === clue.split(AUTOFILL_CLUE_TITLE_SEPARATORS).length ? clue.trim() : keep.join(' - ');
  };

  // The clues that may hold the title, each cleaned; the page's tab title is one clue made of its parts.
  const clues = (record, company) => [...record.titles, (record.names.titleParts || []).join(' - ')]
    .map((clue) => withoutCompany(clue || '', company).replace(AUTOFILL_TITLE_OPENING, ''))
    .filter((clue) => {
      const n = wordsOf(clue).length;
      return n > 0 && n <= AUTOFILL_TITLE_MAX_WORDS && flat(clue) !== flat(company) && !AUTOFILL_TITLE_SITE_LABEL.test(clue);
    });

  const holds = (clue, title) => ` ${wordsOf(clue).join(' ')} `.includes(` ${wordsOf(title).join(' ')} `);

  // { title, source, candidates }: the title ('' when none), how it was decided ('votes': most clues
  // hold it; 'page_text': a tie the page's own text settled; 'none') and every title with its votes.
  F.clues.judgeTitle = (record, company = '') => {
    const found = clues(record, company);
    const scored = [];
    for (const title of found) {
      if (scored.some((s) => flat(s.shown) === flat(title))) continue;
      scored.push({ shown: title, votes: found.filter((clue) => holds(clue, title)).length });
    }
    const candidates = scored.map((s) => ({ name: s.shown, votes: s.votes }));
    const top = Math.max(0, ...scored.map((s) => s.votes));
    const best = scored.filter((s) => s.votes === top);
    if (best.length <= 1) return { title: best[0]?.shown || '', source: best.length ? 'votes' : 'none', candidates };
    // Several titles with as many votes: the one the page says most often, if it is alone in that.
    const text = tokens(record.text || '');
    const said = best.map((s) => ({ ...s, count: mentions(text, wordsOf(s.shown)) })).sort((a, b) => b.count - a.count);
    const title = said[0].count > said[1].count ? said[0].shown : '';
    return { title, source: title ? 'page_text' : 'none', candidates };
  };

  F.clues.decideTitle = (record, company = '') => F.clues.judgeTitle(record, company).title;
})(window.JcoFill);
