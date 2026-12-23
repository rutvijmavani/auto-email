// The names a page may mean, from the clue record (clues/collect.js), best first. It decides
// nothing final: one candidate is the company, several are settled by the model (clues/model.js).
// docs/autofill-company-name-design.md, section 2.
//
// A clue may hold the long name ("611 salesforce.com India Private Limited"), a label that is not a
// company ("JPMC Candidate Experience page"), a job, or a name with a word of the sentence around
// it ("Software Engineer at Airbnb"). So no clue is believed on its own: every run of words inside a
// clue is counted in the page's own text. Nothing is a candidate when the text never says it.
//
// Clues come in two layers (settings.js): the strong ones first; the weak ones (page title,
// address) only when no strong clue is said in the text, and each is then used whole.
((F) => {
  const { tokens, flat, mentions, sayings } = F.clueWords;

  const wordsOf = (clue) => [...clue.matchAll(/[A-Za-z0-9]+/g)].slice(0, AUTOFILL_CLUE_MAX_WORDS);

  // The clue cut at the words that are never part of a name ("careers", "apply" ...).
  const segments = (clue) => {
    const found = [];
    let current = [];
    for (const word of wordsOf(clue)) {
      if (AUTOFILL_NOT_COMPANY.test(word[0])) {
        if (current.length) found.push(current);
        current = [];
      } else {
        current.push(word);
      }
    }
    if (current.length) found.push(current);
    return found;
  };

  // How many strong clue fields hold this word.
  const fieldsHolding = (record, word) => AUTOFILL_CLUE_STRONG_FIELDS
    .filter((field) => (record.names[field] || []).some((clue) => wordsOf(clue).some((w) => w[0].toLowerCase() === word))).length;

  // How many strong clue fields hold exactly this name as a whole clue.
  const fieldsSaying = (record, words) => AUTOFILL_CLUE_STRONG_FIELDS.filter((field) => (record.names[field] || [])
    .some((clue) => { const w = wordsOf(clue); return w.length === words.length && w.every((x, i) => x[0].toLowerCase() === words[i]); })).length;

  // One piece of a clue: its longest run the text says, then "at Airbnb": an edge word that the
  // text says less often than the run without it is cut ("Airbnb" is said more than "Engineer at
  // Airbnb"). A run cut down to one word needs that word in 2 or more strong fields. A whole clue
  // that 2 or more strong fields hold word for word is a name they agree on ("Spring Health"): it is
  // never cut, however often its last word is said alone ("health").
  const bestRun = (clue, piece, textTokens, record) => {
    const said = (from, to) => mentions(textTokens, piece.slice(from, to).map((w) => w[0]));
    let found = null;
    for (let length = piece.length; length >= 1 && !found; length -= 1) {
      for (let from = 0; from + length <= piece.length; from += 1) {
        const count = said(from, from + length);
        if (count >= AUTOFILL_CLUE_MIN_MENTIONS) { found = { from, to: from + length, count }; break; }
      }
    }
    if (!found) return null;
    const whole = piece.slice(found.from, found.to).map((w) => w[0].toLowerCase());
    const agreed = found.to - found.from === wordsOf(clue).length && fieldsSaying(record, whole) >= AUTOFILL_CLUE_AGREED_FIELDS;
    let { from, to, count } = found;
    for (let moved = !agreed; moved && to - from > 1;) {
      moved = false;
      for (const [x, y] of [[from + 1, to], [from, to - 1]]) {
        const more = said(x, y);
        if (more > count && (y - x > 1 || fieldsHolding(record, piece[x][0].toLowerCase()) >= 2)) {
          [from, to, count, moved] = [x, y, more, true];
          break;
        }
      }
    }
    const run = piece.slice(from, to);
    const last = run[run.length - 1];
    return { shown: clue.slice(run[0].index, last.index + last[0].length), count, words: run.length, whole };
  };

  // The clue's best run over its pieces: the most said, then the longest.
  const bestOfClue = (clue, textTokens, record) => segments(clue)
    .map((piece) => bestRun(clue, piece, textTokens, record)).filter(Boolean)
    .reduce((best, c) => (!best || c.count > best.count || (c.count === best.count && c.words > best.words) ? c : best), null);

  const inside = (small, big) => small.length < big.length
    && big.some((_, at) => small.every((word, i) => big[at + i] === word));

  // Said once in the whole page, and that once is in a line that holds the job's title: it is the
  // job's own sentence, not the company.
  const onlyInTitleLine = (record, said, shown) => {
    const titles = record.titles.map(flat).filter(Boolean);
    const words = tokens(shown);
    if (mentions(tokens(said), words) !== 1) return false;
    return said.split('\n').some((line) => mentions(tokens(line), words) && titles.some((t) => flat(line).includes(t)));
  };

  const strongCandidates = (record, jobs, said) => {
    const textTokens = tokens(said);
    let picks = [];
    for (const field of AUTOFILL_CLUE_STRONG_FIELDS) {
      for (const clue of record.names[field] || []) {
        if (!clue || jobs.has(clue.toLowerCase())) continue; // a job title is no company
        const best = bestOfClue(clue, textTokens, record);
        if (best) picks.push({ ...best, field });
      }
    }
    picks = picks.filter((p) => !onlyInTitleLine(record, said, p.shown));
    // A run that holds another clue's own whole run lost: that clue said the shorter name by itself.
    const kept = picks.filter((p) => !picks.some((other) => inside(other.whole, p.whole)));
    if (kept.length) picks = kept;
    // A logo's alt text goes last: every image on a page has one ("Benefits", "Family").
    const notLogo = (p) => (p.field !== 'logoAlt' ? 1 : 0);
    return picks.sort((a, b) => notLogo(b) - notLogo(a) || b.count - a.count || b.words - a.words);
  };

  // Weak clues are used whole: "Acme Careers" is cut at "careers" only when a word of it is no name.
  const weakCandidates = (record, jobs, said) => {
    const textTokens = tokens(said);
    const picks = [];
    for (const field of AUTOFILL_CLUE_WEAK_FIELDS) {
      for (const clue of record.names[field] || []) {
        const words = wordsOf(clue).map((w) => w[0]);
        if (!clue || jobs.has(clue.toLowerCase()) || !words.length || words.some((w) => AUTOFILL_NOT_COMPANY.test(w))) continue;
        const count = mentions(textTokens, words);
        if (count >= AUTOFILL_CLUE_MIN_MENTIONS) picks.push({ shown: clue, count, words: words.length, field });
      }
    }
    return picks.sort((a, b) => b.words - a.words || b.count - a.count);
  };

  // [{ shown, count, field }], best first; the same name once, however it is spelled.
  F.clues.candidates = (record) => {
    const jobs = new Set(record.titles.map((t) => t.toLowerCase()));
    const said = sayings(record);
    const picks = strongCandidates(record, jobs, said);
    const all = picks.length ? picks : weakCandidates(record, jobs, said);
    const seen = new Set();
    return all.filter((p) => !seen.has(flat(p.shown)) && seen.add(flat(p.shown)))
      .map(({ shown, count, field }) => ({ shown, count, field }));
  };
})(window.JcoFill);
