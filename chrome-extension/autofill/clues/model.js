// Settles the company when the rules leave several candidates, or none (clues/candidates.js), by
// asking the model on this PC (/company, docs/autofill-company-name-design.md section 3). One
// candidate is the company and the model is not asked, unless that candidate is only a hint
// (settings.js, AUTOFILL_CLUE_HINT_FIELDS): then the model may answer with a shorter name. It only asks and remembers; the choice is
// made on the server.
//
// An answer is remembered for the page's state: the candidates and whether the job page has been
// read. A page whose rules found nothing is asked only after the job page was read: the form's own
// words hold no company, and the model would name something else.
((F) => {
  const answers = new Map();   // page state -> the name ('' = none)
  const asking = new Map();    // page state -> the running ask
  const said = new Map();      // page state -> what the model counted: { counted, version }

  const stateOf = (candidates) => `${candidates.map((c) => c.shown).join('|')}#${F.clues.jobPageRead()}`;

  // One candidate whose clue may be a longer label than the name: it is only a hint for the model.
  const isHint = (candidates) => candidates.length === 1 && AUTOFILL_CLUE_HINT_FIELDS.includes(candidates[0].field);

  const ask = (state, record, candidates) => {
    const run = F.ask('/company', {
      text: record.text,
      titles: record.titles.filter(Boolean),
      candidates: candidates.map((c) => c.shown),
      hint: isHint(candidates),
    })
      .then((reply) => {
        said.set(state, { counted: reply.candidates || [], version: reply.model_version || '' });
        return reply.company || '';
      })
      .catch(() => candidates[0]?.shown || '')   // the server is off: what the rules say
      .then((name) => { answers.set(state, name); })
      .finally(() => asking.delete(state));
    asking.set(state, run);
  };

  F.clueModel = {
    // The company for these candidates now: '' while the model is still reading or has found none.
    name(record, candidates) {
      if (candidates.length === 1 && !isHint(candidates)) return candidates[0].shown;
      const state = stateOf(candidates);
      if (answers.has(state)) return answers.get(state);
      if ((candidates.length || F.clues.jobPageRead()) && !asking.has(state)) ask(state, record, candidates);
      return '';
    },

    // What the model counted for these candidates: { counted: [{ name, model_count }], version },
    // or null when it was not asked or could not answer.
    counted: (candidates) => said.get(stateOf(candidates)) || null,

    // Resolves when no ask is running.
    idle: () => Promise.all([...asking.values()]),
  };
})(window.JcoFill);
