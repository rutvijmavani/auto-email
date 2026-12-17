// Who decided the job's company and title, and what each could have been, remembered for this tab
// with the job (job.js). It goes to the server with the Submit popup, which writes the decision log
// (docs/autofill-question-matching-design.md, section 14.4). It records only; it decides nothing.
//
// company: { guess, decided_by, model_version, candidates: [{ name, from_rule, rule_count, model_count }] }
//   decided_by: rules (one candidate, the model was not asked), model (several, the model's counts
//   picked), model_top (the rules had none, the model's top name), none (nothing found, or the
//   model could not be asked).
// title: { guess, source, candidates: [{ name, rule_count }] }  (source: clues/title.js)
((F) => {
  const KEPT = 'jco-decision';
  const read = () => {
    try { return JSON.parse(sessionStorage.getItem(KEPT) || 'null') || {}; } catch (e) { return {}; }
  };
  const write = (part, value) => {
    try { sessionStorage.setItem(KEPT, JSON.stringify({ ...read(), [part]: value })); } catch (_) { /* a locked frame */ }
  };

  const companyDecidedBy = (candidates, model) => {
    if (candidates.length === 1) return 'rules';
    if (!model) return 'none';
    return candidates.length ? 'model' : 'model_top';
  };

  const companyRows = (candidates, model) => {
    if (!candidates.length) {
      return (model?.counted || []).map((m) => ({ name: m.name, from_rule: null, rule_count: null, model_count: m.model_count }));
    }
    return candidates.map((c) => ({
      name: c.shown,
      from_rule: c.field,
      rule_count: c.count,
      model_count: model?.counted.find((m) => m.name === c.shown)?.model_count ?? null,
    }));
  };

  F.decision = {
    // What was remembered last.
    kept: read,

    // The company was just decided as `guess` from these candidates (clues/candidates.js).
    // A guess that says nothing keeps the older record, like the job's own company.
    company(guess, candidates) {
      if (!guess) return;
      const model = F.clueModel.counted(candidates);
      write('company', {
        guess,
        decided_by: companyDecidedBy(candidates, model),
        model_version: model?.version || '',
        candidates: companyRows(candidates, model),
      });
    },

    // The title was just judged (clues/title.js, judgeTitle).
    title(judged) {
      if (!judged.title) return;
      write('title', {
        guess: judged.title,
        source: judged.source,
        candidates: judged.candidates.map((c) => ({ name: c.name, rule_count: c.votes })),
      });
    },
  };
})(window.JcoFill);
