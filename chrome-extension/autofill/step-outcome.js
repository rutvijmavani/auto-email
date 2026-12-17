// What a click did, from the page before and after it. The rules from docs/autofill-application-lifecycle-design.md §5:
//   blocked  error text appeared                           -> save nothing
//   next     this page's boxes replaced by other boxes,
//            or by a review page that shows your answers   -> keep the draft
//   submit   the answers were sent, and then the form is gone (nothing shows your answers again),
//            or the page shows a message, or locked itself  -> save for good
//   unsure   nothing readable happened                     -> save nothing
// A known site (a platform with a judgeStep, e.g. Workday) names next or submit from its own calls
// once the error check has passed. A platform with a finalStep may name submit or next before the error
// check, when its own call, page address or page signals prove it (the page may keep old error text then).
// Pure: no page reading here (step-snapshot.js), no saving (step-watch.js), no logging (step-log.js).
((F) => {
  const longEnough = (values) => [...new Set(values.map(F.norm).filter((v) => v.length >= AUTOFILL_STEP_MIN_VALUE_LEN))];

  // The facts the rules use, counted once here: the verdict and the click log both read them.
  // before, after: F.stepSnapshot() results.
  F.stepSignals = (before, after) => {
    const stillThere = (key) => after.filled.has(key) || after.empty.has(key);
    const wanted = longEnough([...before.filled.values()]);
    return {
      errorsBefore: before.errors,
      errorsAfter: after.errors,
      filledBefore: before.filled.size,
      filledAfter: after.filled.size,
      emptyBefore: before.empty.size,
      emptyAfter: after.empty.size,
      gone: [...before.filled.keys()].filter((key) => !stillThere(key)).length,
      newBoxes: [...after.filled.keys(), ...after.empty].filter((key) => !before.filled.has(key) && !before.empty.has(key)).length,
      newNotes: [...after.notes].filter((note) => !before.notes.has(note)),
      lockedBefore: before.lockedCount,
      lockedAfter: after.lockedCount,
      // how many of your answers the page now shows as plain text (a review page does, a thank-you page does not)
      echoed: wanted.filter((v) => after.pageText.includes(v)).length,
      echoNeeded: Math.min(AUTOFILL_STEP_MATCH_VALUES, wanted.length),
    };
  };

  // A site we know says what a click did in its own calls: the first platform with an answer decides.
  // pages: { from, to } the page addresses before and after the click.
  const knownSiteVerdict = (requests, pages) => F.platforms.map((p) => p.judgeStep?.(requests, pages)).find(Boolean);
  // signals: F.stepSignals() of this click, for a site whose calls do not carry your answers.
  const acceptedVerdict = (requests, pages, signals) => F.platforms.map((p) => p.finalStep?.(requests, pages, signals)).find(Boolean);

  // sent: a request that succeeded carried your answers (or, with nothing filled to compare, anything was sent).
  // requests: the click's request log (step-net.js), for the platforms that read it.
  F.judgeStep = (before, after, sent, requests = []) => {
    const s = F.stepSignals(before, after);
    const pages = { from: before.url, to: after.url };
    const accepted = acceptedVerdict(requests, pages, s);
    if (accepted) return accepted;
    if (s.errorsAfter > s.errorsBefore) return 'blocked';
    const known = knownSiteVerdict(requests, pages);
    if (known) return known;

    const allGone = s.filledBefore > 0 && s.gone === s.filledBefore;
    const allLocked = s.filledAfter > 0 && s.lockedAfter === s.filledAfter && s.lockedBefore < s.lockedAfter;
    const review = s.echoNeeded > 0 && s.echoed >= s.echoNeeded;

    if (allGone && s.newBoxes) return 'next';
    if (allGone && review) return 'next';
    // A form that vanished is a submit only if the answers went out first: a click on a link that
    // leaves the page makes the form vanish too.
    if (sent && allGone && !s.filledAfter) return 'submit';
    if (sent && (s.newNotes.length || allLocked)) return 'submit';
    return 'unsure';
  };
})(window.JcoFill);
