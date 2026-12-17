// iCIMS's own rules (they act only on its repeating blocks).
// Work and school entries ask "City", "School", "Zip" once per entry. One saved answer cannot know
// which entry it is for, so those are not saved, and are filled from your saved jobs and schools
// (autofill/history.js). Your phone and home address are entries too: only the first of each is
// used (AUTOFILL_ICIMS_ENTRIES in ../settings.js).
((F) => {
  const ROW = '.iCIMS_TableRow[data-collection]';
  const nameOf = (el) => el.closest(ROW)?.dataset.collection;
  const entryOf = (el) => el.id.match(/^(\d+)_/)?.[1];   // "123_PersonProfileFields.City" -> "123"

  const skips = (el) => {
    const name = nameOf(el);
    if (!name) return false;
    if (!AUTOFILL_ICIMS_ENTRIES[name]) return true;
    const boxes = document.querySelectorAll(`[data-collection="${name}"] :is(input, select, textarea)`);
    return entryOf(el) !== [...boxes].map(entryOf).find(Boolean);
  };

  // "Type" and "Number" alone do not say of what; the phone's and the address's must not share one.
  const label = (el, text) => {
    const entry = AUTOFILL_ICIMS_ENTRIES[nameOf(el)];
    return entry && AUTOFILL_ICIMS_VAGUE_WORDS.test(text) ? `${entry} ${text.toLowerCase()}` : text;
  };

  const afterFill = (results) => {
    const extra = [...document.querySelectorAll(`${ROW} :is(input, select, textarea)`)]
      .some((el) => AUTOFILL_ICIMS_ENTRIES[nameOf(el)] && skips(el));
    if (extra) results.push({ label: 'Extra phone or address entries', problem: F.why.otherEntries });
  };

  // A date is three boxes ("..._Month", "..._Date", "..._Year") under one label.
  const dateBox = (el) => {
    const [, base, suffix] = el.id.match(/^(.*)_(Month|Date|Year)$/) || [];
    const group = base && F.clean(F.shownText(document.getElementById(`label_${base}`)));
    if (!group) return null;
    return { el, label: group, part: suffix === 'Date' ? 'day' : suffix.toLowerCase() };
  };

  // The other repeating blocks, one list of boxes per entry, in page order.
  const blocks = () => {
    const found = new Map();
    for (const el of F.allFields()) {
      const name = nameOf(el);
      if (!name || AUTOFILL_ICIMS_ENTRIES[name]) continue;
      const entry = `${name}|${entryOf(el)}`;
      if (!found.has(entry)) found.set(entry, []);
      found.get(entry).push(dateBox(el) || { el, label: F.labelOf(el), part: '' });
    }
    return [...found.values()];
  };

  const fillMore = () => F.fillHistory(blocks);

  // The job's own page, which iCIMS draws on the server (the form steps hold few words):
  // ".../jobs/90052/some-job/candidate" -> ".../jobs/90052/some-job/job".
  const jobPageUrl = () => {
    const [, jobPath] = location.pathname.match(AUTOFILL_ICIMS_JOB_PATH) || [];
    return jobPath && location.hostname.endsWith('.icims.com') ? `${location.origin}${jobPath}/job?in_iframe=1` : '';
  };

  F.platforms.push({ name: 'icims', skips, label, afterFill, fillMore, jobPageUrl });
})(window.JcoFill);
