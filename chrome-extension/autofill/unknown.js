// Tells the server about a page shape the fill did not understand, so it can be taught: the site,
// what went wrong, the names of the boxes seen and how the page is made (structure.js). Never what
// is typed in the boxes: no answers leave the page here. The server keeps one record per shape and
// emails you when it is new.
//   F.reportUnknown({ what, labels, problems })   problems: [{ label, problem, evidence }], optional
//   (evidence: what the page showed at the failure, from evidence.js: lengths and the page's own choices)
((F) => {
  // A problem text can quote your answer ("your answer "X" was not found"): the quotes are emptied.
  const withoutQuotes = (text) => String(text).replace(/"[^"]*"/g, '""');

  F.reportUnknown = ({ what, labels = [], problems = [] }) => {
    // a report is a courtesy: if the server is off, or reading the page fails, the fill goes on
    try {
      // a page that cannot be read still gets reported (what went wrong is the point), without its structure
      let structure;
      try { structure = F.structure.page(); } catch (e) { structure = { note: `structure not read: ${e.message}` }; }
      F.log('unknown page', `reporting: ${F.safeText(what)} (${labels.length} boxes named, ${problems.length} problems, path ${location.pathname})`, 'warn');
      F.ask('/unknown', {
        host: location.hostname,
        path: location.pathname,
        what,
        labels: labels.slice(0, AUTOFILL_UNKNOWN_LABELS_MAX),
        problems: problems.slice(0, AUTOFILL_PROBLEMS_MAX)
          .map(({ label, problem, evidence }) => ({ label: F.clean(label), problem: withoutQuotes(problem), evidence })),
        structure,
      }).catch((e) => F.log('unknown page', `the report was not taken: ${F.safeText(e.message)}`, 'warn'));
    } catch (e) { F.log('unknown page', `the report could not be built: ${F.safeText(e.message)}`, 'error'); }
  };
})(window.JcoFill);
