// Tells the server about a page shape the fill did not understand, so it can be taught: the site,
// what went wrong, the names of the boxes seen and how the page is made (structure.js). Never what
// is typed in the boxes: no answers leave the page here. The server keeps one record per shape and
// emails you when it is new.
//   F.reportUnknown({ what, labels, problems })   problems: [{ label, problem }], optional
((F) => {
  // A problem text can quote your answer ("your answer "X" was not found"): the quotes are emptied.
  const withoutQuotes = (text) => String(text).replace(/"[^"]*"/g, '""');

  F.reportUnknown = ({ what, labels = [], problems = [] }) => {
    // a report is a courtesy: if the server is off, or reading the page fails, the fill goes on
    try {
      F.ask('/unknown', {
        host: location.hostname,
        path: location.pathname,
        what,
        labels: labels.slice(0, AUTOFILL_UNKNOWN_LABELS_MAX),
        problems: problems.slice(0, AUTOFILL_PROBLEMS_MAX)
          .map(({ label, problem }) => ({ label: F.clean(label), problem: withoutQuotes(problem) })),
        structure: F.structure.page(),
      }).catch(() => {});
    } catch (_) { /* nothing to send */ }
  };
})(window.JcoFill);
