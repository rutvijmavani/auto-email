// The day you fill the form in, for a required date box titled "Date" next to a name or signature box (the
// date you sign): worked out from the computer's clock each time, never asked of the server and never saved (it changes every day).
((F) => {
  // The part of today's date this box takes ("12" for a month box), or null when the box is not one.
  F.todayPart = (el, now = new Date()) => {
    const part = F.datePartOf(el);
    const title = F.legendOf(el).replace(/[*\u2731]/g, '').trim();
    if (!part || !F.isRequired(el) || !AUTOFILL_TODAY_DATE_TITLE.test(title)) return null;
    const signing = F.fields().some((other) => other !== el && !F.datePartOf(other) && AUTOFILL_SIGNING_COMPANION.test(F.labelOf(other)));
    if (!signing) return null;
    return String({ month: now.getMonth() + 1, day: now.getDate(), year: now.getFullYear() }[part]);
  };
})(window.JcoFill);
