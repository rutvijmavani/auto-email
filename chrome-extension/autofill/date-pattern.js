// One box that takes a whole date, written in the pattern the box itself shows (its placeholder:
// "MM/DD/YYYY", "mm/dd/yy"). Shared by every widget with such a box.
//   F.datePattern.text(pattern, { year, month, day }, isEnd)
// A saved month with no day is the first day of a start date and the last day of an end date.
// Gives '' when the year or month is missing.
((F) => {
  const pad = (n) => String(n).padStart(2, '0');

  const text = (pattern, { year, month, day }, isEnd) => {
    if (!year || !month) return '';
    const last = new Date(Number(year), Number(month), 0).getDate();
    const when = {
      yyyy: String(year),
      yy: String(year).slice(-2),
      mm: pad(month),
      dd: pad(day || (isEnd ? last : 1)),
    };
    return pattern.replace(/yyyy|yy|mm|dd/gi, (part) => when[part.toLowerCase()]);
  };

  F.datePattern = { text };
})(window.JcoFill);
