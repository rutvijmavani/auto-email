// The counting rules of the application log (docs/autofill-question-matching-design.md, 11.8).
// Plain data in, plain data out: no page, no storage. Used by fill-log.js (the page) and
// fill-store.js (the background worker), so each rule is written once.
//
// An item is one question a fill handled: { left, required, key, shown }
//   left      the fill could not answer it (it is left for the user)
//   required  the page marks it required
//   key       the box's key; shown: what the fill put there. Empty when the box cannot be watched.
const FillCount = (() => {
  // The numbers of one Fill click, and the filled boxes to watch: "changed" is counted from them later.
  function summarize({ id, at, fillMs, serverMs, items }) {
    const filled = items.filter((item) => !item.left);
    const fields = {};
    for (const { key, shown } of filled) if (key && shown) fields[key] = { shown, changed: false };
    return {
      id,
      at,
      fill_ms: Math.round(fillMs),
      server_ms: Math.round(Math.min(serverMs, fillMs)),   // the wait is part of the time
      total_questions: items.length,
      required_questions: items.filter((item) => item.required).length,
      filled: filled.length,
      filled_required: filled.filter((item) => item.required).length,
      left_blank: items.length - filled.length,
      fields,
    };
  }

  // values: key -> what the page holds now, for the boxes on the page. A box that is not there is not
  // judged: its last count stays. A box we filled that now differs, an emptied one included, is changed.
  function recount(fill, values) {
    const fields = {};
    for (const [key, field] of Object.entries(fill.fields)) {
      fields[key] = Object.hasOwn(values, key) ? { shown: field.shown, changed: values[key] !== field.shown } : field;
    }
    return { ...fill, fields };
  }

  // The row the VM stores: numbers only, never an answer.
  function toRow(fill) {
    return {
      fill_id: fill.id,
      created_ms: fill.at,
      fill_ms: fill.fill_ms,
      server_ms: fill.server_ms,
      total_questions: fill.total_questions,
      required_questions: fill.required_questions,
      filled: fill.filled,
      filled_required: fill.filled_required,
      changed: Object.values(fill.fields).filter((field) => field.changed).length,
      left_blank: fill.left_blank,
    };
  }

  return { summarize, recount, toRow };
})();
