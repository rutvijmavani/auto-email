// Rules about particular questions, whatever box they are in. Single questions (engine.js) and
// education blocks (history.js) both come here.
((F) => {
  // What a saved answer may be called on the page. A degree is stored the short way ("MS"); the list
  // says "Master's Degree".
  F.optionNames = (el, value) => {
    const others = AUTOFILL_ANSWER_NAMES[F.norm(value)] || [];
    if (!/degree/i.test(F.labelOf(el))) return [...new Set([F.norm(value), ...others])];
    const short = F.norm(value).replace(/[.']/g, '').split(' ')[0];
    const level = Object.keys(AUTOFILL_DEGREE_NAMES).find((name) => AUTOFILL_DEGREE_NAMES[name].includes(short));
    // some lists leave the apostrophe out: "Masters Degree"
    return level ? [...new Set([F.norm(value), level, level.replace(/'/g, '')])] : [F.norm(value)];
  };

  // A school is its own name or "not listed": never a look-alike, so there is no "choose" step.
  // wanted: as for a widget's fill. Gives back { problem } from the widget, and notListed: what to
  // report when the list lacks the school and its "Other / Not listed" was taken instead.
  F.fillSchool = async (el, wanted) => {
    const widget = F.widgetOf(el);
    const problem = await widget.fill(el, { ...wanted, choose: null });
    const taken = problem === F.noOptionLike(wanted.names)
      && await widget.pickNotListed?.(el, wanted.names);
    return { problem, notListed: taken ? `school not listed: picked "${F.held(el)}"` : '' };
  };
})(window.JcoFill);
