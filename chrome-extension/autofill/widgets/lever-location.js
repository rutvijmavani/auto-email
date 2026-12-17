// Lever's "Current location" box: it searches as you type, and only a result picked from the list
// sets the hidden box that is sent with the application. Text typed and left there is not an answer.
((F) => {
  const isLocation = (el) => el.matches?.(AUTOFILL_LEVER_LOCATION);
  const picked = (el) => el.closest('li, form')?.querySelector(AUTOFILL_LEVER_LOCATION_PICKED)?.value || '';
  const results = (el) => [...el.closest('li, form').querySelectorAll(AUTOFILL_LEVER_LOCATION_RESULTS)]
    .filter((o) => F.visible(o) && F.clean(o.textContent));

  // The list answers to what was typed: the full name first, then only the city before the first comma.
  const searches = (names) => [...new Set(names.flatMap((name) => [name, name.split(',')[0].trim()]))].filter(Boolean);

  const fill = async (el, { names, choose }) => {
    let problem = F.noOptionLike(names);
    el.focus();
    for (const text of searches(names)) {
      F.setText(el, text);
      const options = await F.waitFor(() => (results(el).length ? results(el) : null));
      const option = options && await F.pickOption(options, names, choose);
      if (!option) continue;
      option.click();
      problem = await F.waitFor(() => picked(el)) ? '' : F.why.notKept;
      break;
    }
    // text left in the box with nothing picked would look filled but is not sent
    if (problem) F.setText(el, '');
    el.blur();
    return problem;
  };

  F.widgets.push({
    name: 'lever-location',
    list: true,
    selector: AUTOFILL_LEVER_LOCATION,
    matches: isLocation,
    read: (el) => (picked(el) ? el.value : ''),
    fill,
  });
})(window.JcoFill);
