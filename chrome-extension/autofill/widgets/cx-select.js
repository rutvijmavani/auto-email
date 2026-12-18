// Oracle Cloud's drop-down list (class "cx-select-input": Country, State, Gender, phone country
// code ...). The list (a grid of cells, or options on newer pages) opens beside the box; a pick shows in the box itself.
// The opening, tapping and checking are shared with the multiple-choice list (cx-list.js).
((F) => {
  const isCxSelect = (el) => el.tagName === 'INPUT' && el.classList.contains('cx-select-input')
    && !el.classList.contains('cx-select-input--auto-suggest');

  F.widgets.push({
    name: 'cx-select',
    list: true,
    selector: 'input.cx-select-input',
    matches: isCxSelect,
    read: (el) => el.value,
    fill: F.cxPicker({
      items: AUTOFILL_CX_ITEMS,
      // a list of places ("Boston, Suffolk, MA") keeps only the first part of the pick in the box
      picked: (el, wanted) => F.norm(el.value) === wanted || (!!el.value && F.norm(el.value) === F.leadOf(wanted)),
      pickShowsInBox: true,
    }),
  });
})(window.JcoFill);
