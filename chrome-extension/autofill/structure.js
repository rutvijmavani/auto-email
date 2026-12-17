// What a page is made of, for the report that teaches us a page we do not know yet (unknown.js):
// the kind of every box and button, its label and its parents' tags. Never a value: nothing typed
// or chosen in a box is read here, so no answer can leave the page.
//   F.structure.page() -> { url, boxes: [...], buttons: [...] }
((F) => {
  const cut = (text) => F.clean(text).slice(0, AUTOFILL_STRUCT_TEXT_MAX);

  const parentsOf = (el) => {
    const names = [];
    for (let up = el.parentElement; up && up !== document.body && names.length < AUTOFILL_STRUCT_DEPTH; up = up.parentElement) {
      names.push(up.tagName.toLowerCase() + (up.getAttribute('role') ? `[${up.getAttribute('role')}]` : ''));
    }
    return names.join('<');
  };

  // The choices of a list the page has drawn into itself (a native list); a list drawn on opening is not opened here.
  const choicesOf = (el) => (el.tagName === 'SELECT'
    ? [...el.options].slice(0, AUTOFILL_STRUCT_CHOICES_MAX).map((o) => cut(o.textContent)) : undefined);

  const boxOf = (el) => ({
    tag: el.tagName.toLowerCase(),
    type: el.type || '',
    role: el.getAttribute('role') || '',
    widget: F.widgetOf(el)?.name || '',
    label: cut(F.labelOf(el)),
    required: Boolean(F.isRequired(el)),
    disabled: Boolean(el.disabled),
    popup: el.getAttribute('aria-haspopup') || '',
    autocomplete: el.getAttribute('aria-autocomplete') || '',
    choices: choicesOf(el),
    parents: parentsOf(el),
  });

  const buttonOf = (el) => ({
    tag: el.tagName.toLowerCase(),
    role: el.getAttribute('role') || '',
    type: el.type || '',
    text: cut(el.innerText || el.value || el.getAttribute('aria-label')),
    disabled: Boolean(el.disabled),
    parents: parentsOf(el),
  });

  const seen = (selector) => [...document.querySelectorAll(selector)]
    .filter((el) => el.type !== 'hidden' && F.visible(el) && !el.closest(F.OUR_PANELS));

  F.structure = {
    page: () => ({
      url: `${location.origin}${location.pathname}`,
      boxes: seen('input, textarea, select, [role="combobox"], [role="listbox"]').slice(0, AUTOFILL_STRUCT_BOXES_MAX).map(boxOf),
      buttons: seen('button, [role="button"], input[type="button"], input[type="submit"]')
        .slice(0, AUTOFILL_STRUCT_BUTTONS_MAX).map(buttonOf),
    }),
  };
})(window.JcoFill);
