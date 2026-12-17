// A stand-in for the type-in dropdown of job sites. data-options: the choices, separated by |.
// data-search: nothing is listed until something is typed.
(() => {
  document.querySelectorAll('input[role="combobox"]').forEach((box) => {
    const all = box.dataset.options.split('|');
    const list = document.createElement('div');
    list.id = `${box.id}-list`;
    list.setAttribute('role', 'listbox');
    let value = null;

    const close = () => {
      list.remove();
      box.setAttribute('aria-expanded', 'false');
      box.removeAttribute('aria-controls');
    };
    const pick = (text) => {
      value = value || box.closest('.control').insertBefore(document.createElement('span'), box.parentElement);
      value.className = 'select__single-value';
      value.textContent = text;
      box.value = '';
      close();
    };
    const show = () => {
      const typed = box.value.toLowerCase();
      list.textContent = '';
      all.filter((text) => (typed ? text.toLowerCase().includes(typed) : !('search' in box.dataset)))
        .forEach((text) => {
          const option = document.createElement('div');
          option.setAttribute('role', 'option');
          option.textContent = text;
          option.addEventListener('click', () => pick(text));
          list.append(option);
        });
      box.closest('.control').append(list);
      box.setAttribute('aria-controls', list.id);
      box.setAttribute('aria-expanded', 'true');
    };
    box.addEventListener('keydown', (event) => {
      if (event.key === 'ArrowDown') show();
      if (event.key === 'Escape') close();
    });
    box.addEventListener('input', () => { if (box.value) show(); else if (!list.isConnected) close(); else show(); });
  });
})();
