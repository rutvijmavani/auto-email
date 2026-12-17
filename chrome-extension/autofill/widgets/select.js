// A normal list (<select>).
((F) => {
  const isPlaceholder = (option) => !option.value || AUTOFILL_PLACEHOLDER_WORDS.test(F.clean(option.textContent));
  const choices = (el) => [...el.options].filter((o) => !o.disabled && !isPlaceholder(o));
  const read = (el) => {
    const option = el.selectedOptions[0];
    return option && !isPlaceholder(option) ? F.clean(option.textContent) : '';
  };
  const take = (el, option) => {
    option.selected = true;
    F.announce(el);
    return read(el) === F.clean(option.textContent);
  };

  F.widgets.push({
    name: 'select',
    list: true,
    selector: 'select',
    matches: (el) => el.tagName === 'SELECT',
    read,
    async fill(el, { names, choose }) {
      const option = await F.pickOption(choices(el), names, choose);
      if (!option) return F.noOptionLike(names);
      return take(el, option) ? '' : F.why.notKept;
    },
    async pickNotListed(el, names) {
      const option = await F.findNotListed(names, () => choices(el));
      return !!option && take(el, option);
    },
  });
})(window.JcoFill);
