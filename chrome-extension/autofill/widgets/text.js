// A plain text box. Listed last in manifest.json: it takes whatever no other widget claims.
((F) => {
  F.widgets.push({
    name: 'text',
    list: false,
    selector: 'input, textarea',
    matches: () => true,
    read: (el) => el.value,
    async fill(el, { value }) {
      F.setText(el, value);
      el.dispatchEvent(new Event('blur', { bubbles: true }));
      return F.same(el, el.value, value) ? '' : F.why.notKept;
    },
  });
})(window.JcoFill);
