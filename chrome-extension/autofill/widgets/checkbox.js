// A single tick box that a saved fact answers ("I currently work here"). It is only ever ticked,
// never unticked. Not found as a question of its own: a platform names it in its blocks.
((F) => {
  F.widgets.push({
    name: 'checkbox',
    list: false,
    matches: (el) => el.tagName === 'INPUT' && el.type === 'checkbox',
    read: (el) => (el.checked ? 'yes' : ''),
    async fill(el, { value }) {
      if (value !== 'yes') return F.why.notKept;
      if (!el.checked) el.click();
      await F.sleep(AUTOFILL_OPTION_POLL_MS);   // the page may hide boxes that no longer apply
      return !el.isConnected || el.checked ? '' : F.why.notTicked;
    },
  });
})(window.JcoFill);
