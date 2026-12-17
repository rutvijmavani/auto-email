// The look of a field while its answer is being worked out (design 4.2, 6a): "checking" from the moment the
// question goes to the server, a short highlight when an answer fills it, "not filled" when nothing came.
// One place for it; the look itself is in overlay.css ([data-jco-mark]).
((F) => {
  const typed = new WeakSet();   // fields you typed in while they were "checking": a late reply never overwrites them
  const set = (el, mark) => { el.dataset.jcoMark = mark; };
  const clear = (el) => { delete el.dataset.jcoMark; };
  const onType = (event) => {
    if (!event.isTrusted) return;   // the fill's own events are not you
    typed.add(event.target);
    clear(event.target);
    event.target.removeEventListener('input', onType);
  };
  const stopWatching = (el) => el.removeEventListener('input', onType);

  F.mark = {
    checking(els) {
      els.forEach((el) => { typed.delete(el); set(el, 'checking'); el.addEventListener('input', onType); });
    },
    typed: (el) => typed.has(el),
    filled(el) {
      stopWatching(el);
      set(el, 'filled');
      setTimeout(() => { if (el.dataset.jcoMark === 'filled') clear(el); }, AUTOFILL_MARK_MS);
    },
    notFilled(el) {
      stopWatching(el);
      if (!typed.has(el)) set(el, 'not-filled');
    },
    done(el) { stopWatching(el); clear(el); },   // answered some other way: no mark is left behind
  };
})(window.JcoFill);
