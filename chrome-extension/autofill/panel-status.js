// The panel's colour says how the last thing went: green = done, red = needs you. One place for it.
((F) => {
  // state: 'ok' | 'bad' | '' (plain). Also puts the panel back on the page if the page dropped it
  // (after a submit the form, and the panel with it, may be gone: the result must still be seen).
  F.showStatus = (panel, report, state, text) => {
    report.textContent = text;
    panel.classList.toggle('jco-ok', state === 'ok');
    panel.classList.toggle('jco-bad', state === 'bad');
    if (!panel.isConnected && document.body) document.body.append(panel);
  };

  // An error from F.ask / F.send as the panel shows it: a down server is named, nothing else is guessed.
  F.problemText = (e, what) => (e.message === AUTOFILL_SERVER_DOWN ? e.message : `${what}: ${e.message}`);
})(window.JcoFill);
