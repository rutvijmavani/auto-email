// The application log, page side: tells the background worker (app-log-store.js) what this page saw. The page
// never writes the log itself, so a click judged on the next page still lands in its own click.
// Reading it ("Copy all reports") is the one thing a page does with storage here.
((F) => {
  F.appLog = {
    // The boxes on this page. signature names the page's boxes: the same boxes again update the same step.
    page: (signature, report) => F.send({ type: 'AUTOFILL_APP_PAGE', signature, report }).catch(() => {}),

    // A click has started (what was clicked is known now, the verdict later). Returns its id at once: the
    // id is kept across a page change, so the verdict can find the click again.
    clickBegin(row) {
      const id = crypto.randomUUID();
      F.send({ type: 'AUTOFILL_APP_CLICK_BEGIN', id, row }).catch(() => {});
      return id;
    },

    // The click was judged: what the page did.
    clickEnd: (id, row) => F.send({ type: 'AUTOFILL_APP_CLICK_END', id, row }).catch(() => {}),

    load: async () => (await chrome.storage.local.get(AUTOFILL_APPS_KEY))[AUTOFILL_APPS_KEY] || [],
    clear: () => F.send({ type: 'AUTOFILL_APP_CLEAR' }),
  };
})(window.JcoFill);
