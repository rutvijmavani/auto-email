// chrome-extension/autofill/base.js
// Shared by every autofill file: page helpers, and the two lists the pieces register in.
// A new box type is one file in widgets/, a site's own rule one file in platforms/. Both are
// listed in manifest.json (widgets/text.js stays the last widget); the fill steps do not change.
// The words the panel uses for a box left to you are all in reasons.js.
//
// A widget has:
//   name, list          list: it offers choices
//   matches(el)         is this box mine
//   selector or find()  how its boxes are found on a page
//   read(el)            what it holds now ('' when empty)
//   fill(el, wanted)    wanted: { value, names, typed, choose }; gives back the problem, or ''
//   label(el)           optional: its question, when there is no <label>
//   anyType             optional: its boxes are fields whatever their type says
//   companion(el)       optional: a box that is part of it, not a question of its own
//   pickNotListed(el, names)  optional: take the list's "Other / Not listed" choice
// A platform has:
//   afterFill(results, unanswered)
//   skips(el)           optional: boxes that are neither filled nor saved
//   label(el, text)     optional: a fuller question than the page's label
//   fillMore()          optional: fill what is not a single question; gives back panel lines
window.JcoFill = window.JcoFill || { widgets: [], platforms: [] };
((F) => {
  F.PANEL_ID = 'jco-fill-panel';
  F.OUR_PANELS = `#${F.PANEL_ID}, #jco-scan-panel, #job-capture-overlay`;

  F.clean = (s) => (s || '').replace(/\*/g, '').replace(/\s+/g, ' ').trim();
  F.norm = (s) => F.clean(s).replace(/’/g, "'").toLowerCase();
  F.sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

  F.waitFor = async (test, limit = AUTOFILL_OPTION_WAIT_MS) => {
    for (let waited = 0; waited <= limit; waited += AUTOFILL_OPTION_POLL_MS) {
      const result = test();
      if (result) return result;
      await F.sleep(AUTOFILL_OPTION_POLL_MS);
    }
    return null;
  };

  const reply = (resolve, reject, from) => (answer) => {
    if (chrome.runtime.lastError) reject(new Error(chrome.runtime.lastError.message));
    else if (!answer || answer.error) reject(new Error(answer?.error || `no reply from ${from}`));
    else resolve(answer);
  };
  // The background worker talks to the local server; a web page cannot.
  // F.askClock: while set, the time spent waiting here is added to it (fill-log.js reads it).
  F.askClock = null;
  F.ask = (path, body) => {
    const clock = F.askClock;
    const started = performance.now();
    return new Promise((resolve, reject) => {
      chrome.runtime.sendMessage({ type: 'AUTOFILL', path, body }, reply(resolve, reject, 'the autofill server'));
    }).finally(() => { if (clock) clock.ms += performance.now() - started; });
  };
  // Drafts live in the background worker. Sent at once, so a click that leaves the page still gets
  // its message out.
  F.send = (message) => new Promise((resolve, reject) => {
    chrome.runtime.sendMessage(message, reply(resolve, reject, 'the extension'));
  });

  // The text as you see it: textContent also holds codes and notes the page hides.
  F.shownText = (node) => {
    if (!node) return '';
    if (!node.getClientRects().length) return node.textContent;
    let text = node.innerText;
    // a label can wrap its list: the choices are not part of the question
    node.querySelectorAll('select, textarea').forEach((c) => { text = text.replace(c.innerText, ''); });
    return text;
  };

  F.ariaLabel = (el) => (el.getAttribute('aria-labelledby') || '').split(/\s+/)
    .map((id) => F.shownText(document.getElementById(id))).join(' ').trim()
    || el.getAttribute('aria-label') || '';

  F.announce = (el) => {
    el.dispatchEvent(new Event('input', { bubbles: true }));
    el.dispatchEvent(new Event('change', { bubbles: true }));
  };

  // React ignores a plain "el.value =": use the browser's own setter, then announce the change.
  F.setText = (el, value) => {
    const proto = el.tagName === 'TEXTAREA' ? HTMLTextAreaElement.prototype : HTMLInputElement.prototype;
    Object.getOwnPropertyDescriptor(proto, 'value').set.call(el, value);
    F.announce(el);
  };

  F.press = (el, key, keyCode) => ['keydown', 'keyup'].forEach((type) => el.dispatchEvent(
    new KeyboardEvent(type, { key, code: key, keyCode, which: keyCode, bubbles: true, cancelable: true }),
  ));

  // A click on the empty page itself (never on a control): lets any open pop-up list close.
  F.clickAway = () => ['mousedown', 'mouseup', 'click'].forEach((type) => document.body.dispatchEvent(
    new MouseEvent(type, { bubbles: true, cancelable: true }),
  ));

  // The phone box reformats what is typed, so numbers are compared by their digits.
  F.same = (el, shown, wanted) => (el.type === 'tel'
    ? shown.replace(/\D/g, '') === wanted.replace(/\D/g, '') : F.norm(shown).startsWith(F.norm(wanted)));

  // Exact option first; otherwise the only option that starts with the wanted text.
  F.matchOption = (options, wanted) => {
    const exact = options.find((o) => F.norm(o.textContent) === wanted);
    if (exact) return exact;
    const starting = options.filter((o) => F.norm(o.textContent).startsWith(wanted));
    return starting.length === 1 ? starting[0] : null;
  };

  // The option to take from a list that shows all its choices. Whole words only: "no" must not
  // choose "Not applicable".
  // choose: asked when no option has the wanted text; gives back one option's text, or nothing.
  F.pickOption = async (options, names, choose) => {
    const starting = (name) => {
      const found = options.filter((o) => F.norm(o.textContent).startsWith(name)
        && !/[a-z0-9]/.test(F.norm(o.textContent).charAt(name.length)));
      return found.length === 1 ? found[0] : null;
    };
    const exact = (name) => options.find((o) => F.norm(o.textContent) === name);
    let option = names ? names.map(exact).find(Boolean) || names.map(starting).find(Boolean)
      : (options.length === 1 ? options[0] : null);
    if (!option && names && choose) {
      const text = await choose(options.map((o) => F.clean(o.textContent)));
      option = text && exact(F.norm(text));
    }
    return option || null;
  };


  // "Other / Not listed": the same rule for every list, only when the list lacks the name.
  F.holdsName = (texts, names) => texts.some((text) => names.some((name) => F.norm(text).includes(name)));
  // the one such choice among these options
  F.onlyNotListed = (options) => {
    const found = options.filter((o) => AUTOFILL_NOT_LISTED_WORDS.test(F.clean(o.textContent)));
    return found.length === 1 ? found[0] : null;
  };
  // The option to take, or nothing. options(): the choices shown now; the widget has already made
  // sure the list answered. search(word): optional, for a list that shows only what you type.
  F.findNotListed = async (names, options, search) => {
    if (F.holdsName(options().map((o) => o.textContent), names)) return null;
    const one = () => F.onlyNotListed(options());
    let option = one();
    for (const word of search ? AUTOFILL_NOT_LISTED_NAMES : []) {
      if (option) break;
      search(word);
      option = await F.waitFor(one);
    }
    return option;
  };

  F.noOptionLike = (names) => `no option like "${names?.[0] || 'a single choice'}"`;
  F.widgetOf = (el) => F.widgets.find((w) => w.matches(el));
})(window.JcoFill);
