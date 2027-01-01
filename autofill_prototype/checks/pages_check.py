"""Runs the extension's page scripts on the practice pages and says what happened.

Nothing leaves the PC: each page is served from this folder under a job site's address, every other
request is refused, and the answers come from cases/<name>.json instead of the autofill server.
"""
import json
import os

from playwright.sync_api import sync_playwright

HERE = os.path.dirname(os.path.abspath(__file__))
EXTENSION = os.path.join(HERE, "..", "..", "chrome-extension")
BROWSER = os.environ.get("AUTOFILL_CHECK_BROWSER", "msedge")
TIMEOUT_MS = int(os.environ.get("AUTOFILL_CHECK_TIMEOUT_MS", "180000"))
# longer than the extension's own quiet times (draft delay, scan settle, idle before reading lists)
QUIET_MS = int(os.environ.get("AUTOFILL_CHECK_QUIET_MS", "4000"))

CHROME_STUB = """
(() => {
  const store = {};
  window.__store = store;
  const chrome = window.chrome || (window.chrome = {});
  chrome.runtime = {
    lastError: null,
    // the application log is kept by the extension's own background code (loaded below), not by the check's server
    onMessage: { addListener(listener) { window.__appLog = listener; } },
    onInstalled: { addListener() {} },
    sendMessage(message, callback) {
      if (String(message.type).startsWith('AUTOFILL_APP_')) {
        window.__appLog(message, { tab: { id: 1, url: location.href }, frameId: 0 }, (answer) => callback && callback(answer));
        return;
      }
      window.__server(message).then((answer) => callback && callback(answer));
    },
  };
  chrome.tabs = { onRemoved: { addListener() {} } };
  let turn = Promise.resolve();
  window._inTurn = (job) => { const done = turn.then(job); turn = done.catch(() => {}); return done; };   // as autofill/background.js
  chrome.storage = { local: {
    async get(key) { return key in store ? { [key]: structuredClone(store[key]) } : {}; },
    async set(items) { Object.assign(store, structuredClone(items)); },
    async remove(key) { delete store[key]; },
  } };
})();
"""

# where a practice page "sends" the application, and what it does afterwards (as a real site would)
FAKE_APPLY = "/__apply"
SITE_SUBMITS = """([selector, quiet]) => {
  document.addEventListener('click', (event) => {
    if (!event.target.closest(selector)) return;
    const typed = quiet ? '' : [...document.querySelectorAll('input, textarea')].map((el) => el.value).join(' ');
    // quiet: a site that saved the answers box by box sends none of them at the end, and shows a message
    const done = quiet ? '<div class="success-message" role="status">Your application was successfully submitted.</div>'
      : '<h1>Thank you</h1>';
    fetch('%s', { method: 'POST', body: typed }).then(() => { document.body.innerHTML = done; });
  });
}""" % FAKE_APPLY

# what every box holds, by id (or name)
VALUES = """() => {
  const out = {};
  const boxes = 'input, select, textarea, button[aria-haspopup="listbox"], a.dropdown-select, .yesno';
  document.querySelectorAll(boxes).forEach((el, i) => {
    if (el.closest('#jco-fill-panel, [id$="_ctnr"]')) return;
    // radios of one group share a name: each is told apart by its value
    const key = el.id || (el.type === 'radio' && el.name ? `${el.name}=${el.value}` : el.name)
      || `${el.className || el.tagName}-${i}`;
    let value;
    if (el.type === 'checkbox' || el.type === 'radio') value = el.checked;
    else if (el.type === 'file') value = [...el.files].map((f) => f.name).join();
    else if (el.tagName === 'SELECT') value = el.selectedOptions[0]?.textContent || '';
    else if (el.tagName === 'A' || el.tagName === 'BUTTON') value = el.textContent.trim();
    else if (el.classList.contains('yesno')) value = el.querySelector('[aria-pressed="true"]')?.textContent || '';
    else if (el.closest('.cx-multi-select-container')) value = el.closest('.cx-multi-select-container').dataset.picked || '';
    else if (el.dataset.uxiWidgetType === 'selectinput') {
      // a search box holds its answer beside it, not in itself
      value = [...el.parentElement.querySelectorAll('[data-automation-id="selectedItem"]')]
        .map((pill) => pill.textContent).join('; ');
    } else {
      const shown = el.closest('.control')?.querySelector('.select__single-value')?.textContent;
      value = shown || el.value;
    }
    out[key] = value;
  });
  // saved entries (work, school) that a page lists as tiles once its pop-up is gone
  const tiles = [...document.querySelectorAll('.tile')].map((tile) => tile.textContent);
  if (tiles.length) out['.tile'] = tiles;
  return out;
}"""


def install_chrome(page):
    """What the browser gives the extension: chrome.*, and its application log (the real background files)."""
    # one script: the files' top-level names (AppLogTree, ...) are not shared between separate init scripts
    files = []
    for file in ("autofill/app-log-tree.js", "autofill/app-log-store.js"):
        with open(os.path.join(EXTENSION, file), encoding="utf-8") as f:
            files.append(f.read())
    page.add_init_script("\n".join([CHROME_STUB] + files))


def stored_apps(page):
    """The application log as the extension keeps it: applications, their steps, their clicks."""
    return page.evaluate("() => window.__store.autofillApps || []")


def manifest_scripts(block):
    """The files the extension itself loads, in its order: a new widget needs no change here."""
    with open(os.path.join(EXTENSION, "manifest.json"), encoding="utf-8") as f:
        return json.load(f)["content_scripts"][block]


def open_page(browser, name, case, server):
    page = browser.new_page()
    page.set_default_timeout(TIMEOUT_MS)
    errors = []
    page.on("pageerror", lambda e: errors.append(str(e)))

    def serve(route):
        request = route.request
        if request.url == case["url"]:
            file, kind = "%s.html" % name, "text/html"
        elif request.url.endswith(FAKE_APPLY):
            return route.fulfill(status=200, body="{}", content_type="application/json")
        elif request.url.endswith("/parts/combobox.js"):
            file, kind = "combobox.js", "text/javascript"
        else:
            return route.abort()
        route.fulfill(path=os.path.join(HERE, "pages", file), content_type=kind + "; charset=utf-8")

    page.route("**/*", serve)
    page.expose_function("__server", server)
    install_chrome(page)
    page.goto(case["url"])
    return page, errors


def inject(page, files, styles=()):
    for file in styles:
        page.add_style_tag(path=os.path.join(EXTENSION, file))
    for file in files:
        page.add_script_tag(path=os.path.join(EXTENSION, file))


def check_fill(browser, name, case):
    """Click Fill, then the page's Next or Submit button."""
    seen = {"company": set(), "asked": [], "choose": [], "drafts": [], "jobs": [], "unknown": [], "fill_log": []}

    def server(message):
        if message["type"] == "AUTOFILL_DRAFT_GET":
            return {"fields": []}
        if message["type"] == "AUTOFILL_FILL_LOG":   # the application log: the background worker keeps it
            seen["fill_log"].append(message)
            return {"open": 1}
        if message["type"] == "AUTOFILL_DRAFT":
            seen["drafts"].append(message)
            return {"count": len(message["answers"]), "queued": False}
        if message["type"] == "JOB_SUBMITTED":   # the popup that adds the job to the pipeline
            seen["jobs"].append(message["job"])
            return {}
        body = message["body"]
        if message["path"] == "/company":   # the real model is not used here: the first candidate, as when the server is off
            return {"company": (body.get("candidates") or [""])[0], "how": "candidate"}
        if message["path"] == "/unknown":   # what the page was not understood as: its shape, counted
            structure = body.get("structure", {})
            seen["unknown"].append({"what": body["what"], "labels": body["labels"], "problems": body["problems"],
                                    "boxes": len(structure.get("boxes", [])), "buttons": len(structure.get("buttons", []))})
            return {"new": True}
        if message["path"] in ("/step", "/log"):   # lines for the server's log: nothing to answer
            return {"ok": True}
        seen["company"].add(body.get("company", ""))
        if message["path"] == "/history":
            return case["history"]
        if message["path"] == "/choose":
            seen["choose"].append({k: body.get(k) for k in ("label", "value", "options")})
            return case.get("choices", {}).get(body["label"], {"option": None, "method": ""})
        answers = []
        for question in body["questions"]:
            label = question["label"]
            seen["asked"].append(label + (" [sign]" if question.get("sign") else ""))
            answer = case["answers"].get(label, "")
            answer = answer if isinstance(answer, dict) else {"value": answer}
            answers.append({"id": question["id"], "value": answer["value"], "root": answer.get("root", ""),
                            "how": answer.get("how", "stored" if answer["value"] else "no match")})
        return {"answers": answers}

    config = manifest_scripts(0)
    page, errors = open_page(browser, name, case, server)
    inject(page, config["js"], config.get("css", []))
    inject(page, manifest_scripts(2)["js"])  # the request watcher, which the extension runs in the page itself
    panel =page.locator("#jco-fill-panel")
    panel.locator("input[type=file]").set_input_files(
        files=[{"name": "resume.pdf", "mimeType": "application/pdf", "buffer": b"%PDF-1.4 practice"}])
    panel.get_by_role("button", name="Fill (never submits)").click()
    page.wait_for_function("""() => {
        const report = document.querySelector('#jco-fill-panel .jco-fill-report').textContent;
        return report && !report.startsWith('Filling');
    }""")
    page.wait_for_timeout(QUIET_MS)
    result = {
        "company": sorted(seen["company"]),
        "asked": seen["asked"],
        "choose": seen["choose"],
        "panel": panel.locator(".jco-fill-report").inner_text().split("\n"),
        "boxes": page.evaluate(VALUES),
    }
    # The application log gets the fill's counts (the id and times change every run, so they are not kept).
    fills = [m["fill"] for m in seen["fill_log"] if m.get("fill")]
    result["fill_log"] = [{k: v for k, v in fill.items() if k not in ("id", "at", "fill_ms", "server_ms", "fields")}
                          | {"watched_boxes": len(fill["fields"])} for fill in fills]
    # forms in the practice pages must not really send
    page.evaluate("() => document.addEventListener('submit', (e) => e.preventDefault())")
    seen["drafts"].clear()
    seen["fill_log"].clear()
    if case.get("submits"):  # the button ends the application: the page sends it and says thanks
        page.evaluate(SITE_SUBMITS, [case["after"], case.get("sends_no_answers", False)])
    page.locator(case["after"]).click()
    page.wait_for_timeout(QUIET_MS)
    result["saved_on_click"] = [{"submitted": d["submitted"], "key": d["key"], "answers": d["answers"]}
                                for d in seen["drafts"]]
    # whether the click was told to the application log as "the application was sent"
    result["fill_log_sent_on_click"] = [m["sent"] for m in seen["fill_log"] if "values" in m]
    if seen["jobs"]:
        result["job_offered"] = seen["jobs"]
    if seen["unknown"]:
        result["unknown_reports"] = seen["unknown"]
    result["page_errors"] = errors
    page.close()
    return result


# one list takes about two seconds to read, and nothing shows in between: wait longer than that
SCAN_QUIET_ROUNDS = 4


def check_scan(browser, name, case):
    """Let the read-only field scan look at the page and read its lists."""
    page, errors = open_page(browser, name, case, lambda message: {})
    scan = manifest_scripts(1)["js"]
    # as in the browser: the shared helpers come from the fill scripts, content.js is job capture
    inject(page, ["autofill/settings.js", "autofill/base.js", "autofill/app-log.js"]
           + [file for file in scan if file not in ("config.js", "content.js")])
    reports, last, quiet = [], None, 0
    for _ in range(TIMEOUT_MS // QUIET_MS):
        page.wait_for_timeout(QUIET_MS)
        reports = [s["page"] for app in stored_apps(page) for s in app["steps"] if s["page"]]
        now = [r["fields"] for r in reports]
        quiet = quiet + 1 if now == last else 0
        if quiet >= SCAN_QUIET_ROUNDS:
            break
        last = now
    keep = ("type", "label", "group", "required", "filled", "value", "options", "choices_note")
    result = {
        "reports": [{"step": r["step"], "totals": r["totals"], "fields": [{k: f[k] for k in keep}
                                                                         for f in r["fields"]]} for r in reports],
        "page_errors": errors,
    }
    page.close()
    return result


def run(names, steps=False):
    """name -> what happened, for each practice page; steps: and what each kind of click did."""
    results = {}
    with sync_playwright() as playwright:
        browser = playwright.chromium.launch(channel=BROWSER)
        for name in names:
            with open(os.path.join(HERE, "cases", name + ".json"), encoding="utf-8") as f:
                case = json.load(f)
            results[name + ".fill"] = check_fill(browser, name, case)
            results[name + ".scan"] = check_scan(browser, name, case)
        if steps:
            from steps_check import run_steps
            results["steps"] = run_steps(browser)
        browser.close()
    return results
