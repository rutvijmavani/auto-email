"""What the extension decides after a click, whatever the button says (autofill/step-*.js).

Each button on pages/steps.html does one different thing. The page is filled by hand, the button is
clicked, and what the extension judged (and whether it saved for good) is written down.
"""
import json
import os

from pages_check import HERE, QUIET_MS, TIMEOUT_MS, inject, install_chrome, manifest_scripts, stored_apps

URL = "https://careers.acme.example.test/apply"
SCENES = ["next", "review", "submit-gone", "submit-lock", "submit-note", "blocked", "vanish", "analytics", "nothing"]
# the answers typed in before every click
ANSWERS = {"fullname": "Sam Rivera", "email": "sam.rivera@example.test", "town": "Newark"}
# the page's own request addresses: answered with a plain OK, nothing leaves the PC
FAKE_API = ("/api/apply", "/api/ping")
RECORD_VERDICT = """() => {
  const judge = window.JcoFill.judgeStep;
  window.__verdicts = [];
  window.JcoFill.judgeStep = (...args) => { const v = judge(...args); window.__verdicts.push(v); return v; };
}"""


def check_scene(browser, scene):
    page = browser.new_page()
    page.set_default_timeout(TIMEOUT_MS)
    errors, drafts = [], []
    page.on("pageerror", lambda e: errors.append(str(e)))

    def serve(route):
        if route.request.url == URL:
            route.fulfill(path=os.path.join(HERE, "pages", "steps.html"), content_type="text/html; charset=utf-8")
        elif route.request.url.endswith(FAKE_API):
            route.fulfill(status=200, body='{"applicationId": "7f3a9c2e-1b4d-4e8a-9c61-0d5e2f8a7b34"}', content_type="application/json")   # a site tells you the application id
        else:
            route.abort()

    def server(message):
        if message["type"] == "AUTOFILL_DRAFT":
            drafts.append(message["submitted"])
            return {"count": len(message["answers"]), "queued": False}
        return {"fields": []}

    page.route("**/*", serve)
    page.expose_function("__server", server)
    install_chrome(page)
    page.add_init_script("sessionStorage.setItem('jco-fill-on', 'yes')")   # as after a click on Fill
    page.goto(URL)
    config = manifest_scripts(0)
    inject(page, config["js"], config.get("css", []))
    inject(page, [manifest_scripts(2)["js"][0]])   # the page's own request watcher (the extension runs it in the page)
    page.add_style_tag(content="#jco-fill-panel { pointer-events: none !important; }")   # the practice buttons sit under it
    page.evaluate(RECORD_VERDICT)
    for box, value in ANSWERS.items():
        page.fill("#" + box, value)
    page.wait_for_timeout(QUIET_MS)
    drafts.clear()
    page.click("#" + scene)
    page.wait_for_timeout(QUIET_MS * 2)
    logged = [click for app in stored_apps(page) for step in app["steps"] for click in step["clicks"]]
    keep = ("via", "verdict", "sent", "formSent", "afterReload", "requests", "signals")   # not the times
    result = {"judged": page.evaluate("() => window.__verdicts"), "saved_for_good": True in drafts,
              "logged": [dict({k: row[k] for k in keep}, click={k: row["click"][k] for k in ("tag", "id", "text")})
                         for row in logged],
              "page_errors": errors}
    page.close()
    return result


FORM_URL = "https://careers.acme.example.test/job_app?for=acme&token=1"
THANKS_URL = "https://careers.acme.example.test/job_app/confirmation?for=acme&token=1"


def check_thanks_page(browser):
    """The site sends the application and moves to a thank-you page at another address: the answers
    are still saved for good, under the key the form had."""
    page = browser.new_page()
    page.set_default_timeout(TIMEOUT_MS)
    errors, drafts = [], []
    page.on("pageerror", lambda e: errors.append(str(e)))

    def serve(route):
        url = route.request.url
        if url == FORM_URL:
            route.fulfill(path=os.path.join(HERE, "pages", "steps.html"), content_type="text/html; charset=utf-8")
        elif url == THANKS_URL:
            route.fulfill(body="<!doctype html><title>Thank you</title><h1>Thank you for applying.</h1>",
                          content_type="text/html; charset=utf-8")
        elif url.endswith(FAKE_API):
            route.fulfill(status=200, body="{}", content_type="application/json")
        else:
            route.abort()

    def server(message):
        if message["type"] == "AUTOFILL_DRAFT":
            drafts.append({"submitted": message["submitted"], "key": message["key"]})
            return {"count": len(message["answers"]), "queued": False}
        return {"fields": []}

    page.route("**/*", serve)
    page.expose_function("__server", server)
    install_chrome(page)
    page.add_init_script("sessionStorage.setItem('jco-fill-on', 'yes')")
    page.goto(FORM_URL)
    config = manifest_scripts(0)
    inject(page, config["js"], config.get("css", []))
    inject(page, [manifest_scripts(2)["js"][0]])
    page.add_style_tag(content="#jco-fill-panel { pointer-events: none !important; }")
    for box, value in ANSWERS.items():
        page.fill("#" + box, value)
    page.wait_for_timeout(QUIET_MS)
    form_key = next((d["key"] for d in drafts if not d["submitted"]), None)   # the key the form had before leaving
    drafts.clear()
    page.click("#submit-leave")
    page.wait_for_url(THANKS_URL)
    inject(page, config["js"], config.get("css", []))   # the extension runs again on the new page
    page.wait_for_timeout(QUIET_MS * 2)
    saved = [d["key"] for d in drafts if d["submitted"]]
    page.close()
    return {"saved_for_good_once": len(saved) == 1, "under_the_form_key": saved == [form_key] and form_key is not None,
            "page_errors": errors}


WORKDAY = "https://acme.wd1.myworkdayjobs.com/wday"
APP = "1cf12ae35be590020cc80a6df92c0000"
# what Workday sent after a click (as the click log lists it) -> what the extension must decide
WORKDAY_CALLS = {
    "finalize-ok": ([("POST", f"{WORKDAY}/cxs/acme/jobapplication/{APP}/finalize", 200)], False, "submit"),
    "validate-ok": ([("PUT", f"{WORKDAY}/calypso/cxs/jobapplication/acme/package/{APP}/validate", 200)], False, "next"),
    "validate-with-errors": ([("PUT", f"{WORKDAY}/calypso/cxs/jobapplication/acme/package/{APP}/validate", 200)], True, "blocked"),
    "finalize-refused": ([("POST", f"{WORKDAY}/cxs/acme/jobapplication/{APP}/finalize", 500)], False, "unsure"),
    "resume-only": ([("POST", f"{WORKDAY}/cxs/acme/jobapplication/{APP}/resume", 200)], False, "unsure"),
    "other-site": ([("POST", f"https://careers.acme.example.test/jobapplication/{APP}/finalize", 200)], False, "unsure"),
}
STEP = "https://careers.acme.example.test/hcmUI/CandidateExperience/en/sites/X/job/9/apply/section/"
ORACLE = "https://fa-exhh-saasfaprod1.fa.ocs.oraclecloud.com/hcmRestApi/resources/latest"
# the same, for Oracle Cloud: only the call that sends the application counts, never the draft saves
ORACLE_CALLS = {
    "send-ok": ([("POST", f"{ORACLE}/recruitingCEJobApplications", 201)], False, "submit"),
    "send-ok-any-host": ([("POST", "https://careers.acme.example.test/hcmRestApi/resources/latest/recruitingCEJobApplications", 201)],
                         False, "submit"),
    "send-after-uploads": ([("POST", f"{ORACLE}/recruitingCECandidates/1/child/attachments/", 201),
                            ("POST", f"{ORACLE}/recruitingCEJobApplications", 201)], False, "submit"),
    # the send succeeded: it was accepted, whatever error text the page still shows
    "send-with-errors": ([("POST", f"{ORACLE}/recruitingCEJobApplications", 201)], True, "submit"),
    "send-refused": ([("POST", f"{ORACLE}/recruitingCEJobApplications", 400)], False, "unsure"),
    "draft-save": ([("PATCH", f"{ORACLE}/recruitingCEJobApplicationDrafts/300002733527138", 200)], False, "unsure"),
    "draft-create": ([("POST", f"{ORACLE}/recruitingCEJobApplicationDrafts", 201)], False, "unsure"),
    "other-api": ([("POST", "https://careers.acme.example.test/api/v2/applications", 201)], False, "unsure"),
    # Next sends no call: the step number in the page address goes up (any host)
    "next-step-up": ([], False, "next", (STEP + "1", STEP + "2")),
    "next-step-up-with-errors": ([], True, "next", (STEP + "2", STEP + "3")),
    "same-step-with-errors": ([], True, "blocked", (STEP + "2", STEP + "2")),
    "step-back": ([], False, "unsure", (STEP + "3", STEP + "2")),
    "no-step-in-address": ([], False, "unsure", ("https://careers.acme.example.test/apply", "https://careers.acme.example.test/apply")),
}
GREENHOUSE = "https://job-boards.greenhouse.io/acme/jobs/8896680002"
CAPTCHA = "https://www.recaptcha.net/recaptcha/enterprise/clr"
# Greenhouse: the application is a POST to the job's own address; the captcha calls beside it do not count
GREENHOUSE_CALLS = {
    "send-ok": ([("POST", GREENHOUSE, 200)], False, "submit"),
    "send-old-host": ([("POST", "https://boards.greenhouse.io/acme/jobs/8896680002", 200)], False, "submit"),
    "send-among-captcha": ([("POST", CAPTCHA, 0), ("POST", GREENHOUSE, 200)], False, "submit"),
    "send-with-errors": ([("POST", GREENHOUSE, 200)], True, "submit"),
    "send-refused": ([("POST", GREENHOUSE, 422)], False, "unsure"),
    "captcha-only": ([("POST", CAPTCHA, 200)], False, "unsure"),
    "page-moves-to-confirmation": ([], False, "submit", (GREENHOUSE, GREENHOUSE + "/confirmation")),
    "already-on-confirmation": ([], False, "unsure", (GREENHOUSE + "/confirmation", GREENHOUSE + "/confirmation")),
}
LEVER = "https://jobs.lever.co/acme/11111111-2222-3333-4444-555555555555"
# Lever: no call of its own was seen on a real Submit; only the page moving to its "thanks" address proves it
LEVER_CALLS = {
    "page-moves-to-thanks": ([], False, "submit", (LEVER + "/apply", LEVER + "/thanks")),
    "page-moves-to-thanks-with-query": ([], False, "submit", (LEVER + "/apply", LEVER + "/thanks?x=1")),
    "already-on-thanks": ([], False, "unsure", (LEVER + "/thanks", LEVER + "/thanks")),
    "stays-on-apply": ([], False, "unsure", (LEVER + "/apply", LEVER + "/apply")),
    "stays-with-errors": ([], True, "blocked", (LEVER + "/apply", LEVER + "/apply")),
}
JUDGE_CALLS = """([calls, withError, pages]) => {
  const F = window.JcoFill;
  const page = (errors, url) => ({ filled: new Map(), empty: new Set(), lockedCount: 0, errors, notes: new Set(), pageText: '', url });
  const requests = calls.map(([method, url, status]) => ({ method, url, status }));
  return F.judgeStep(page(0, pages[0]), page(withError ? 1 : 0, pages[1]), false, requests);
}"""


def check_site_calls(browser, cases):
    """A site's rule alone: the calls it sent, and whether errors showed, decide the verdict."""
    page = browser.new_page()
    page.set_default_timeout(TIMEOUT_MS)
    install_chrome(page)
    page.route("**/*", lambda route: route.fulfill(path=os.path.join(HERE, "pages", "steps.html"),
                                                   content_type="text/html; charset=utf-8"))
    page.goto(URL)
    config = manifest_scripts(0)
    inject(page, config["js"], config.get("css", []))
    result = {name: {"judged": page.evaluate(JUDGE_CALLS, [case[0], case[1], case[3] if len(case) > 3 else ["", ""]]),
                     "expected": case[2]}
              for name, case in cases.items()}
    page.close()
    return result


def run_steps(browser):
    result = {scene: check_scene(browser, scene) for scene in SCENES}
    result["thank-you-page"] = check_thanks_page(browser)
    result["workday-calls"] = check_site_calls(browser, WORKDAY_CALLS)
    result["oracle-calls"] = check_site_calls(browser, ORACLE_CALLS)
    result["greenhouse-calls"] = check_site_calls(browser, GREENHOUSE_CALLS)
    result["lever-calls"] = check_site_calls(browser, LEVER_CALLS)
    return result
