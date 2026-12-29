// The application log, its shape (background worker; loaded by ../background.js). Pure: no storage here
// (app-log-store.js), no messages. One list of applications; each application holds its steps, each step
// the page report and the clicks, each click what the page saw of its own requests:
//   application { id, tab, host, path, started, lastAt, ended?, steps: [
//     step { n, label, signature, at, page: <report>|null, clicks: [ click { n, id, at, via, click, ... } ] } ] }
// Who is who: an application is a tab's run of pages (first host + path, tab, start time); a step is a page
// of it (a new one when the boxes on the page differ); a click's number is given when the click starts, so
// a verdict that arrives after the page changed still lands in its own click (matched by the id the page made).

const AppLogTree = (() => {
  const last = (list) => list[list.length - 1];

  // The open application of a tab: the newest one, if it was not ended by a submit and is not idle.
  const openOf = (apps, tab, now) => {
    const app = last(apps.filter((a) => a.tab === tab));
    return app && !app.ended && now - app.lastAt < AUTOFILL_APP_IDLE_MS ? app : null;
  };

  const start = (apps, tab, url, now) => {
    let host = '';
    let path = '';
    try { ({ hostname: host, pathname: path } = new URL(url)); } catch (_) { /* no address: the tab alone names it */ }
    const app = { id: `${tab}-${now}`, tab, host, path, started: new Date(now).toISOString(), lastAt: now, steps: [] };
    apps.push(app);
    apps.splice(0, Math.max(0, apps.length - AUTOFILL_MAX_APPS));
    return app;
  };

  // The application a message belongs to: the tab's open one, or a new one.
  const appFor = (apps, tab, url, now) => {
    const app = openOf(apps, tab, now) || start(apps, tab, url, now);
    app.lastAt = now;
    return app;
  };

  const addStep = (app, label, signature, now, page) => {
    const step = { n: (last(app.steps)?.n || 0) + 1, label, signature, at: new Date(now).toISOString(), page, clicks: [] };
    app.steps.push(step);
    app.steps.splice(0, Math.max(0, app.steps.length - AUTOFILL_MAX_APP_STEPS));
    return step;
  };

  // The step clicks go to: the one last seen; a click before any page report makes a step with no page.
  const currentStep = (app, now) => (app.current && app.steps.find((s) => s.n === app.current))
    || last(app.steps) || addStep(app, '', '', now, null);

  // A page report: the same boxes as an earlier step of this application update it, others open a new step.
  const addPage = (app, signature, report, now) => {
    const known = app.steps.find((s) => s.signature === signature);
    const step = known || addStep(app, report.step || '', signature, now, null);
    step.page = report;
    // the code of the boxes is kept once per step name, on its newest report: storage is limited
    app.steps.filter((s) => s !== step && s.label === step.label && s.page)
      .forEach((s) => { delete s.page.shapes; delete s.page.adders; });
    app.current = step.n;
    return step;
  };

  const addClick = (step, click) => {
    const added = { n: (last(step.clicks)?.n || 0) + 1, ...click };
    step.clicks.push(added);
    step.clicks.splice(0, Math.max(0, step.clicks.length - AUTOFILL_MAX_STEP_CLICKS));
    return added;
  };

  // The click with this id in the tab's applications (the page that judges it may be a later one).
  const findClick = (apps, tab, id) => {
    for (const app of [...apps].reverse().filter((a) => a.tab === tab)) {
      for (const step of [...app.steps].reverse()) {
        const click = step.clicks.find((c) => c.id === id);
        if (click) return { app, step, click };
      }
    }
    return null;
  };

  return { openOf, appFor, addPage, addClick, currentStep, findClick };
})();
