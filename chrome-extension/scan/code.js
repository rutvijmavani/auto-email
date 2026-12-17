// The field scan's notes on how a page is built, for adding support for a site: pieces of its
// code with typed values, links and long lists taken out.
((S) => {
  const shapes = new Map();    // step|kind of box -> how it is built

  const nameOf = (el) => `${el.tagName.toLowerCase()}${el.id ? `#${el.id}` : ''}`
    + [...el.classList].map((c) => `.${c}`).join('');
  const kindOf = (el, type) => `${type}|${el.tagName.toLowerCase()}|${[...el.classList].sort().join('.')}`;

  // What the page's boxes hold, longest first: these never go into a report's code.
  const answersOf = (fields) => [...new Set(fields.map((f) => f.value))]
    .filter((v) => v.length > 2 && v !== '(not read)').sort((a, b) => b.length - a.length);
  const scrub = (text, answers) => answers.reduce((out, answer) => out.split(answer).join('(answer)'), text)
    .replace(/[\w.+-]+@[\w-]+\.[\w.-]+/g, '(email)');

  // The page's code around a box, without typed values, links or long lists.
  const codeOf = (el, answers, levels) => {
    let node = el;
    for (let i = 0; i < levels && node.parentElement && node.parentElement !== el.ownerDocument.body; i += 1) {
      if (node.parentElement.outerHTML.length > AUTOFILL_SHAPE_MAX_CHARS * 3) break;
      node = node.parentElement;
    }
    const copy = node.cloneNode(true);
    copy.querySelectorAll(`script, style, svg, #${S.PANEL_ID}`).forEach((n) => n.remove());
    copy.querySelectorAll('select, ul, ol, [role="listbox"]').forEach((list) => [...list.children]
      .slice(AUTOFILL_SHAPE_LIST_ITEMS).forEach((n) => n.remove()));
    [copy, ...copy.querySelectorAll('*')].forEach((n) => {
      ['value', 'href', 'src', 'srcdoc', 'action'].forEach((a) => n.removeAttribute(a));
      if (n.tagName === 'TEXTAREA') n.textContent = '';
      [...n.attributes].forEach((a) => { a.value = scrub(a.value, answers); });
      n.childNodes.forEach((child) => {
        if (child.nodeType === 3) child.nodeValue = scrub(child.nodeValue, answers);
      });
    });
    return copy.outerHTML.replace(/\s+/g, ' ').slice(0, AUTOFILL_SHAPE_MAX_CHARS);
  };

  // The boxes a box sits in, nearest first: this shows which ones form one repeated entry.
  const parentsOf = (el) => {
    const parents = [];
    for (let n = el.parentElement; n && n.tagName !== 'BODY' && parents.length < AUTOFILL_SHAPE_PARENTS;
      n = n.parentElement) {
      const title = S.textOf(n.querySelector(':scope > legend, :scope > h1, :scope > h2, :scope > h3, :scope > h4'));
      parents.push(title ? `${nameOf(n)} [${S.short(title)}]` : nameOf(n));
    }
    return parents;
  };

  // One example per kind of box, and where the first two of each repeated question sit.
  const describe = (step, fields, elements) => {
    const answers = answersOf(fields);
    const labels = new Map();
    fields.forEach((f) => labels.set(f.label, (labels.get(f.label) || 0) + 1));
    const named = new Map();
    const inStep = () => [...shapes.keys()].filter((id) => id.startsWith(`${step}|`));
    fields.forEach((f, i) => {
      const kind = kindOf(elements[i], f.type);
      if (!shapes.has(`${step}|${kind}`) && inStep().length < AUTOFILL_MAX_SHAPES) {
        shapes.set(`${step}|${kind}`, {
          kind, label: f.label, closed: codeOf(elements[i], answers, AUTOFILL_SHAPE_LEVELS),
        });
      }
      const nth = (named.get(f.label) || 0) + 1;
      named.set(f.label, nth);
      if (labels.get(f.label) > 1 && nth <= 2) f.parents = parentsOf(elements[i]);
    });
    return inStep().map((id) => shapes.get(id));
  };

  // The "Add" controls that make one more work or school block, and what pressing one would do.
  const describeAdders = (found, fields) => {
    const answers = answersOf(fields);
    return found.slice(0, AUTOFILL_MAX_SHAPES).map((el) => ({
      text: S.short(S.clean(el.textContent || el.value)),
      link: (el.getAttribute('href') || '').match(/^(#|javascript:|)/i)[0],
      code: codeOf(el, answers, 1),
    }));
  };

  const shapeOf = (step, el, type) => shapes.get(`${step}|${kindOf(el, type)}`);

  Object.assign(S, { answersOf, codeOf, describe, describeAdders, shapeOf });
})(window.JcoScan = window.JcoScan || {});
