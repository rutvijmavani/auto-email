// Work and school blocks, filled from your saved jobs and schools. The same on every site: a
// platform only says which boxes make up each block.
//   F.fillHistory(readBlocks, addFor)
//     readBlocks() gives the blocks the page has right now, in page order: [{ el, label, part }],
//     part is 'month', 'day', 'year' for a date box, 'date' for one box that takes the whole date
//     (its widget has dateText(el, {year, month, day}, isEnd)), and '' otherwise. addFor(kind), optional, gives
//     the "Add" of a kind's section; without it that "Add" is looked for after the last block.
//     Gives back panel lines.
// When more is saved than the page has blocks for, the section's "Add" is pressed, once per entry.
//   A platform may also give, as a third argument, { listed(kind, entry), finishBlock(kind) }:
//     listed gives 'listed' / 'similar' for an entry the page already shows (not added again), else '';
//     finishBlock presses the pop-up's own Save after a block was filled without a problem; gives a
//     problem text, or '' when it was saved. Without it the block is left as filled;
//     beforeAdd() is called just before an "Add" is pressed.
((F) => {
  const SAVED_IN = { work: '"jobs" in profile.json', school: '"schools" in profile.json' };

  const columnOf = (kind, box) => Object.keys(AUTOFILL_HISTORY[kind].boxes)
    .find((column) => AUTOFILL_HISTORY[kind].boxes[column].test(box.label));

  // For platforms whose entry is one container of boxes (SuccessFactors' table, Avature's div):
  // a box is a history box when some kind's column answers its label; a container is an entry only
  // if it holds the first key box (employer, school) of some kind.
  F.historyBox = {
    isBox: (el) => Object.values(AUTOFILL_HISTORY).some((kind) => Object.values(kind.boxes).some((re) => re.test(F.labelOf(el)))),
    isEntry: (container) => [...container.querySelectorAll('input')].some((el) => {
      const label = F.labelOf(el);
      return Object.values(AUTOFILL_HISTORY).some((kind) => kind.boxes[kind.key[0]].test(label));
    }),
  };

  // A block is of the kind whose first key box it has: a work block has an employer.
  const kindOf = (block) => Object.keys(AUTOFILL_HISTORY)
    .find((kind) => block.some((box) => columnOf(kind, box) === AUTOFILL_HISTORY[kind].key[0]));

  // A box that takes a whole date ('date') is written by the box's own widget from the saved parts.
  const valueOf = (entry, column, part, box) => {
    if (part === 'date') {
      const parts = { year: entry[`${column}_year`], month: entry[`${column}_month`], day: entry[`${column}_day`] };
      return F.widgetOf(box.el).dateText(box.el, parts, column === 'end');
    }
    return entry[part ? `${column}_${part}` : column] || '';
  };

  // What a saved value may be called on the page.
  const namesOf = (box, value) => {
    if (box.part === 'month') {
      const month = AUTOFILL_MONTHS[Number(value) - 1];
      return [month.slice(0, 3), month, value.padStart(2, '0'), value];
    }
    if (box.part === 'day') return [value, value.padStart(2, '0')];
    return F.widgetOf(box.el).list ? F.optionNames(box.el, value) : [F.norm(value)];
  };

  // Date boxes are compared whole: "1" is not "10".
  const holds = (box, value) => {
    const now = F.held(box.el);
    return namesOf(box, value).some((name) => (box.part ? F.norm(now) === name : F.same(box.el, now, name)));
  };

  // Which saved entry belongs in which block. A block that already shows an entry keeps it; empty
  // blocks take the rest in order, unless some block shows something that is not saved: that may be
  // a saved entry spelled differently, and filling it again would enter it twice.
  const match = (kind, blocks, entries) => {
    const used = new Set();
    const pairs = [];
    const empty = [];
    const unknown = [];
    blocks.forEach((block, index) => {
      const shown = AUTOFILL_HISTORY[kind].key
        .map((column) => [column, block.find((box) => columnOf(kind, box) === column)])
        .map(([column, box]) => ({ column, box, now: box ? F.held(box.el) : '' }));
      if (shown.every((s) => !s.now)) { empty.push({ block, index }); return; }
      const found = !shown[0].now ? [] : entries.filter((entry) => !used.has(entry)
        // "Not listed" says nothing about which school: the block's other key box decides
        && shown.every((s) => !s.now || (entry[s.column] && (holds(s.box, entry[s.column])
          || (s.column === 'school' && AUTOFILL_NOT_LISTED_WORDS.test(s.now))))));
      if (found.length !== 1) { unknown.push({ index, now: shown.map((s) => s.now).filter(Boolean).join(', ') }); return; }
      used.add(found[0]);
      pairs.push({ block, index, entry: found[0] });
    });
    const rest = entries.filter((entry) => !used.has(entry));
    if (!unknown.length) {
      empty.forEach(({ block, index }) => {
        if (rest.length) pairs.push({ block, index, entry: rest.shift() });
      });
    }
    return { pairs: pairs.sort((a, b) => a.index - b.index), unknown, rest, empty };
  };

  const fillBlock = async (kind, { block, index, entry }, extras = {}) => {
    const { title, key, boxes } = AUTOFILL_HISTORY[kind];
    const name = `${title} ${index + 1} (${entry[key[0]]})`;
    const order = Object.keys(boxes);
    const lines = [];
    let filled = 0;
    let how = 'from your saved list';
    const boxesNow = block.map((box) => ({ ...box, column: columnOf(kind, box) }));
    // a required box that no saved column answers is still reported
    boxesNow.filter((box) => !box.column && !F.held(box.el) && F.isRequired(box.el))
      .forEach((box) => lines.push({ label: `${name}: ${box.label}`, problem: F.why.noAnswer }));
    const mine = boxesNow.filter((box) => box.column)
      .sort((a, b) => order.indexOf(a.column) - order.indexOf(b.column));
    for (const box of mine) {
      const el = F.live(box.el);
      if (!el) continue;
      const here = { ...box, el };
      const value = valueOf(entry, box.column, box.part, box);
      const now = F.held(el);
      const label = `${name}: ${box.label}${box.part ? ` ${box.part}` : ''}`;
      if (!value) {
        // a box the page has switched off (the end date of a current job) takes no answer
        if (!now && F.isRequired(el) && !el.disabled) lines.push({ label, problem: F.why.noAnswer });
      } else if (now) {
        if (!holds(here, value)) lines.push({ label, problem: F.why.otherAnswer(now) });
      } else {
        const names = namesOf(here, value);
        const wanted = { value, names, typed: true };
        const { problem, notListed } = box.column === 'school' ? await F.fillSchool(el, wanted)
          : { problem: await F.widgetOf(el).fill(el, { ...wanted, choose: null }) };
        if (!problem || notListed) {
          filled += 1;
          if (notListed) how += `; ${notListed}`;
        } else lines.push({ label, problem: problem === F.noOptionLike(names) ? F.why.notAChoice(value) : problem });
      }
    }
    if (filled) lines.unshift({ label: name, how, problem: '' });
    // saved only when nothing above went wrong: blank is better than wrong
    if (filled && !lines.some((line) => line.problem) && extras.finishBlock) {
      const problem = await extras.finishBlock(kind);
      if (problem) lines.push({ label: name, problem });
    }
    // "safe" is the line's label without your saved entry's name: what may be reported to the server
    return lines.map((line) => ({ ...line, safe: line.label.replace(name, `${title} ${index + 1}`) }));
  };

  const follows = (a, b) => Boolean(a.compareDocumentPosition(b) & Node.DOCUMENT_POSITION_FOLLOWING);

  // Never a button that submits the form, never a link that leaves the page.
  const isAdd = (el) => {
    const text = F.clean(el.innerText || el.value || el.getAttribute('aria-label') || el.title);
    const href = el.getAttribute('href') || '';
    return AUTOFILL_ADD_WORDS.test(text) && F.visible(el) && !el.closest(F.OUR_PANELS)
      && !(el.type === 'submit' && el.form) && (!href || /^(#|javascript:)/i.test(href));
  };

  // A section's "Add" sits after its last block and before the next block of another section.
  const addControl = (blocks, kind) => {
    const last = blocks.map(kindOf).lastIndexOf(kind);
    if (last < 0) return null;
    const end = blocks[last][blocks[last].length - 1].el;
    const next = blocks[last + 1]?.[0].el;
    return [...document.querySelectorAll(AUTOFILL_ADD_CONTROLS)]
      .find((el) => follows(end, el) && (!next || follows(el, next)) && isAdd(el)) || null;
  };

  // The blocks of a kind that hold nothing yet, with their place among that kind.
  const emptyBlocks = (kind, blocks) => blocks.map((block, index) => ({ block, index }))
    .filter(({ block }) => !block.some((box) => AUTOFILL_HISTORY[kind].key.includes(columnOf(kind, box))
      && F.held(box.el)));

  // Takes entries off "rest" as it fills them; what stays there is for you.
  const addBlocks = async (kind, readBlocks, rest, addFor, extras) => {
    const lines = [];
    const ofKind = () => readBlocks().filter((block) => kindOf(block) === kind);
    const named = () => {
      // the platform knows this is the section's "Add", even where it sits in a form
      const el = addFor?.(kind);
      return el && F.visible(el) ? el : null;
    };
    let stopped = '';   // why pressing "Add" ended before every saved entry was in
    while (rest.length) {
      const add = addFor ? named() : addControl(readBlocks(), kind);
      if (!add) {
        stopped = F.why.noAddFound;
        F.log('history', `${kind}: no "Add" control found (${rest.length} entries still to enter, ${ofKind().length} blocks of this kind)`, 'warn');
        break;
      }
      const before = ofKind().length;
      extras.beforeAdd?.();   // the platform notes the page as it is, to see what pressing "Add" brings
      F.log('history', `${kind}: pressing "${F.clean(add.innerText || add.value || add.getAttribute('aria-label')).slice(0, 40)}" `
        + `<${add.tagName.toLowerCase()}>; ${before} blocks of this kind now, ${rest.length} entries still to enter`);
      add.click();
      // counted, not told apart by element: a page may redraw the old blocks too
      const made = await F.waitFor(() => {
        const now = ofKind();
        return now.length > before && emptyBlocks(kind, now).pop();
      }, AUTOFILL_BLOCK_WAIT_MS);
      if (!made) {
        // what could be read after the press, so a miss can be traced from the panel alone
        stopped = F.why.addDidNothing(readBlocks().flat().map((box) => box.label).slice(0, 6).join(', '));
        F.log('history', `${kind}: "Add" was pressed but no new empty block appeared within ${AUTOFILL_BLOCK_WAIT_MS} ms `
          + `(blocks of this kind ${before} -> ${ofKind().length}, boxes readable: ${readBlocks().flat().length})`, 'warn');
        break;
      }
      F.log('history', `${kind}: a new block appeared (${before} -> ${ofKind().length} blocks)`);
      lines.push(...await fillBlock(kind, { ...made, entry: rest.shift() }, extras));
    }
    return { lines, stopped };
  };

  // Entries the page already shows are not entered again; a similar one is reported, not guessed at.
  const withoutListed = (kind, entries, extras, lines) => entries.filter((entry) => {
    const found = extras.listed?.(kind, entry);
    if (found === 'similar') lines.push({ label: entry[AUTOFILL_HISTORY[kind].key[0]], problem: F.why.maybeListed(entry[AUTOFILL_HISTORY[kind].key[0]]) });
    return !found;
  });

  const fillKind = async (kind, readBlocks, blocks, entries, addFor, extras) => {
    const heading = `${AUTOFILL_HISTORY[kind].title} blocks`;
    if (!entries.length) return [{ label: heading, problem: F.why.noHistory(SAVED_IN[kind]) }];
    const lines = [];
    const { pairs, unknown, rest, empty } = match(kind, blocks, withoutListed(kind, entries, extras, lines));
    for (const pair of pairs) lines.push(...await fillBlock(kind, pair, extras));
    // not beside an entry we cannot place: it may be one of those left
    let stopped = '';
    if (!unknown.length) {
      const added = await addBlocks(kind, readBlocks, rest, addFor, extras);
      lines.push(...added.lines);
      stopped = added.stopped;
    }
    unknown.forEach(({ index, now }) => lines.push(
      { label: `${AUTOFILL_HISTORY[kind].title} ${index + 1}`, problem: F.why.unknownEntry(now) },
    ));
    if (unknown.length && empty.length) lines.push({ label: heading, problem: F.why.emptyBlocksLeft });
    else if (rest.length) {
      lines.push({ label: heading, problem: F.why.pressAdd(rest.length, stopped) });
      if (stopped) F.reportUnknown({ what: `${kind}: ${stopped}`, labels: readBlocks().flat().map((box) => box.label) });
    }
    return lines;
  };

  F.fillHistory = async (readBlocks, addFor, extras = {}) => {
    const blocks = readBlocks();
    // a section can have its "Add" and no block yet
    const open = Object.keys(AUTOFILL_HISTORY).filter((kind) => addFor?.(kind));
    if (!blocks.length && !open.length) return [];
    const lines = [];
    const kinds = blocks.map(kindOf);
    F.log('history', `starting: ${blocks.length} blocks read (${kinds.map((k) => k || '?').join(',')}), sections with an Add: ${open.join(',') || 'none'}`);
    try {
      const history = await F.ask('/history', {});
      history.bad_dates.forEach((text) => lines.push({ label: 'Saved dates', problem: F.why.badDate(text) }));
      for (const kind of Object.keys(AUTOFILL_HISTORY)) {
        const mine = blocks.filter((_, at) => kinds[at] === kind);
        if (mine.length || open.includes(kind)) {
          lines.push(...await fillKind(kind, readBlocks, mine, history[kind], addFor, extras));
        }
      }
    } catch (e) {
      F.log('history', `work history / education stopped: ${F.safeText(e.message)} | ${F.safeText(e.stack).slice(0, 300)}`, 'error');
      lines.push({ label: 'Work history and education', problem: e.message });
    }
    if (kinds.some((kind) => !kind)) lines.push({ label: 'Other repeating entries', problem: F.why.otherEntries });
    return lines;
  };
})(window.JcoFill);
