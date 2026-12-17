// Runs the extension's company-name decider (chrome-extension/autofill/clues/decide.js) on the
// recorded clue sets in clue_cases.json and prints what it picked, as JSON.
// Used by test_clues.py:  node clues_check.js
const fs = require('fs');
const path = require('path');
const vm = require('vm');

const extension = path.join(__dirname, '..', '..', 'chrome-extension', 'autofill');
const context = vm.createContext({ window: { JcoFill: { clues: {} } } });
for (const file of ['settings.js', 'clues/words.js', 'clues/candidates.js', 'clues/decide.js', 'clues/title.js']) {
  vm.runInContext(fs.readFileSync(path.join(extension, file), 'utf8'), context, { filename: file });
}
const { decideCompany, decideTitle } = context.window.JcoFill.clues;

const cases = JSON.parse(fs.readFileSync(path.join(__dirname, 'clue_cases.json'), 'utf8'));
console.log(JSON.stringify(cases.map((c) => ({ name: c.name, expected: c.company, got: decideCompany(c.record), expectedTitle: c.title, gotTitle: c.title === undefined ? undefined : decideTitle(c.record, c.company) }))));
