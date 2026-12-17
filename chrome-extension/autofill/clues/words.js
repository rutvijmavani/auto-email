// Counting words for the company clues. It knows no clue and no site.
//
// Both sides are cleaned the same way first: lower case, every punctuation mark turned into a
// space. Then a run is compared with the text word by word, with spaces ignored: "jpmorgan chase"
// matches "JPMorgan Chase" and also "JPMorganChase". Only whole words are joined, so "ramp" never
// matches inside "trampoline". No spelling mistakes are forgiven: a wrong match is worse than none.
((F) => {
  const tokens = (s) => s.toLowerCase().replace(/[^a-z0-9]+/g, ' ').trim().split(' ').filter(Boolean);

  // Letters and digits only: two names are "the same" when this is equal.
  const flat = (s) => s.toLowerCase().replace(/[^a-z0-9]/g, '');

  // How many times the run's words, glued together, equal neighbouring words of the text glued together.
  const mentions = (textTokens, words) => {
    const target = words.join('').toLowerCase();
    let count = 0;
    for (let at = 0; at < textTokens.length; at += 1) {
      let glued = '';
      for (let to = at; to < textTokens.length; to += 1) {
        glued += textTokens[to];
        if (!target.startsWith(glued)) break;
        if (glued === target) { count += 1; at = to; break; }
      }
    }
    return count;
  };

  // A line of the text that is only one of the clues says nothing new: it is the clue itself seen
  // again (a site's own calls hold its site name as a line of its own). Such lines are not counted,
  // else a label like "JPMC Candidate Experience page" would find itself in the text and win.
  const sayings = (record) => {
    const squeeze = (s) => s.replace(/\s+/g, ' ').trim().toLowerCase();
    const own = new Set(Object.values(record.names).flat().map(squeeze));
    return (record.text || '').split('\n').filter((line) => !own.has(squeeze(line))).join('\n');
  };

  F.clueWords = { tokens, flat, mentions, sayings };
})(window.JcoFill);
