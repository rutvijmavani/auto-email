// The company's name from the clue record by the rules alone: the best candidate, or nothing.
// When there are several candidates, or none, the model settles it (clues/model.js); this answer is
// what the rules say before that and what is used when the model cannot be asked.
((F) => {
  F.clues.decideCompany = (record) => F.clues.candidates(record)[0]?.shown || '';
})(window.JcoFill);
