// Every "why is this left for you" text in the panel. Change the words here, nowhere else.
((F) => {
  F.why = {
    noAnswer: 'no saved answer matched this question',
    private: 'private information, never filled',
    otherAnswer: (now) => `already filled with "${now}", which is not your saved answer`,
    notAChoice: (value) => `your answer "${value}" was not found in the choices`,
    noAgreeChoice: 'the list has no agree choice',
    listShut: 'the list did not open',
    notKept: 'the page did not keep what was filled',
    pickedOther: (shown) => `the page picked "${shown}", which is not your answer: remove it`,
    cleared: 'the page cleared it after filling',
    noResume: 'pick a resume in this panel first',
    resumeNotShown: 'attached, but the page does not show it',
    notTicked: 'could not tick it',
    notBuilt: 'this kind of box is not built yet',
    noHistory: (file) => `nothing saved for these blocks yet (${file})`,
    unknownEntry: (shown) => `holds "${shown}", which is not in your saved list: left alone`,
    emptyBlocksLeft: 'empty blocks left alone, so nothing is entered twice: check the blocks above',
    noAddFound: 'no "Add" button was found',
    addDidNothing: (seen) => `pressing "Add" showed no new block (boxes it could read: ${seen || 'none'})`,
    pressAdd: (count, why) => `${count} more saved, not added (${why || 'it stopped early'}): press "Add" for each, then Fill again`,
    maybeListed: (name) => `"${name}" is already on the page with other details: check it, nothing was added`,
    saveRefused: 'the page did not accept Save: left open for you',
    badDate: (text) => `date "${text}" not understood: write it as 2024-02`,
    otherEntries: 'not filled or saved: check them yourself',
  };

  // The reasons that say the fill does not know how this page is built (not that your answer is missing):
  // these are reported to the server (unknown.js). Add a reason here to have it reported.
  const SHAPE = [F.why.listShut, F.why.notKept, F.why.cleared, F.why.notBuilt, F.why.resumeNotShown,
    F.why.notTicked, F.why.noAgreeChoice, F.why.saveRefused, F.why.otherEntries];
  F.why.isShape = (problem) => SHAPE.includes(problem) || /^your answer "/.test(problem);
})(window.JcoFill);
