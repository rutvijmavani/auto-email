// Finds a form that a page opened inside itself, by what changed: the boxes that were not on the page
// before "Add" was pressed, and the smallest part of the page that holds all of them and its own
// "Save". No tag name or class is looked for, so a site we have never seen is found the same way.
//   const shot = F.entryForm.snapshot();            // before pressing "Add"
//   const form = F.entryForm.since(shot, isSave);   // after: the form's element, or null
((F) => {
  const BOXES = 'input, textarea, select';
  const CLICKABLE = 'button, [role="button"]';

  const boxesNow = () => [...document.querySelectorAll(BOXES)]
    .filter((el) => el.type !== 'hidden' && !el.closest(F.OUR_PANELS));

  // A box counts once you could see it (a form a page keeps hidden until "Add" is not "already there").
  const shown = (el) => el.type === 'checkbox' || F.visible(el);

  const holdsSave = (part, isSave) => [...part.querySelectorAll(CLICKABLE)].some((b) => isSave(b) && F.visible(b));

  F.entryForm = {
    snapshot: () => new Set(boxesNow().filter(shown)),

    // True while the form still shows a box that was not on the page before "Add" was pressed.
    hasNewBox: (form, shot) => boxesNow().some((el) => form.contains(el) && !shot.has(el) && shown(el)),

    // The form is the nearest part of the page that holds every new box and a Save button. A part
    // that also holds a box that was already there is the page itself, not the form.
    since(shot, isSave) {
      const fresh = boxesNow().filter((el) => !shot.has(el) && shown(el));
      if (!fresh.length) return null;
      for (let part = fresh[0].parentElement; part && part !== document.body; part = part.parentElement) {
        if (boxesNow().some((el) => shot.has(el) && part.contains(el))) return null;
        if (fresh.every((el) => part.contains(el)) && holdsSave(part, isSave)) return part;
      }
      return null;
    },
  };
})(window.JcoFill);
