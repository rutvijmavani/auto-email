"""Where the trained Quora models live, and which training pairs each one has learned (design 6).

Three folders in the data folder (nothing else decides these paths):
  model             the LIVE model, the one server.py uses; it is replaced only when a candidate passes the check
  model.previous    the live model before it, for going back
  model.candidate   ONE slot: the model night.py keeps training. It is replaced by each run's result and moved
                    into "model" when it passes, so the slot is empty after a promotion.

A training pair's `learned` column says which model has learned it:
  ""                no model yet (the next night.py run trains it)
  "candidate"       the candidate has it (not live yet)
  "trained ..."     the stamp of the live model that went live with it (also written inside that model's folder)
Because every label stays in the pairs table, deleting a model never loses the answers; reset_training.py
puts the stamps back so the next run learns the pairs again.
"""
import os
import shutil
import uuid

import file_lock
import tables

LIVE = os.path.join(tables.DATA, "model")
PREVIOUS = LIVE + ".previous"
CANDIDATE = LIVE + ".candidate"
CANDIDATE_STAMP = "candidate"
STAMP_FILE = "stamp.txt"
RUN_FILE = "run.txt"   # inside the candidate: which night.py run saved it
PASSED_FILE = "passed.txt"   # inside the candidate: its run's check passed; a stop before promote() can resume
LOCK_FILE = os.path.join(tables.DATA, "training.lock")
PROMOTING = LIVE + ".promoting"   # holds the stamp while a promotion is under way, so a stop in the middle can finish
GOING_BACK = LIVE + ".going_back"   # the same for going back: holds the stamp of the live model being removed


def exclusive():
    """Held for a whole night.py run and for every reset: they never change the model folders at the same time."""
    return file_lock.exclusive(LOCK_FILE, "another night.py run or a reset is in progress; try again when it is done")


def has(folder):
    return os.path.isdir(folder)


def stamp_of_run(folder):
    try:
        with open(os.path.join(folder, RUN_FILE), encoding="utf-8") as f:
            return f.read().strip()
    except OSError:
        return ""


def mark_passed(run):
    """The candidate this run saved passed its check. False when another run saved over it."""
    if stamp_of_run(CANDIDATE) != run:
        return False
    with open(os.path.join(CANDIDATE, PASSED_FILE), "w", encoding="utf-8") as f:
        f.write(run)
    return True


def clear_passed():
    """The candidate's check no longer counts (it failed when it was checked again)."""
    try:
        os.remove(os.path.join(CANDIDATE, PASSED_FILE))
    except FileNotFoundError:
        pass


def passed(folder):
    return os.path.exists(os.path.join(folder, PASSED_FILE))


def stamp_of(folder):
    """The stamp a model folder was given when it went live ("" if it has none)."""
    try:
        with open(os.path.join(folder, STAMP_FILE), encoding="utf-8") as f:
            return f.read().strip()
    except OSError:
        return ""


def new_stamp():
    """One per promotion; the same text goes in stamp.txt and in the pairs, so going back clears only its own."""
    return "trained %s" % uuid.uuid4().hex[:12]


def remove(folder):
    """Deletes a model folder. One that is already gone is fine; one that cannot be deleted is an error."""
    try:
        shutil.rmtree(folder)
    except FileNotFoundError:
        pass


def restamp(old, new):
    """Every pair whose `learned` is `old` gets `new`. Returns how many pairs changed."""
    changed = [r for r in tables.read_pairs() if r.get("learned") == old]
    for r in changed:
        r["learned"] = new
    if changed:
        tables.save_pair_columns(changed, "learned")
    return len(changed)


def clear_all_stamps():
    """Every pair that any model has learned goes back to "not learned"."""
    changed = [r for r in tables.read_pairs() if r.get("learned")]
    for r in changed:
        r["learned"] = ""
    if changed:
        tables.save_pair_columns(changed, "learned")
    return len(changed)


def clear_live_stamps():
    """Every pair a live model learned goes back to "not learned"; the candidate's marks stay."""
    changed = [r for r in tables.read_pairs() if r.get("learned") and r["learned"] != CANDIDATE_STAMP]
    for r in changed:
        r["learned"] = ""
    if changed:
        tables.save_pair_columns(changed, "learned")
    return len(changed)


def _journal(path):
    """The stamp a journal holds, or None when there is no journal."""
    try:
        with open(path, encoding="utf-8") as f:
            return f.read().strip()
    except OSError:
        return None


def recover():
    """A promotion or a going back that was stopped half way is finished: the stamp is in the journal, so the
    folders and the pairs end up as if it had run through. A journal with nothing left to finish is just
    removed. Returns what was finished ("promotion", "going back") or "" when there was nothing."""
    finished = ""
    stamp = _journal(PROMOTING)
    if stamp is not None:
        if stamp and has(CANDIDATE) and stamp_of(CANDIDATE) == stamp:   # the candidate has not moved yet
            if has(LIVE):
                shutil.rmtree(PREVIOUS, ignore_errors=True)
                os.replace(LIVE, PREVIOUS)
            os.replace(CANDIDATE, LIVE)
        if stamp and stamp_of(LIVE) == stamp:
            restamp(CANDIDATE_STAMP, stamp)
        os.remove(PROMOTING)
        if stamp:   # an empty journal was written before anything moved: nothing was finished
            finished = "promotion"
    stamp = _journal(GOING_BACK)
    if stamp is not None:
        if stamp and has(PREVIOUS):   # the previous model has not moved back yet
            _finish_going_back(stamp)
        else:
            os.remove(GOING_BACK)
        if stamp:   # a stamp with no previous folder left: the going back had already moved it
            finished = "going back"
    return finished


def recover_if_idle():
    """For a server that starts after a stop in the middle of a promotion: finishes it before the model loads.
    While a night run or a reset holds the lock, that run is the one changing the folders: nothing is done.
    Returns True when the folders were checked."""
    try:
        with exclusive():
            recover()
    except SystemExit:
        return False
    return True


def heal():
    """Stamps must match the folders: a pair a deleted model had learned is learned again next run."""
    recover()
    if not has(CANDIDATE):
        restamp(CANDIDATE_STAMP, "")
    if not has(LIVE):
        clear_live_stamps()


def save_candidate(model):
    """The candidate slot now holds `model`; whatever was there is gone. Returns this save's run id, which
    promote() asks for, so a run can only promote the candidate it saved itself."""
    tmp = CANDIDATE + ".new"
    shutil.rmtree(tmp, ignore_errors=True)
    model.save_pretrained(tmp)
    run = uuid.uuid4().hex
    with open(os.path.join(tmp, RUN_FILE), "w", encoding="utf-8") as f:
        f.write(run)
    remove(CANDIDATE)   # a folder that cannot be deleted is an error here, not a half-replaced candidate
    os.replace(tmp, CANDIDATE)
    return run


def promote(run=None):
    """The candidate becomes live, the old live becomes "previous", and the slot is empty.
    Its pairs get the new stamp. Returns the stamp, or None when `run` is given and the slot no longer holds
    that run's candidate (another night.py run saved over it)."""
    if run is not None and stamp_of_run(CANDIDATE) != run:
        return None
    stamp = new_stamp()
    with open(os.path.join(CANDIDATE, STAMP_FILE), "w", encoding="utf-8") as f:
        f.write(stamp)
    with open(PROMOTING, "w", encoding="utf-8") as f:   # before the first move: heal() can finish from here
        f.write(stamp)
    if has(LIVE):
        shutil.rmtree(PREVIOUS, ignore_errors=True)
        os.replace(LIVE, PREVIOUS)
    os.replace(CANDIDATE, LIVE)
    restamp(CANDIDATE_STAMP, stamp)
    os.remove(PROMOTING)
    return stamp


def drop_candidate():
    remove(CANDIDATE)   # the marks are cleared only once the folder is really gone
    return restamp(CANDIDATE_STAMP, "")


def go_back():
    """Live is deleted and "previous" is live again. The pairs only the deleted model had are not learned.
    Returns the number of pairs, or None when going back is not possible."""
    stamp = stamp_of(LIVE)
    if not has(PREVIOUS) or not stamp:
        return None
    with open(GOING_BACK, "w", encoding="utf-8") as f:   # before the first change: recover() can finish from here
        f.write(stamp)
    return _finish_going_back(stamp)


def _finish_going_back(stamp):
    """Every step can be repeated, so a stop anywhere is finished by running it again."""
    drop_candidate()
    count = restamp(stamp, "")
    remove(LIVE)
    os.replace(PREVIOUS, LIVE)
    os.remove(GOING_BACK)
    return count


def start_over():
    """All models are deleted: the next run trains every labelled pair from the downloaded model."""
    for folder in (CANDIDATE, PREVIOUS, LIVE):
        remove(folder)
    for journal in (PROMOTING, GOING_BACK):
        if os.path.exists(journal):
            os.remove(journal)
    return clear_all_stamps()
