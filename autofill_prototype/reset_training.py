"""Put the training back. Stop server.py first, then restart it. Your answers (the labels) are never touched.

  candidate   delete the candidate model; its pairs are learned again next run
  previous    go back to the model before the live one; the pairs only the live model had are learned again
  all         delete every trained model; next run trains every labelled pair from the downloaded model

Run:  <venv python> autofill_prototype/reset_training.py candidate|previous|all
"""
import argparse
import sys

import model_store


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("what", choices=["candidate", "previous", "all"])
    what = parser.parse_args(argv).what
    with model_store.exclusive():   # not while night.py is training
        return reset(what)


def reset(what):
    finished = model_store.recover()   # a stopped promotion or going back is finished first, so the folders are settled
    if finished:
        print("a stopped %s was finished first" % finished)
    if what == "candidate":
        if finished == "promotion":
            print("the candidate had been promoted, so it is the live model now; use 'previous' to go back from it")
        print("candidate deleted; %d pair(s) will be learned again" % model_store.drop_candidate())
    elif what == "previous":
        if finished == "going back":
            print("the previous model is live again (the stopped going back was finished above)")
            return 0
        count = model_store.go_back()
        if count is None:
            print("Cannot go back: there is no previous model, or the live model has no stamp "
                  "(it was trained before stamps existed). Use 'all' instead.")
            return 1
        print("the previous model is live again; %d pair(s) will be learned again" % count)
    else:
        print("all trained models deleted; %d pair(s) will be learned again" % model_store.start_over())
    return 0


if __name__ == "__main__":
    sys.exit(main())
