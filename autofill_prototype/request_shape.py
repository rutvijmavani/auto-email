"""What each route of server.py needs in a request body, checked before anything uses it."""

LISTS_OF_OBJECTS = {"/fill": "questions", "/save": "answers"}   # the list every such request must carry
TEXT_FIELDS = ("company", "label", "text", "value", "root")
LIST_FIELDS = ("options", "candidates", "titles")
ITEM_TEXT_FIELDS = ("label", "value", "from", "method", "root")   # in each question or answer, when present
ITEM_FLAG_FIELDS = {"/fill": ("sign",), "/save": ("filled", "kept")}   # true or false when present


def _is_list_of_objects(value):
    return isinstance(value, list) and all(isinstance(x, dict) for x in value)


def unknown_problem(body):
    """What is wrong with a /unknown body (the containers unknowns.py reads into), or "" when it is usable."""
    if body.get("labels") is not None and not isinstance(body["labels"], list):
        return "'labels' must be a list"
    problems = body.get("problems")
    if problems is not None and not _is_list_of_objects(problems):
        return "'problems' must be a list of objects"
    for item in problems or []:
        evidence = item.get("evidence")
        if evidence is None:
            continue
        seen = evidence.get("seen") if isinstance(evidence, dict) else False
        if not isinstance(evidence, dict) or (seen is not None and not isinstance(seen, dict)):
            return "'evidence' must be an object with an object 'seen'"
        if isinstance(seen, dict) and seen.get("choices") is not None and not _is_list_of_objects(seen["choices"]):
            return "'choices' must be a list of objects"
    structure = body.get("structure")
    if structure is not None and not isinstance(structure, dict):
        return "'structure' must be an object"
    for field in ("boxes", "buttons"):
        if (structure or {}).get(field) is not None and not _is_list_of_objects(structure[field]):
            return "'%s' of 'structure' must be a list of objects" % field
    return ""


def problem(path, body):
    """A sentence saying what is wrong with the body, or "" when it is usable."""
    if not isinstance(body, dict):
        return "the request must be a JSON object"
    key = LISTS_OF_OBJECTS.get(path)
    if key:
        items = body.get(key)
        if not isinstance(items, list) or not all(isinstance(item, dict) for item in items):
            return "'%s' must be a list of objects" % key
        if path == "/fill" and any(not isinstance(item.get("id"), str) for item in items):
            return "every question needs an 'id' (text)"
        for item in items:
            for field in ITEM_TEXT_FIELDS:
                if item.get(field) is not None and not isinstance(item[field], str):
                    return "'%s' of every item in '%s' must be text" % (field, key)
            for field in ITEM_FLAG_FIELDS.get(path, ()):
                if item.get(field) is not None and not isinstance(item[field], bool):
                    return "'%s' of every item in '%s' must be true or false" % (field, key)
    if path == "/step" and body.get("click") is not None and not isinstance(body["click"], dict):
        return "'click' must be an object"
    if path == "/log" and body.get("level") is not None and not isinstance(body["level"], str):
        return "'level' must be text"
    if path == "/unknown":
        found = unknown_problem(body)
        if found:
            return found
    for field in TEXT_FIELDS:
        if body.get(field) is not None and not isinstance(body[field], str):
            return "'%s' must be text" % field
    for field in LIST_FIELDS:
        if body.get(field) is not None and not isinstance(body[field], list):
            return "'%s' must be a list" % field
        if any(not isinstance(x, str) for x in body.get(field) or []):
            return "every entry of '%s' must be text" % field
    return ""
