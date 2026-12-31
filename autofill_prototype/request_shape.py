"""What each route of server.py needs in a request body, checked before anything uses it."""

LISTS_OF_OBJECTS = {"/fill": "questions", "/save": "answers"}   # the list every such request must carry
TEXT_FIELDS = ("company", "label", "text", "value")
LIST_FIELDS = ("options", "candidates", "titles")
ITEM_TEXT_FIELDS = ("label", "value", "from", "method", "root")   # in each question or answer, when present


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
    if path == "/step" and body.get("click") is not None and not isinstance(body["click"], dict):
        return "'click' must be an object"
    if path == "/log" and body.get("level") is not None and not isinstance(body["level"], str):
        return "'level' must be text"
    for field in TEXT_FIELDS:
        if body.get(field) is not None and not isinstance(body[field], str):
            return "'%s' must be text" % field
    for field in LIST_FIELDS:
        if body.get(field) is not None and not isinstance(body[field], list):
            return "'%s' must be a list" % field
        if any(not isinstance(x, str) for x in body.get(field) or []):
            return "every entry of '%s' must be text" % field
    return ""
