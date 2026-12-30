"""What each route of server.py needs in a request body, checked before anything uses it."""

LISTS_OF_OBJECTS = {"/fill": "questions", "/save": "answers"}   # the list every such request must carry
TEXT_FIELDS = ("company", "label", "text", "value")
LIST_FIELDS = ("options", "candidates", "titles")


def problem(path, body):
    """A sentence saying what is wrong with the body, or "" when it is usable."""
    if not isinstance(body, dict):
        return "the request must be a JSON object"
    key = LISTS_OF_OBJECTS.get(path)
    if key:
        items = body.get(key)
        if not isinstance(items, list) or not all(isinstance(item, dict) for item in items):
            return "'%s' must be a list of objects" % key
        if path == "/fill" and any("id" not in item for item in items):
            return "every question needs an 'id'"
    for field in TEXT_FIELDS:
        if body.get(field) is not None and not isinstance(body[field], str):
            return "'%s' must be text" % field
    for field in LIST_FIELDS:
        if body.get(field) is not None and not isinstance(body[field], list):
            return "'%s' must be a list" % field
    return ""
