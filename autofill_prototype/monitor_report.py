"""What the admin is told about suspended wordings (design 4.3): one block per wording.

Used by night.py, which prints it, emails it and then asks the admin to decide.
"""
import monitor
import monitor_settings as settings


def entries(store):
    """One dict per suspended wording, with everything the email shows."""
    grouped = monitor.by_wording(store.storage.read_monitor())
    pairs = store.storage.read_pairs()
    out = []
    for key in sorted(store.suspended):
        wording = store.texts[key]
        rows = grouped.get(wording, [])
        counted = [r for r in rows if monitor.counted(r)]
        bad = [r for r in counted if monitor.disagrees(r)]
        matched = next((r["saved"] for r in pairs if r["new"].lower() == wording.lower() and r.get("picked") == "yes"), "")
        out.append({
            "wording": wording,
            "matched": matched,
            "users": len(counted),
            "disagree": len(bad),
            "changes": sum(r["changes"] for r in rows),
            "appearances": sum(r["appearances"] for r in rows),
            "examples": [(r["last_from"], r["last_to"], r["last_method"])
                         for r in bad if r["last_from"] or r["last_to"]][:settings.EXAMPLES],
        })
    return out


def text(found):
    """The plain-text table for the email and the screen."""
    lines = []
    for e in found:
        lines += ['Suspended: "%s"' % e["wording"],
                  '  Quora matched it to: %s' % ('"%s"' % e["matched"] if e["matched"] else "(no pair recorded)"),
                  "  Users who disagree: %d of %d  (changes %d of %d appearances)"
                  % (e["disagree"], e["users"], e["changes"], e["appearances"])]
        for was, now, method in e["examples"]:
            lines.append('  Example: "%s" -> "%s"%s' % (was, now or "(emptied)", " (picked by %s)" % method if method else ""))
        lines.append("")
    return "\n".join(lines)
