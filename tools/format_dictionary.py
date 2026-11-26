"""Rewrite source dictionaries / profiles in a stable, review-friendly layout: one column definition per line."""
import json
import sys
from collections import OrderedDict


def dump(obj, indent=0, inline_depth=None):
    pad = " " * indent
    if isinstance(obj, dict):
        if not obj:
            return "{}"
        items = []
        for k, v in obj.items():
            if k == "columns" and isinstance(v, dict):
                inner = ",\n".join(f"{pad}  {json.dumps(ck, ensure_ascii=False)}: {json.dumps(cv, ensure_ascii=False)}" for ck, cv in v.items())
                items.append(f"{pad} {json.dumps(k)}: {{\n{inner}\n{pad} }}")
            else:
                items.append(f"{pad} {json.dumps(k, ensure_ascii=False)}: {dump(v, indent + 1)}")
        return "{\n" + ",\n".join(items) + f"\n{pad}}}"
    if isinstance(obj, list) and all(not isinstance(x, (dict, list)) for x in obj):
        return json.dumps(obj, ensure_ascii=False)
    if isinstance(obj, list):
        return "[\n" + ",\n".join(f"{pad} {dump(x, indent + 1)}" for x in obj) + f"\n{pad}]"
    return json.dumps(obj, ensure_ascii=False)


for path in sys.argv[1:]:
    data = json.load(open(path, encoding="utf-8"), object_pairs_hook=OrderedDict)
    text = dump(data) + "\n"
    assert json.loads(text) == data
    open(path, "w", encoding="utf-8").write(text)
    print("formatted", path)
