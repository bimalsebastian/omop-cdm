#!/usr/bin/env python3
"""Regenerate the 0-README notebook from README.md (one markdown cell per ### section)."""
import re
from pathlib import Path

REPO = Path(__file__).resolve().parent.parent
HEADER = ("You may find this series of notebooks at https://github.com/databricks-industry-solutions/omop-cdm. "
          "For more information about this solution accelerator, visit "
          "https://www.databricks.com/blog/2021/07/19/unlocking-the-power-of-health-data-with-a-modern-data-lakehouse.html.")


def md_cell(text: str) -> str:
    lines = text.strip("\n").split("\n")
    return "# MAGIC %md\n" + "\n".join(("# MAGIC " + l) if l else "# MAGIC" for l in lines)


readme = (REPO / "README.md").read_text(encoding="utf-8")
sections = re.split(r"\n(?=### )", readme)
cells = [md_cell(HEADER)] + [md_cell(s) for s in sections if s.strip()]
out = "# Databricks notebook source\n" + "\n\n# COMMAND ----------\n\n".join(cells) + "\n"
(REPO / "0-README.py").write_text(out, encoding="utf-8")
print(f"0-README.py: {len(cells)} cells from README.md")
