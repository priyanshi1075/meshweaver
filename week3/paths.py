"""Lets Week 3 reuse the Week 2 and mid-project code (import this file first)."""
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
for folder in ("..\\week2", "..\\midproject"):
    path = os.path.normpath(os.path.join(HERE, folder.replace("\\", os.sep)))
    if path not in sys.path:
        sys.path.append(path)