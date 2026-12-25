"""Fallback entry point for Railway. Same EVA worker, never another bot."""
import runpy
from pathlib import Path
if __name__=="__main__":
    runpy.run_path(str(Path(__file__).with_name("EVA-treiding.py")),run_name="__main__")
