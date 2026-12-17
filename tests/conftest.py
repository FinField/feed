import sys
from pathlib import Path

# tools/ is a script directory, not a package
sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "tools"))
