# /// script
# requires-python = ">=3.11"
# dependencies = ["requests", "confluent-kafka>=2.6"]
# ///
"""Scheduled pipelines run on their own. Same as: studio_e2e.py --dev --only schedule"""
import subprocess, sys
from pathlib import Path
sys.exit(subprocess.call([sys.executable, str(Path(__file__).with_name("studio_e2e.py")), "--dev", "--only", "schedule"]))
