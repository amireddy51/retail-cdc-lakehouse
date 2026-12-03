import json
from pathlib import Path


def load_config(config_path):
    with Path(config_path).open(encoding="utf-8") as file:
        return json.load(file)