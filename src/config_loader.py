import json
from pathlib import Path



def load_config(config_path):
    with Path(config_path).open(encoding="utf-8") as file:
        return json.load(file)

def load_environment_config(
    config_dir: Path,
    environment: str,
) -> dict:
    """Load configuration for a supported environment."""

    supported_environments = {"dev"}

    if environment not in supported_environments:
        raise ValueError(
            f"Unsupported environment: {environment!r}"
        )

    return load_config(
        config_dir / f"{environment}.json"
    )