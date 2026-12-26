
"""
CivicSignal - Configuration Loader

Purpose:
Loads project configuration files from the config folder.

This utility keeps configuration loading in one place,
so other Python modules can reuse it.
"""

from pathlib import Path
import yaml


# Locate the CivicSignal project root.
PROJECT_ROOT = Path(__file__).resolve().parent.parent

# Locate the configuration folder.
CONFIG_DIR = PROJECT_ROOT / "config"


def load_config(file_name):
    """
    Load a YAML configuration file.

    Parameters:
        file_name: Name of the YAML file to load.

    Returns:
        Configuration values as a Python dictionary.
    """

    config_path = CONFIG_DIR / file_name

    if not config_path.exists():
        raise FileNotFoundError(
            f"Configuration file not found: {config_path}"
        )

    with open(config_path, "r", encoding="utf-8") as file:
        config = yaml.safe_load(file)

    if not isinstance(config, dict):
        raise ValueError(
            f"Invalid configuration structure: {file_name}"
        )

    return config
