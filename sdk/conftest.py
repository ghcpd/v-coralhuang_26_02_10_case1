import os
import pytest


def pytest_ignore_collect(collection_path, config):
    # Ignore cookiecutter template directories and tests within them
    if "cookiecutter" in str(collection_path):
        return True
    return False
