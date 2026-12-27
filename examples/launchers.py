"""Commands shared by the example orchestration and integration tests."""
import sys


def launcher(language, mode):
    commands = {
        "python": [sys.executable, "examples/python/launcher.py"],
        "java": ["java", "-cp", ".build/java", "Launcher"],
        "blood": [".build/grid-usage"],
    }
    return [*commands[language], mode]


PIPELINES = {"python": "checkout", "java": "thermal", "blood": "grid"}
