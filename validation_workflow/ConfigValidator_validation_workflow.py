"""Canonical wfa_run validation for the validation workflow."""

from __future__ import annotations

from pathlib import Path
from typing import List

from rich.table import Table

from utils import show_error, show_success, show_warning
from validation_workflow.ConfigLoader_validation_workflow import ConfigLoader


class ConfigValidator:
    """Use the same admission and normalized runtime config as WFA execution."""

    def __init__(self, *, repo_root: Path | None = None) -> None:
        self.loader = ConfigLoader(repo_root=repo_root)

    def validate_config(self, config_file: str) -> bool:
        errors = self.get_validation_errors(config_file)
        if errors:
            self._display_validation_error(errors[0], Path(config_file).name)
            return False
        return True

    def validate_configs(self, config_files: List[str]) -> List[bool]:
        return [self.validate_config(config_file) for config_file in config_files]

    def get_validation_errors(self, config_file: str) -> List[str]:
        try:
            self.loader.load_required(config_file)
        except (OSError, ValueError) as exc:
            return [str(exc)]
        return []

    def _display_validation_error(self, message: str, context: str = "") -> None:
        del context
        show_error("WFANALYSER", message)

    def display_validation_summary(
        self, config_files: List[str], results: List[bool]
    ) -> None:
        success_count = sum(results)
        total_count = len(results)

        table = Table(title="WFA config validation summary")
        table.add_column("File", style="magenta")
        table.add_column("Status", style="cyan")
        table.add_column("Errors", style="red")

        for config_file, validation_result in zip(config_files, results):
            errors = (
                [] if validation_result else self.get_validation_errors(config_file)
            )
            error_text = "; ".join(errors[:3]) if errors else "-"
            if len(errors) > 3:
                error_text += f" ... ({len(errors)} total)"
            table.add_row(
                Path(config_file).name,
                "PASS" if validation_result else "FAIL",
                error_text,
            )

        from .utils.ConsoleUtils_utils_validation_workflow import get_console

        get_console().print(table)
        if success_count == total_count:
            show_success(
                "WFANALYSER", f"All {total_count} config files passed validation"
            )
        else:
            show_warning(
                "WFANALYSER",
                f"Validation complete: {success_count}/{total_count} passed",
            )
