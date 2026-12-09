"""
mko_data_cleaner - main public interface
"""

import sys
from pathlib import Path
from typing import Annotated

import typer
from rich.console import Console

from mko_data_cleaner.core.app_service import build_app_paths, get_app_service
from mko_data_cleaner.core.init_service import init_project
from mko_data_cleaner.core.models import ReportResult
from mko_data_cleaner.core.utils import list_files_in_directory

# Jupyter / ipykernel replaces sys.stdout (and sys.stderr) with an OutStream-like
# object that does not implement reconfigure(). The previous unconditional call
# raised AttributeError at import time and broke `import mko_data_cleaner` inside
# any kernel - the project's primary "Jupyter pipeline step" entry point. Guard
# the call so it only reconfigures real terminal streams; kernels skip it
# (line buffering is irrelevant inside a kernel).
if hasattr(sys.stdout, "reconfigure"):
    try:
        sys.stdout.reconfigure(line_buffering=True, encoding="utf-8", errors="replace")
    except Exception:
        pass

console = Console()
app = typer.Typer(
    name="mko-data-cleaner",
    help="Tool for additional cleaning and preparation of Mediascope (TV / TV_REG) data arrays.",
    add_completion=True,
)


@app.command()
def init(
    force: bool = typer.Option(
        False, "--force", "-f", help="Overwrite existing files"
    ),
    settings_dir: Annotated[
        Path | None,
        typer.Option(
            exists=False,
            file_okay=False,
            dir_okay=True,
            help="User settings directory (default: system config dir)",
        ),
    ] = None,
):
    """Initialize user settings."""
    path = init_project(force=force, settings_dir=settings_dir)
    console.print(f"[green]Settings initialized:[/green] {path}")


@app.command()
def run(
    report: Annotated[
        Path,
        typer.Argument(exists=True, dir_okay=True, help="Path to the report directory"),
    ],
    verbose: bool = typer.Option(True, "--verbose", "-v"),
    settings_dir: Annotated[
        Path | None,
        typer.Option(
            exists=False,
            file_okay=False,
            dir_okay=True,
            help="User settings directory (default: system config dir)",
        ),
    ] = None,
    dict_path: Annotated[
        Path | None,
        typer.Option(
            exists=False,
            file_okay=True,
            dir_okay=False,
            help="Override the dictionary file path (default: "
            "<report_dir>/dict/merged_dictionary.csv). "
            "Relative paths resolve against the report directory.",
        ),
    ] = None,
    clear_export_folder: bool | None = typer.Option(
        None,
        "--clear-export-folder/--no-clear-export-folder",
        help="Delete existing export files matching the output pattern before processing.",
    ),
    force: bool | None = typer.Option(
        None,
        "--force/--no-force",
        help="Skip interactive confirmation prompts.",
    ),
    deduplicate: bool | None = typer.Option(
        None,
        "--deduplicate",
        help="Remove duplicate rows (identical across all columns) before cleaning.",
    ),
):
    """Run report processing."""
    if verbose:
        console.print(f"[blue]Running report:[/blue] {report.name}")

    # The service is created via the factory; SettingsNotInitializedError is
    # propagated when user settings are not initialized.
    service = get_app_service(
        settings_dir,
        dict_path=dict_path,
        clear_export_folder=clear_export_folder,
        force=force,
        deduplicate=deduplicate,
    )

    try:
        result = service.run_report(report)
        summary = (
            f"{result.rows_loaded:,} loaded -> {result.rows_exported:,} clean "
            f"({result.duration:.1f}s) -> {result.export_dir}"
        )
        if result.rows_removed_duplicates > 0:
            # OQ-A working assumption: surface the removal count so the user can
            # audit the de-duplication step. The active-but-zero-removed case is
            # intentionally silent: nothing was removed, so no audit trail is
            # needed and the summary stays identical to a non-dedup run.
            summary += f" | {result.rows_removed_duplicates:,} duplicate(s) removed"
        console.print(f"[green]Report complete:[/green] {summary}")

    except Exception as e:
        console.print(f"[red]Error:[/red] {e}")
        raise typer.Exit(1) from e


@app.command()
def list_settings(
    settings_dir: Annotated[
        Path | None,
        typer.Option(
            exists=False,
            file_okay=False,
            dir_okay=True,
            help="User settings directory (default: system config dir)",
        ),
    ] = None,
):
    """Show settings files in the user settings directory."""
    app_paths = build_app_paths(settings_dir)
    settings_path = app_paths.user_settings_dir

    if not settings_path.is_dir():
        console.print(
            f"[yellow]Settings directory not found:[/yellow] {settings_path}"
        )
        console.print("Run `mko-data-cleaner init` to create settings.")
        return

    files = list_files_in_directory(
        settings_path, extensions=("json5",), include_subfolders=False
    )
    if not files:
        console.print("[yellow]No settings files found[/yellow]")
        return
    for f in sorted(files):
        console.print(f"- {f.name}")


# Public API
def process_data(
    report_path: str | Path,
    settings_dir: Path | None = None,
    dict_path: Path | None = None,
    clear_export_folder: bool | None = None,
    force: bool | None = None,
    deduplicate: bool | None = None,
) -> ReportResult:
    """
    Run the data-cleaning report for the given directory.

    Synchronous entry point for non-CLI contexts (Jupyter / Airflow).
    ``report_path`` must reference an existing directory (the report folder).
    User settings are loaded lazily via the factory; if ``app_config.json5`` or
    ``log_config.json5`` are missing, :class:`SettingsNotInitializedError`
    (a subclass of ``FileNotFoundError``) is raised.

    ``dict_path`` optionally overrides the dictionary file used for cleaning.
    A relative path resolves against the report directory; an absolute path is
    used as-is. When ``None`` (the default) the config-driven
    ``<report_dir>/dict/merged_dictionary.csv`` is used.

    ``deduplicate`` optionally overrides the ``deduplicate`` setting from
    ``app_config.json5``. ``None`` (the default) uses the config value;
    ``True``/``False`` forces de-duplication on/off. De-duplication removes
    rows that are identical across all source columns before any cleaning rule
    is applied.

    Returns:
        :class:`~mko_data_cleaner.core.models.ReportResult` with output
        paths, timings, and row counts.
    """
    path = Path(report_path)
    if not path.is_dir():
        raise FileNotFoundError(f"Directory not found: {path}")
    return get_app_service(
        settings_dir,
        dict_path=dict_path,
        clear_export_folder=clear_export_folder,
        force=force,
        deduplicate=deduplicate,
    ).run_report(path)


def initialize_settings(force: bool = False, settings_dir: Path | None = None) -> Path:
    """Initialize user settings with default templates (Jupyter/Airflow entry point)."""
    return init_project(force=force, settings_dir=settings_dir)


if __name__ == "__main__":
    app()


__all__ = [
    "process_data",
    "initialize_settings",
    "init",
    "run",
    "list_settings",
    "app",
    "get_app_service",
]
