"""The doco command. Each area registers its own commands in its own module."""

import typer
from dotenv import load_dotenv
from typer._click.exceptions import UsageError

from pipelinedoco.entrypoints.cli import ai, data, platform

# Typer exits 2 on a mistyped option, but for `doco run` 2 means an incident.
UsageError.exit_code = 1

app = typer.Typer(no_args_is_help=True, add_completion=False, pretty_exceptions_enable=False)
data.register(app)
ai.register(app)
platform.register(app)


def main() -> None:
    load_dotenv()
    app()
