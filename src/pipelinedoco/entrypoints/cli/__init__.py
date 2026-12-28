"""The doco command. Each area registers its own commands in its own module."""

import typer
from dotenv import load_dotenv

from pipelinedoco.entrypoints.cli import data

app = typer.Typer(no_args_is_help=True, add_completion=False, pretty_exceptions_enable=False)
data.register(app)


def main() -> None:
    load_dotenv()
    app()
