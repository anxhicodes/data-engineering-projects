"""Module execution entrypoint for `python -m warehouse_pipeline`."""

from .cli import main

if __name__ == "__main__":
    raise SystemExit(main())
