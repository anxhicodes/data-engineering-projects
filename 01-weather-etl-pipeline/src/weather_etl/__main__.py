"""Module entrypoint supporting `python -m weather_etl`."""

from .cli import main

if __name__ == "__main__":
    raise SystemExit(main())
