# Contributing to Firedantic Extras

Thank you for your interest in contributing! Bug reports, documentation improvements,
and pull requests are welcome.

## Before you start

For larger features or API changes, please open an issue first to discuss the design
and make sure it fits the scope of the library.

## Development setup

```bash
git clone https://github.com/altissimo-hq/firedantic-extras.git
cd firedantic-extras
poetry install --with dev --all-extras
poetry run pre-commit install
```

### Sync and async code (`unasync.py`)

Edit only the async sources and shared I/O-free modules:

- Hand-written: `src/firedantic_extras/_async/`, `src/firedantic_extras/common/`,
  and `tests/tests_async/`
- Generated (do not edit directly): `src/firedantic_extras/_sync/` and
  `tests/tests_sync/`

Regenerate the sync code with:

```bash
poetry run python unasync.py
```

The pre-commit hook also runs `unasync.py` automatically and CI fails if the generated
files are out of sync.

## Checks to run before opening a PR

```bash
poetry run pytest
poetry run mypy src
poetry run pre-commit run --all-files
```

If your changes touch Firestore I/O, run the integration tests against the Firestore
emulator as well:

```bash
./scripts/start_emulator.sh
FIRESTORE_EMULATOR_HOST=127.0.0.1:8686 poetry run pytest -m integration -v
```

## Pull requests

- Target the `main` branch.
- Keep PRs focused and include tests for new behavior or bug fixes.
- Explain what changed and why in the PR description.
