# hai — Utility Library for Python

`hai` is a collection of helpful Python snippets used at [Valohai](https://valohai.com/).

# Usage

```bash
pip install hai
# or, to pull in boto3 for `hai.boto3_multipart_upload`:
pip install hai[s3]

python
>>> import hai; print(hai.__version__)
```

# Development

The project is managed with [uv](https://docs.astral.sh/uv/).

```bash
# set up the virtualenv with the dev dependency group
uv sync

# install git hooks (ruff, ty, etc.)
uvx prek install

# run all lints manually
uvx prek run --all-files

# type check
uv run ty check

# run tests
uv run pytest
```

# Releases

Pushing a `v*` tag builds the package and publishes it to PyPI (https://pypi.org/project/hai/),
and creates a draft GitHub release (https://github.com/valohai/hai/releases) with the built
distributions attached; review and publish the draft by hand.
