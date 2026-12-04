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

# install git hooks
uvx pre-commit install

# run all lints manually
uvx pre-commit run --all-files

# run tests
uv run pytest
```

# Releases

The library is released to both GitHub Releases (https://github.com/valohai/hai)
and PyPI (https://pypi.org/project/hai/) simultaneously.
