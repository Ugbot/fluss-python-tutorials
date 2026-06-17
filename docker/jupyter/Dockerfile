# Jupyter Lab image for the Fluss Python tutorial.
#
# Base: the lean Jupyter "minimal-notebook" stack pinned to Python 3.11. We add
# the Fluss driver (pyfluss) plus the dataframe stack on top; pandas + pyarrow
# arrive as pyfluss dependencies (pinned explicitly in requirements.txt). pyfluss
# publishes cp311 manylinux/aarch64 wheels, so this installs without a Rust
# toolchain.
FROM quay.io/jupyter/minimal-notebook:python-3.11

COPY requirements.txt /tmp/requirements.txt

RUN pip install --no-cache-dir -r /tmp/requirements.txt && \
    python -c "import fluss, polars, duckdb, faker; print('pyfluss + dataframe stack ready')"
