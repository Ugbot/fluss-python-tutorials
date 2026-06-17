# Jupyter Lab image for the Fluss Python tutorial.
#
# Base: the Jupyter "scipy-notebook" stack pinned to Python 3.11, which already
# ships pandas + pyarrow + numpy. We add the Fluss driver (pyfluss) plus Polars,
# DuckDB and Faker on top. pyfluss publishes cp311 manylinux/aarch64 wheels, so
# this installs without a Rust toolchain.
FROM quay.io/jupyter/scipy-notebook:python-3.11

COPY requirements.txt /tmp/requirements.txt

RUN pip install --no-cache-dir -r /tmp/requirements.txt && \
    python -c "import fluss, polars, duckdb, faker; print('pyfluss + dataframe stack ready')"
