# Docker / Podman stack

A self-contained Apache Fluss cluster plus a Jupyter Lab container with the
`pyfluss` driver and the pandas / Polars / DuckDB stack preinstalled.

## What gets started

| Service              | Image                            | Role                                              |
| -------------------- | -------------------------------- | ------------------------------------------------- |
| `zookeeper`          | `zookeeper:3.9.2`                | Cluster coordination / metadata                   |
| `coordinator-server` | `apache/fluss:0.9.1-incubating`  | Fluss CoordinatorServer (client port `9123`)      |
| `tablet-server`      | `apache/fluss:0.9.1-incubating`  | Fluss TabletServer (stores log + kv buckets)      |
| `jupyter`            | built from `jupyter/Dockerfile`  | Jupyter Lab + `pyfluss`, pandas, Polars, DuckDB   |

## Run it

```bash
cd docker
docker compose up -d --build      # podman: podman compose up -d --build
```

First build downloads the images and compiles the Jupyter layer (a minute or
two). When it settles, open:

```
http://localhost:8888
```

There is **no token / password** — the Lab opens straight away. Your tutorial
lives under `work/notebooks/01_getting_started_with_fluss.ipynb`, and the
runnable scripts under `work/examples/`.

Tear down (including the cluster's tmpfs data volume):

```bash
docker compose down -v
```

## Ports

| Host port | Service                       | Notes                                         |
| --------- | ----------------------------- | --------------------------------------------- |
| `8888`    | Jupyter Lab                   | The web UI you actually use                   |
| `9123`    | CoordinatorServer (client)    | Inspection only — see the listener note below |
| `9124`    | TabletServer (client)         | Inspection only — see the listener note below |

## Why the notebook connects to `coordinator-server:9123`, not `localhost`

Fluss `advertised.listeners` publishes a **single** address per listener to
every client that bootstraps against the cluster. The notebook runs *inside*
this compose network (in the `jupyter` container), so the servers advertise
their docker **service hostnames** (`coordinator-server`, `tablet-server`),
which the Jupyter container resolves over the shared network. That is why the
notebook's default `bootstrap.servers` is `coordinator-server:9123` (set via the
`FLUSS_BOOTSTRAP_SERVERS` environment variable on the `jupyter` service).

The `9123` / `9124` host port mappings exist for poking at the cluster from your
laptop, but a client running **directly on the host** would receive those
docker hostnames back from the bootstrap handshake and fail to resolve them. To
drive the cluster from the host instead of from Jupyter, change the two
`advertised.listeners` lines in `docker-compose.yml` to advertise `localhost`
(coordinator → `CLIENT://localhost:9123`, tablet → `CLIENT://localhost:9124`)
and connect to `localhost:9123`.

## Podman

Everything works under Podman too — substitute `podman compose` for
`docker compose`. The tmpfs volume and build context behave the same.
