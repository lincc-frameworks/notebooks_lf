# How the blue/green setup works

This is the overview of how `data.lsdb.io` and `lsdb.io` are served from the
VM and how a new version goes live without downtime. For installation,
publishing catalogs and day-to-day commands, see [DEPLOY.md](DEPLOY.md).

## The containers

Four containers run on the VM. Only one of the two app containers is live
at a time; the other slot is empty, or holds the previous version while it
finishes its downloads.

```mermaid
flowchart TB
    user([Browser or LSDB client])

    subgraph vm["VM: lsdb.astro.washington.edu"]
        proxy["VM reverse proxy<br/>HTTPS :443, certificates<br/>(run by IT, not this repo)"]

        subgraph containers["Containers (podman)"]
            router["lsdb-router<br/>Apache reverse proxy<br/>127.0.0.1:8080"]
            state[("router-state volume<br/>backend.conf:<br/>which colour is live")]
            blue["lsdb-app-blue<br/>Apache + both websites<br/>127.0.0.1:8081"]
            green["lsdb-app-green<br/>Apache + both websites<br/>127.0.0.1:8082"]
            monitor["lsdb-service-vm<br/>VM metrics :9110"]
        end

        nfs[("/service/hats-catalogs<br/>catalog storage (NFS, read-only)")]
        timer["lsdb-deploy.timer<br/>runs deploy.sh --if-changed<br/>every minute"]
    end

    github[("GitHub<br/>production branches of<br/>data.lsdb.io and lsdb.io")]
    gadget([Gadget monitor])

    user -->|https| proxy
    proxy -->|"http, Host header kept"| router
    router -->|live| blue
    router -.->|idle or draining| green
    router --- state
    blue -->|"/hats/ and /unstable/"| nfs
    green --> nfs
    timer -->|"which commits?"| github
    timer -->|"build, start, switch"| containers
    gadget -->|:9110/metrics| monitor
```

| Piece | What it does |
|---|---|
| VM reverse proxy | Terminates HTTPS for `data.lsdb.io`, `lsdb.io` and the VM's own names, and passes every request to port 8080 with the original `Host` header. Maintained by IT. |
| `lsdb-router` | A small Apache that forwards everything to whichever app container is live. It holds no content. The choice of colour is one file, `backend.conf`, kept in a volume so it survives restarts. |
| `lsdb-app-blue`, `lsdb-app-green` | The same image built twice. Each holds both websites, built from a specific commit of each site's `production` branch, and serves the catalogs from the mounted storage. Apache picks the site by `Host` header. |
| `lsdb-service-vm` | Reports the VM's CPU, memory and disk to the DiRAC gadget monitor. Unrelated to deploys. |
| `lsdb-deploy.timer` | A systemd timer on the VM, not a container. Every minute it runs `deploy.sh --if-changed`. |

"Blue" and "green" are just two fixed slots with their own names and ports.
Neither is special; they take turns being live.

## The path of a request

1. A client asks for `https://data.lsdb.io/hats/dp1/...`.
2. The VM's proxy decrypts it and forwards it to `127.0.0.1:8080`, keeping
   `Host: data.lsdb.io`.
3. The router looks up the live colour in `backend.conf` and forwards the
   request to that container by name over the container network.
4. The app container's Apache matches the `Host` header to a site. For
   `data.lsdb.io`, `/hats/` and `/unstable/` map to directories in the
   catalog storage; everything else is the website built into the image.
   For `lsdb.io` it serves the landing page.

The websites are inside the image, so a new website version means a new
container. The catalogs are not: they are read live from the storage, so
publishing a catalog needs no deploy.

## How a new version goes live

A site maintainer publishes a GitHub release. A workflow in the site's
repository moves its `production` branch to that release. Nothing else is
done by hand.

```mermaid
sequenceDiagram
    participant T as Timer (every minute)
    participant G as GitHub
    participant N as New colour (idle slot)
    participant R as Router
    participant O as Old colour (live)

    T->>G: Which commits are the production branches at?
    Note over T: Same as the live container,<br/>and the sites answer: stop here, silently
    T->>N: Build image from exactly those commits, start it
    Note over O: keeps serving all traffic
    T->>N: Check on its own port: both sites, right commits, /hats/ lists
    T->>R: Rewrite backend.conf, graceful reload
    Note over R: requests in progress finish on the old colour,<br/>new requests go to the new colour
    T->>R: Check again through the router (switch back if it fails)
    T->>O: Graceful stop: finish current downloads, then exit
    Note over O: removed when done, or after one hour
```

Step by step, `deploy.sh`:

1. **Asks GitHub** which commit each site's `production` branch points at.
   Under the timer (`--if-changed`) it stops here when the live container was
   built from those commits and the sites are answering.
2. **Builds** an image from exactly those commits and **starts** it in the
   idle slot. The live container is untouched and keeps serving.
3. **Checks** the new container directly on its own port: both sites answer,
   they report the expected commits, and `/hats/` lists the catalogs.
4. **Switches** the router: rewrites `backend.conf` and reloads Apache
   gracefully. Each router worker finishes the request it is on, so nothing
   in flight is dropped.
5. **Checks again** through the router, and switches back to the old colour
   if the sites do not answer.
6. **Drains** the old container: it stops taking new requests, finishes the
   downloads it already has, and is removed when they are done or after an
   hour (`DRAIN_SECONDS`).

A typical deploy takes about a minute, nearly all of it the image build.

## What keeps it safe

- **A bad version never goes live.** The new container must pass its checks
  before the router is touched. If the build or the checks fail, the new
  container is removed and the old one carries on.
- **Long downloads survive a deploy.** The old container is not killed; it
  is given up to an hour to finish what it was sending.
- **One deploy at a time.** A lock stops the timer and a person from
  deploying at once.
- **The state is one file.** Which colour is live is recorded only in the
  router's `backend.conf`. `./deploy.sh --status` reads it.

Two limits follow from having only two slots:

- **A second deploy within the hour takes the draining container's slot.**
  It is removed at once and any download it was still sending is cut off.
- **Changing the router itself costs a few seconds.** `./deploy.sh --router`
  rebuilds and restarts it; this is only needed after editing `router/`.

## After a reboot

- `podman-restart.service` starts the containers again as they were, once
  the catalog storage is mounted. The router still points at the same
  colour.
- The timer starts two minutes after boot. Besides looking for new
  versions, every run checks that the router and the live container are up
  and that both sites and `/hats/` answer. If not, it deploys afresh.

So the sites return on their own, and a container that fails to come back,
or comes back broken, is replaced within a few minutes.

## Where to look

| To see | Run on the VM |
|---|---|
| Which colour and commits are live | `./deploy.sh --status` |
| The containers | `podman ps -a` |
| What the timer has deployed | `journalctl -u lsdb-deploy` |
| When the timer last ran and runs next | `systemctl list-timers lsdb-deploy.timer` |
| Deploy now, by hand | `./deploy.sh` |

The timer logs only when it deploys or fails. Silence means the sites are
up to date and answering.
