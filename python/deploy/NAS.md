# The RFed nodes on the NAS

Three RFed nodes run on the NAS, each in its own Docker container with its own data
folder:

- `rfed`, the old-version node (RFed.md section 11), built from `rust/`. The apps from
  before the version-3 protocol use it.
- `rfed-python`, a node of this standard that announces itself with a network stamp, and
  again without one 30 seconds later. Reticulum 1.6.2 and later drop an announce without a
  stamp, and apps on Reticulum 1.5 can't read one that has it.
- `rfed-new`, a node of this standard that announces itself with a stamp only, for devices
  on Reticulum 1.6.2 and later. It answers a path request with a stamped announce, which
  `rfed-python` does not.

`rfed-python` lists the other two as its peers, and each of them lists `rfed-python`, so
a message for a device reaches it whichever node the device uses. Each container is on
Docker's bridge network with no published port and the restart rule `unless-stopped`, and
connects only out, to the gateway at 192.168.2.1 port 4243.

The commands below run on the NAS as root, with Docker at `/usr/local/bin/docker`. The
images are built on a push to `main` that changes them: `ghcr.io/jrl290/rfed` by
`.github/workflows/build-rfed.yml`, and `ghcr.io/jrl290/rfed-python`, which both Python
nodes run, by `.github/workflows/build-rfed-python.yml`. Each image is tagged with the
full hash of the commit it was built from. A container runs its image by that tag, not
`latest`, so its image name says what it runs. Below, `$C` is that hash.

## Settings

Each Python node's data folder holds its settings, `config`, and Reticulum's,
`reticulum/config`. From a checkout of this repository (here in `$CHECKOUT`):

    mkdir -p /volume1/docker/rfed-python/data/reticulum /volume1/docker/rfed-new/data/reticulum
    cp "$CHECKOUT/python/deploy/nas/config" /volume1/docker/rfed-python/data/config
    cp "$CHECKOUT/python/deploy/nas/config-new" /volume1/docker/rfed-new/data/config
    cp "$CHECKOUT/python/deploy/nas/reticulum/config" /volume1/docker/rfed-python/data/reticulum/config
    cp "$CHECKOUT/python/deploy/nas/reticulum/config" /volume1/docker/rfed-new/data/reticulum/config

- `reticulum/config` has one interface, `Gateway LAN`, a TCP connection to 192.168.2.1
  port 4243. Transport is off, and there is no shared instance and no AutoInterface: each
  node runs a Reticulum instance of its own (README.md, "Running a node").
- Both nodes ask a channel post's stamp at a cost of 8 with a flexibility of 3, as the
  old-version node does.
- Both set LXMF's `peering_cost` to 18, the old-version node's own, and run with
  `--old-peering-keys`, so that the peering keys they make are of the form the
  old-version node checks (README.md, "Running a node").
- LXMF takes at most 20 peers from announces, and `rfed` and `rfed-python` hold 20 each,
  so the peerings among the three are set as static peers. `rfed-python` lists `rfed` by
  its `rfed.node` and `lxmf.propagation` addresses, and `rfed-new` by its `rfed.link` and
  `lxmf.propagation` addresses. `rfed-new` lists `rfed-python` the same way, and `rfed`
  lists `rfed-python` in `rust/rfed-nas.config`.

Without `reticulum/config` a node stops at its start and says why, in its `rfed.log` and
in `docker logs`: Reticulum would otherwise write its default config, which has an
AutoInterface.

## Running the two Python nodes

    /usr/local/bin/docker pull ghcr.io/jrl290/rfed-python:$C
    /usr/local/bin/docker run -d --name rfed-python --restart unless-stopped --network bridge \
        -v /volume1/docker/rfed-python/data:/data ghcr.io/jrl290/rfed-python:$C \
        --unstamped-too --old-peering-keys
    /usr/local/bin/docker run -d --name rfed-new --restart unless-stopped --network bridge \
        -v /volume1/docker/rfed-new/data:/data ghcr.io/jrl290/rfed-python:$C --old-peering-keys

To move a node to a new image, stop it with `-t 60`, which gives it a minute to close its
links and save LXMF's files, rename it, and run the new image with the same options:

    /usr/local/bin/docker stop -t 60 rfed-python
    /usr/local/bin/docker rename rfed-python rfed-python-<old commit>

Before a node first runs a new Reticulum version, copy its data folder while it is
stopped. At its first start Reticulum 1.6.2 moves the identities it knows into a database
of its own and renames the file they were in, and LXMF 1.3.2 writes its stored messages'
stamp values in a form LXMF 1.1 can't read. An older version started on that folder would
know no other node, and its LXMF would drop every peer whose identity it can't recall.

### The first start of a node that stamps its announces

Reticulum 1.6.2 makes a stamp worth 25 for each address the node announces before that
announce leaves. On the NAS the first start of `rfed-new` took about 17 minutes to make
its three stamps, on about 3.5 of the NAS's 4 processor threads, and its connection to the
gateway dropped four times meanwhile. Reticulum keeps the stamps, one file per address in
`reticulum/storage/stamps/`, so a later start announces at once. A stop while a stamp is
being made waits the full minute of `-t 60`, and then Docker kills the node.

With `--unstamped-too` the node announces itself without a stamp at once, and makes its two
stamps while it serves.

Reticulum makes every stamp on one thread, those of the node's own path requests too. Until
the announce stamps are done, the node can't look up a push bridge it has no path to, and the
wakes for it are not delivered. Eight wakes failed that way on the NAS within 14 minutes.

The stamps can be made beforehand on a faster computer, from the node's public key and the
name of each address: `generate_stamp` and `store_destination_stamp` in `RNS/Stamps.py` write
one file per address. Copy the files into `reticulum/storage/stamps/` while the node is
stopped. A MacBook Air with an M5 took 23 s and 78 s for the main node's two.

### Static peers and restarts

LXMF never syncs with a static peer whose identity Reticulum didn't know when LXMF
started. It logs `Could not recall identity for LXMF propagation peer <…>` at the start.
A restart once the peer's announce has arrived ends it, since the identity is then known.
So a node listed as another's static peer is listed once its announces have left, and the
node that lists it is restarted after it has heard them.

## Addresses

| Container | `rfed.link` | `lxmf.propagation` |
|---|---|---|
| `rfed` | none (its `rfed.node` is `8772cfeaee0489ba496c4b229e849472`) | `0f75ac15961b7d2b1577a57bdb1fda3c` |
| `rfed-python` | `e3d936c4f00edadcff4e7c6a7eb5c82c` | `5eccac3c443d98390f76ae830d071e47` |
| `rfed-new` | `cd49c888f668866c897147c7343b301b` | `47bcf4e7502732af61259211b63c75f9` |

A stock LXMF client on Reticulum 1.6.2 or later takes `rfed-new`'s `lxmf.propagation`
address as its propagation node.

Each Python node writes `status.json` in its data folder at each start. This prints the
identity, the two addresses and the build of one of them:

    /usr/local/bin/docker exec rfed-new python -c 'import json; s = json.load(open("/data/status.json")); print("identity", s["identity"]); print("rfed.link", s["destinations"]["rfed.link"]); print("lxmf.propagation", s["destinations"]["lxmf.propagation"]); print(s["build"])'

## Logs

Each node's log is `rfed.log` in its data folder, in UTC, moved to `rfed.log.1` past 5 MB.
Docker's own log holds only what could not go to that file, such as the reason for a stop
at the start. A Python node's start writes `Network stamps: …` and `LXMF's peering keys:
…`, which say what its options did, then `LXMF propagation node <…> is on` and
`RFed node <…> is up`. A line `Initial connection for TCPInterface[Gateway
LAN/192.168.2.1:4243] could not be established` says the gateway was not reached.

## Going back

A container moved to a new image is kept under another name, stopped. To go back to it:

    /usr/local/bin/docker stop -t 60 rfed-python
    /usr/local/bin/docker rm rfed-python
    /usr/local/bin/docker rename rfed-python-<old commit> rfed-python
    /usr/local/bin/docker start rfed-python

After a move to a new Reticulum version, put the copy of the data folder back before that
start. `rfed-new` can be stopped and removed on its own. Its folder keeps its identity and
its stamps, so a later start has the same addresses and announces at once.
