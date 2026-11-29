# The RFed node in Python on the NAS

It runs beside today's node, the container `rfed`, which none of this touches. The
commands are run on the NAS as root, with Docker at `/usr/local/bin/docker`. The image
`ghcr.io/jrl290/rfed-python` is built and pushed by
the RFed repository's `.github/workflows/build-rfed-python.yml` on a push to `main` that
changes the node, or when the workflow is run by hand on GitHub (Actions, Run workflow);
until then there is nothing to pull.

## 1. The data folder

    mkdir -p /volume1/docker/rfed-python/data/reticulum

Copy in the two files of `python/deploy/nas/`, from a checkout of the RFed repository
(here in `$CHECKOUT`):

    cp "$CHECKOUT/python/deploy/nas/config" /volume1/docker/rfed-python/data/config
    cp "$CHECKOUT/python/deploy/nas/reticulum/config" /volume1/docker/rfed-python/data/reticulum/config

- `config`, the node's settings: the name `rfed`; a channel post asks a stamp of 8 with
  a flexibility of 3, as today's node asks; today's node listed by its old address
  `rfed.node`, `8772cfeaee0489ba496c4b229e849472`, for the rounds of RFed.md section
  11.2; and under `[propagation]` today's node's `lxmf.propagation` address,
  `0f75ac15961b7d2b1577a57bdb1fda3c`, as LXMF's static peer. Each node holds LXMF's most
  peers, 20, from the public network, so without it the two never pair, and a message for
  a moved device stays at today's node (found 2026-11-29). LXMF still asks its cost of 16
  and takes a stamp worth 8 or more. Backup registrations are taken (the default).
- `reticulum/config`, Reticulum's: one interface, `Gateway LAN`, a TCP connection to
  192.168.2.1 port 4243, as today's node has. Transport off, no shared instance, no
  AutoInterface.

Without `reticulum/config` the node stops at its start and says why, in
`rfed.log` and in `docker logs rfed-python`: Reticulum would otherwise write its default
config, which has an AutoInterface. At its first start the node makes its identity
(`identity`), its store (`rfed.db`), LXMF's folder (`lxmf`) and Reticulum's storage
(`reticulum/storage`) in the data folder.

## 2. Pull and run

    /usr/local/bin/docker pull ghcr.io/jrl290/rfed-python:latest
    /usr/local/bin/docker run -d --name rfed-python --restart unless-stopped --network bridge \
        -v /volume1/docker/rfed-python/data:/data ghcr.io/jrl290/rfed-python:latest

## 3. Its identity and address

The node writes `status.json` in the data folder at each start. This prints its
identity, its `rfed.link` address and its build:

    /usr/local/bin/docker exec rfed-python python -c 'import json; s = json.load(open("/data/status.json")); print("identity", s["identity"]); print("rfed.link", s["destinations"]["rfed.link"]); print(s["build"])'

## 4. The log

The node's log and Reticulum's are in `/volume1/docker/rfed-python/data/rfed.log`,
moved to `rfed.log.1` past 5 MB. Docker's own log holds only what could not go to
that file, such as the reason for a stop at the start.

    tail -n 40 /volume1/docker/rfed-python/data/rfed.log

At Reticulum's default log level the start writes `RFed node <…> is up` and
`Wrote /data/status.json: rfed-python=…`. A line `Initial connection for
TCPInterface[Gateway LAN/192.168.2.1:4243] could not be established` says the gateway
was not reached. Once the gateway is reached and today's node announces, the node
writes `Listed peer <8772cfeaee0489ba496c4b229e849472> is an old-version node`.
At its start it also writes `Activating static peering with
<0f75ac15961b7d2b1577a57bdb1fda3c>`. It must not write `Could not recall identity for
LXMF propagation peer <0f75ac15961b7d2b1577a57bdb1fda3c>`: stock LXMF 1.1.1 never syncs a
static peer whose identity it could not recall when it started. If it does, start it once
more after today's node has announced; it then knows the identity.

Today's node lists this node's `lxmf.propagation` address the same way, in its own
settings (`[peering] propagation_peers`, as `rust/rfed-nas.config` has it).

## 5. Rollback

    /usr/local/bin/docker stop rfed-python
    /usr/local/bin/docker rm rfed-python

Today's node is untouched by all of the above, and the data folder stays as it is.
