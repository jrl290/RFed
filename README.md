# RFed node in Python (new version, stages 1 to 4)

The node of the RFed standard (`RFed-spec-next/RFed.md`), written in Python on
stock Reticulum (`RNS`) and LXMF. It imports both as they are published and
changes or copies nothing of either.

This is stages 1 to 4 of five:

- **Stage 1:** the node's address and announce (section 2), the link and its
  hello (section 3), channels (section 4).
- **Stage 2:** Distros (section 5) and the LXMF propagation node (section 8).
- **Stage 3:** wakes (section 6): a device's alias and its relays, when a node
  wakes a device, and the wake itself, straight to the device or through a
  push bridge.
- **Stage 4:** backup (section 7) and the VIP tier (section 10). A device's
  registration at a node is active or silent. For a silent one the node keeps
  everything and queues, pushes and wakes nothing; the hello that makes it
  active queues what arrived in the last `since` seconds. A VIP device has
  its own cost, queue and allowances.

All four come with the limits, lifetimes and settings of section 10. Node
peer sync with old-version nodes (sections 9 and 11) is the stage still to
come. Until it is built a node holds only what was handed to it, so a backup
node has other nodes' posts and Distro messages only then.
A push bridge (section 6.4) is another program and is not here: a node only
sends it packets. `REPORT.md` says what is built, what the later stages plug
into, and where the standard had to be read one way.

Our code here is MIT licensed (`LICENSE`). Reticulum and LXMF keep their own
licenses. The code was written with AI assistance.

## Reading the code

Each part of the standard is in one place, and each rule names its section.

| File | What it holds |
|---|---|
| `rfed/settings.py` | Section 10: the settings, the tiers, the fixed limits and lifetimes |
| `rfed/store.py` | What a node keeps (one SQLite file), and every statement that touches it |
| `rfed/node.py` | Section 2: the node, its address and its announce |
| `rfed/link.py` | Section 3: the link, the hello, requests, live delivery, pulling, forget me. Section 7: the active and the silent registration |
| `rfed/channels.py` | Section 4: subscribing, posting and its stamp, Channel Fanout, pulling |
| `rfed/distros.py` | Section 5: registering, the Distro's announce, catching a message and the Distro Fanout, pulling, Distro Sync |
| `rfed/wakes.py` | Section 6: the alias and the relays, when a node wakes a device, and the wake |
| `rfed/propagation.py` | Section 8: the LXMF propagation node, its two requests on the device's link, and what RFed does when LXMF takes in a message |
| `rfed/__main__.py` | The program: `python -m rfed` |

## Running a node

    python -m rfed --config FOLDER [--rnsconfig FOLDER] [-v] [-q]

`--config` is the node's own folder (default `~/.rfed-python`). The node keeps
four things in it: its settings (the file `config`), its identity
(`identity`), its store (`rfed.db`) and LXMF's own folder (`lxmf`), where LXMF
keeps its messages and its peers. `--rnsconfig` is Reticulum's config folder;
without it Reticulum uses its own. The log level is the one Reticulum's
config sets, moved up by `-v` and down by `-q`.

The settings file has the form of Reticulum's own config. Every setting may be
left out; these are the defaults:

    [node]
    name = rfed
    announce_interval_minutes = 360
    announce_at_start = yes
    backup = yes

    [storage]
    limit_mb = 2000

    [policy.default]
    stamp_cost = 16
    stamp_flexibility = 3
    deferred_queue_limit = 256
    deferred_pull_batch_limit = 25
    allow_subscription = yes
    allow_notify_registration = yes

    [policy.vip]
    stamp_cost = 8
    stamp_flexibility = 2
    deferred_queue_limit = 1024
    deferred_pull_batch_limit = 25
    allow_subscription = yes
    allow_notify_registration = yes

    [vip]
    subscribers =

`[vip] subscribers` lists the Device Addresses of the VIP devices, each 32 hex
digits, with commas between them. A setting left out of `[policy.vip]` has the
VIP tier's own default above, whatever `[policy.default]` says. With
`backup = no` the node announces that it takes no backup registrations and
refuses a silent hello.

LXMF's own settings stay LXMF's. They go in a section `[propagation]`, each
under the name LXMF's own daemon (`lxmd`) reads it by, and one that is left
out is left to LXMF:

    [propagation]
    propagation_message_max_accepted_size = 256     # kilobytes
    propagation_sync_max_accepted_size = 10240      # kilobytes
    propagation_stamp_cost_target = 16
    propagation_stamp_cost_flexibility = 3
    peering_cost = 18
    remote_peering_cost_max = 26
    autopeer = yes
    autopeer_maxdepth = 4
    max_peers = 20
    static_peers =
    from_static_only = no
    message_storage_limit = 500                     # megabytes

A name the standard does not have stops the node at its start, and so does a
value that cannot be read. The settings of node peer sync (`[storage]
channel_transfer_limit_mb` and `channel_sync_limit_mb`, `[peering]
static_peers` and `from_static_only`) are taken, and the node says at its
start that it does not act on them yet.

## The checks

`tests/` holds a scripted device on stock RNS and stock LXMF (`device.py`) and
the checks that drive the running program through every rule of sections 2
to 8 and section 10 (`run.py`). Each check names the section it proves. Four more
programs stand around the node as strangers would, with nothing of RFed's code
in them: a third Reticulum instance with a stock LXMF client (`outsider.py`),
a stock LXMF propagation node (`peer.py`), a stand-in for a push bridge that
speaks section 6.4 and sends nothing to Apple or Google (`bridge.py`), and the
stock RNS behaviour the node leans on, tried by itself (`stock.py`).

    python tests/run.py          # every check, about four minutes
    python tests/run.py --only main small
    python tests/stock.py        # the stock RNS behaviour the node leans on

All of them start Reticulum instances that reach only 127.0.0.1, and stop
every one of them when they end. In this workspace they are run on the M5,
never on the M1:

    rsync -a --delete --exclude runs/ --exclude __pycache__/ --exclude .git/ ./ 192.168.2.120:/Users/james/Offline/Reticulum/RFed-python/
    ssh 192.168.2.120 'cd /Users/james/Offline/Reticulum/RFed-python && ../.venv/bin/python tests/run.py'

Each run writes a folder under `tests/runs/` with the result (`result.json`),
each node's output and each node's stores.
