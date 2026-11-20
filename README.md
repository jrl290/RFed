# RFed node in Python (new version, stage 1)

The node of the RFed standard (`RFed-spec-next/RFed.md`), written in Python on
stock Reticulum (`RNS`) and LXMF. It imports both as they are published and
changes or copies nothing of either.

This is stage 1 of five: the node's address and announce (section 2), the
link and its hello (section 3), channels (section 4), and the limits,
lifetimes and settings of section 10 that those use. `REPORT.md` says what is
built, what the later stages plug into, and where the standard had to be read
one way.

Our code here is MIT licensed (`LICENSE`). Reticulum and LXMF keep their own
licenses. The code was written with AI assistance.

## Reading the code

Each part of the standard is in one place, and each rule names its section.

| File | What it holds |
|---|---|
| `rfed/settings.py` | Section 10: the settings, the tiers, the fixed limits and lifetimes |
| `rfed/store.py` | What a node keeps (one SQLite file), and every statement that touches it |
| `rfed/node.py` | Section 2: the node, its address and its announce |
| `rfed/link.py` | Section 3: the link, the hello, requests, live delivery, pulling, forget me |
| `rfed/channels.py` | Section 4: subscribing, posting and its stamp, Channel Fanout, pulling |
| `rfed/__main__.py` | The program: `python -m rfed` |

## Running a node

    python -m rfed --config FOLDER [--rnsconfig FOLDER] [-v] [-q]

`--config` is the node's own folder (default `~/.rfed-python`). The node keeps
three things in it: its settings (the file `config`), its identity
(`identity`) and its store (`rfed.db`). `--rnsconfig` is Reticulum's config
folder; without it Reticulum uses its own. The log level is the one
Reticulum's config sets, moved up by `-v` and down by `-q`.

The settings file has the form of Reticulum's own config. Every setting may be
left out; these are the defaults:

    [node]
    name = rfed
    announce_interval_minutes = 360
    announce_at_start = yes

    [storage]
    limit_mb = 2000

    [policy.default]
    stamp_cost = 16
    stamp_flexibility = 3
    deferred_queue_limit = 256
    deferred_pull_batch_limit = 25
    allow_subscription = yes

A name the standard does not have stops the node at its start. The settings of
later stages (`backup`, the sync limits, the peers, the VIP tier,
`allow_notify_registration`) are taken, and the node says at its start that it
does not act on them yet.

## The checks

`tests/` holds a scripted device on stock RNS (`device.py`) and the checks
that drive the running program through every rule of sections 2, 3 and 4
(`run.py`). Each check names the section it proves.

    python tests/run.py          # every check, about 30 seconds
    python tests/run.py --only main small
    python tests/stock.py        # the stock RNS behaviour the node leans on

Both start Reticulum instances that reach only 127.0.0.1, and stop every one
of them when they end. In this workspace they are run on the M5, never on the
M1:

    rsync -a --delete --exclude runs/ --exclude __pycache__/ --exclude .git/ ./ 192.168.2.120:/Users/james/Offline/Reticulum/RFed-python/
    ssh 192.168.2.120 'cd /Users/james/Offline/Reticulum/RFed-python && ../.venv/bin/python tests/run.py'

Each run writes a folder under `tests/runs/` with the result (`result.json`),
each node's output and each node's store.
