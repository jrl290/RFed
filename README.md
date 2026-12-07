# RFed

RFed is an extension of an LXMF propagation node for the
[Reticulum](https://reticulum.network) network. It adds channels, Distros (one LXMF address shared
by a user's devices), wakes and backup to what a propagation node does. It is used by the Retichat
apps.

This repository holds the standard, both nodes that speak it, and a device's client in Python.

| Folder | What it holds |
|---|---|
| [`spec/`](spec/) | [`RFed.md`](spec/RFed.md), the standard of the new-version node, and [`Channel.md`](spec/Channel.md), the rules clients keep between them for channels. `Link.md`, `Notify.md`, `LXMFProp.md` and `Group.md` are the record of the old-version node. |
| [`python/`](python/) | The new-version node and a device's client for it, in Python on Reticulum (`RNS`) and LXMF as they are published. It imports both, and changes and copies nothing of either. It is packaged as `rfed` for PyPI. See [`python/README.md`](python/README.md). |
| [`rust/`](rust/) | The old-version node (`rfed`) and the two push bridges (`apns-bridge`, `fcm-bridge`), on the Rust ports of Reticulum and LXMF. See [`rust/README.md`](rust/README.md). |

The Rust code builds against three sibling repositories: `Reticulum-rust`, `LXMF-rust` and
`app-links`. They sit in the folder that holds this repository, as `rust/scripts/bootstrap-sibling-deps.sh`
sets them up.

## Images

Each image has its own workflow in `.github/workflows/`, which runs on a push to `main` that changes
its part, or by hand:

| Workflow | Image | Built from |
|---|---|---|
| `build-rfed-python.yml` | `ghcr.io/<owner>/rfed-python` | `python/` |
| `build-rfed.yml` | `ghcr.io/<owner>/rfed` | `rust/rfed/` |
| `build-apns-bridge.yml` | `ghcr.io/<owner>/apns_bridge` | `rust/apns-bridge/` |
| `build-fcm-bridge.yml` | `ghcr.io/<owner>/fcm_bridge` | `rust/fcm-bridge/` |

`release-rfed.yml`, run by hand from a version tag, packages the old-version node (`rfed`) and
attaches it to that tag's release.

## The PyPI package

`python/` is also the package `rfed` (`python/pyproject.toml`): the node, run as `rfed`, and the
client, `rfed.client`. `publish-rfed-python.yml`, run by hand from a version tag, builds it, checks
that the wheel installs and that the node and the client import, and uploads it to PyPI by trusted
publishing, so no token is kept here. The tag is the package's version: `v1.0.1` is 1.0.1.

Thanks to Henri Bergius, who published the first `rfed` package on PyPI (0.1.0 to 0.2.0) and handed
the name over to this repository. Several of the client's names come from his package: `RFedClient`,
`derive_channel`, `generate_channel_stamp`, `publish_post` and `pull_all` among them.

## Licenses

- `python/` is under the MIT License ([`python/LICENSE`](python/LICENSE)). It imports Reticulum and
  LXMF, which keep their own license, the Reticulum License. Its image installs them from PyPI and
  carries the license texts of all it installs in `/licenses`
  ([`python/licenses/`](python/licenses/README.md)).
- `rust/` is under the MIT License ([`rust/LICENSE`](rust/LICENSE)), with one exception.
  `rust/rfed/src/lxmf_propagation.rs` carries over LXMF's propagation node and stays under the
  Reticulum License ([`rust/LICENSE-RETICULUM`](rust/LICENSE-RETICULUM)). Its section on licenses,
  in [`rust/README.md`](rust/README.md), says the rest.
- `spec/` is under the MIT License ([`spec/LICENSE`](spec/LICENSE)).

We follow the Reticulum License as written. Its conditions: the software may not be used in systems
that can purposefully harm people, or to build AI, machine-learning or language-model training
datasets. When Mark Qvist introduced the AI condition, he explained that it does not restrict which
tools a developer uses
([his reply of 17 April 2025](https://github.com/markqvist/Reticulum/discussions/790#discussioncomment-12871253)).

The code was written with AI assistance.

## History

The three folders were three repositories until 2026-11-25:
- `rust/` was this repository's root;
- `python/` was RFed-python;
- `spec/` was RFed-spec's branch `next-protocol`.
Each came in with its whole history, so every commit id from before is a commit here.
