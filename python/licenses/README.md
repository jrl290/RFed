# What the image installs, and under which licenses

The image of the node (`../Dockerfile`) installs these from PyPI, unmodified, at the versions
`../requirements.txt` pins. In the image this folder is `/licenses`, beside our own `LICENSE`.

| Package | Version | License | Copyright | License text |
|---|---|---|---|---|
| RNS (Reticulum) | 1.5.2 | Reticulum License | Mark Qvist | `RNS-LICENSE.txt` |
| LXMF | 1.1.1 | Reticulum License | Mark Qvist | `LXMF-LICENSE.txt` |
| pyserial | 3.5 | BSD-3-Clause | Chris Liechti | `pyserial-LICENSE.txt` |
| cryptography | 49.0.0 | Apache-2.0 OR BSD-3-Clause | its contributors (its own license files) | in its package folder |
| cffi | 2.0.0 | MIT | its authors (its own license files) | in its package folder |
| pycparser | 3.0 | BSD-3-Clause | Eli Bendersky | in its package folder |

- **RNS, LXMF and pyserial:** their packages on PyPI carry no license file, only the license's name in
  their metadata. So their texts are here.
  - The two Reticulum License texts are those of Mark Qvist's Reticulum and LXMF repositories. They are
    copied from the workspace's reference copies of releases 1.1.3 and 0.9.4, whose license wording is
    the one these packages name.
  - pyserial's is the `LICENSE.txt` of its release 3.5.
- **cryptography, cffi and pycparser** keep their license files in their own folders under
  site-packages.
- **The base image** (`python:3.13-slim`) brings Python and Debian, under their own licenses.

The node's own code (`rfed/`) is under the MIT License (`../LICENSE`). It imports RNS and LXMF, and
changes and copies nothing of either.
