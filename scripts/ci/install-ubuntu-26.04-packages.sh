#!/usr/bin/env bash
set -euo pipefail

sudo apt-get -o Acquire::Retries=3 update
for package; do
    if apt-cache show "$package" >/dev/null 2>&1; then
        continue
    fi

    # Some Ubuntu 26.04 x64 runner images expose only the Microsoft archive.
    . /etc/os-release
    if [[ "$ID" != ubuntu || "$VERSION_CODENAME" != resolute ||
        $(dpkg --print-architecture) != amd64 ]]; then
        echo "Package unavailable on this runner: $package" >&2
        exit 1
    fi
    sudo tee /etc/apt/sources.list.d/wirelog-resolute.sources >/dev/null <<'EOF'
Types: deb
URIs: http://archive.ubuntu.com/ubuntu
Suites: resolute resolute-updates
Components: main universe
Signed-By: /usr/share/keyrings/ubuntu-archive-keyring.gpg

Types: deb
URIs: http://security.ubuntu.com/ubuntu
Suites: resolute-security
Components: main universe
Signed-By: /usr/share/keyrings/ubuntu-archive-keyring.gpg
EOF
    sudo apt-get -o Acquire::Retries=3 update
    break
done

sudo apt-get -o Acquire::Retries=3 install -y "$@"
