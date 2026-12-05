#!/usr/bin/env bash
# Project-local runtime only. Does not install system tools or start containers.
set -euo pipefail
cd "$(dirname "$0")/.."
export UV_CACHE_DIR="$PWD/.cache/uv"
uv sync --frozen --python 3.11.15
java_root="$PWD/.tools/jdk"
if [[ ! -x "$java_root/bin/java" ]]; then
  case "$(uname -s)-$(uname -m)" in
    Darwin-arm64) asset_os=mac; asset_arch=aarch64; archive_home='jdk-17.0.17+10/Contents/Home' ;;
    Linux-aarch64) asset_os=linux; asset_arch=aarch64; archive_home='jdk-17.0.17+10' ;;
    Linux-x86_64) asset_os=linux; asset_arch=x64; archive_home='jdk-17.0.17+10' ;;
    *) echo 'Unsupported platform; provide Java 17 locally.' >&2; exit 1 ;;
  esac
  mkdir -p .tools/downloads .tools/extracted
  archive="OpenJDK17U-jdk_${asset_arch}_${asset_os}_hotspot_17.0.17_10.tar.gz"
  release_url="https://github.com/adoptium/temurin17-binaries/releases/download/jdk-17.0.17%2B10"
  curl --fail --location --retry 3 "$release_url/$archive" -o ".tools/downloads/$archive"
  curl --fail --location --retry 3 "$release_url/$archive.sha256.txt" -o ".tools/downloads/$archive.sha256.txt"
  (cd .tools/downloads; shasum -a 256 -c "$archive.sha256.txt")
  tar -xzf ".tools/downloads/$archive" -C .tools/extracted
  ln -s "extracted/$archive_home" .tools/jdk
fi
"$java_root/bin/java" -version
