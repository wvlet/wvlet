#!/usr/bin/env bash
# Packages a built libwvlet with wvlet.h for a GitHub release; see design/releasing.md.
#   package-libwvlet.sh <platform> <version> <out dir> <library> [extra files for lib/...]
# Writes <out dir>/libwvlet-<version>-<platform>.tar.gz (.zip for windows-*).
set -euo pipefail

platform=$1
version=$2
out=$3
lib=$4
shift 4

name="libwvlet-${version}-${platform}"
stage=$(mktemp -d)
mkdir -p "${stage}/${name}/include" "${stage}/${name}/lib" "${out}"
root=$(cd "$(dirname "$0")/../.." && pwd)
cp "${root}/wvc-lib/src/main/resources/scala-native/wvlet.h" "${stage}/${name}/include/"
cp "${root}/LICENSE" "${stage}/${name}/"
dest="${stage}/${name}/lib/$(basename "${lib}")"
cp "${lib}" "${dest}"
for f in "$@"; do
  cp "$f" "${stage}/${name}/lib/"
done

case "${platform}" in
  macos-*)
    strip -x "${dest}"
    # Nix links curl and zlib by /nix/store paths; use the copies macOS ships instead
    otool -L "${dest}" | awk 'NR > 1 { print $1 }' | { grep '^/nix/store/' || true; } | while read -r dep; do
      case "$(basename "${dep}")" in
        libcurl.*) install_name_tool -change "${dep}" /usr/lib/libcurl.4.dylib "${dest}" ;;
        libz.*) install_name_tool -change "${dep}" /usr/lib/libz.1.dylib "${dest}" ;;
        *) echo "Unexpected Nix dependency: ${dep}" >&2; exit 1 ;;
      esac
    done
    codesign --sign - --force "${dest}"
    otool -L "${dest}"
    if otool -L "${dest}" | grep -q /nix/store; then
      echo "libwvlet still links a /nix/store library" >&2
      exit 1
    fi
    ;;
  linux-*)
    strip --strip-unneeded "${dest}"
    readelf -d "${dest}" | grep -E 'NEEDED|RPATH|RUNPATH'
    if readelf -d "${dest}" | grep -q /nix/store; then
      echo "libwvlet still refers to /nix/store" >&2
      exit 1
    fi
    echo "Highest glibc version required:"
    objdump -T "${dest}" | grep -o 'GLIBC_[0-9.]*' | sort -uV | tail -1
    ;;
esac

if [[ "${platform}" == windows-* ]]; then
  (cd "${stage}" && pwsh -NoProfile -Command "Compress-Archive -Path '${name}' -DestinationPath '${name}.zip'")
  mv "${stage}/${name}.zip" "${out}/"
else
  tar -C "${stage}" -czf "${out}/${name}.tar.gz" "${name}"
fi
ls -l "${out}"
