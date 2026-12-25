#!/usr/bin/env bash
# Builds the sdist and one wheel per platform from libwvlet packages; see design/releasing.md.
#   build-python-wheels.sh <dir with libwvlet-*.tar.gz / .zip> <out dir>
set -euo pipefail

packages=$(cd "$1" && pwd)
mkdir -p "$2"
out=$(cd "$2" && pwd)
sdk=$(cd "$(dirname "$0")/../../sdks/python" && pwd)
work=$(mktemp -d)

clean() {
  rm -rf "${sdk}/wvlet/libs" "${sdk}/build" "${sdk}"/*.egg-info
}

# The sdist has no native library
clean
python -m build --sdist --outdir "${out}" "${sdk}"

# <package platform> <wvlet/libs subfolder> <wheel platform tag>
platforms=(
  "linux-x64 linux_x86_64 manylinux_2_35_x86_64"
  "linux-arm64 linux_aarch64 manylinux_2_35_aarch64"
  "macos-arm64 darwin_arm64 macosx_14_0_arm64"
  "windows-x64 windows_x86_64 win_amd64"
  "windows-arm64 windows_arm64 win_arm64"
)
for entry in "${platforms[@]}"; do
  read -r platform libdir tag <<<"${entry}"
  archive=$(find "${packages}" -maxdepth 1 -name "libwvlet-*-${platform}.*" | head -1)
  if [ -z "${archive}" ]; then
    echo "::error::No libwvlet package for ${platform} in ${packages}" >&2
    exit 1
  fi
  rm -rf "${work}/unpacked" "${work}/dist"
  mkdir -p "${work}/unpacked"
  case "${archive}" in
    *.zip) unzip -q "${archive}" -d "${work}/unpacked" ;;
    *) tar xzf "${archive}" -C "${work}/unpacked" ;;
  esac
  clean
  mkdir -p "${sdk}/wvlet/libs/${libdir}"
  # The shared library, plus the DLLs it loads on Windows; not the wvlet.lib import library
  find "${work}"/unpacked/libwvlet-*/lib -type f ! -name '*.lib' -exec cp {} "${sdk}/wvlet/libs/${libdir}/" \;
  python -m build --wheel --outdir "${work}/dist" "${sdk}"
  python -m wheel tags --remove --platform-tag "${tag}" "${work}"/dist/*.whl
  wheel_file=$(ls "${work}"/dist/*.whl)
  echo "${wheel_file}:"
  python -m zipfile -l "${wheel_file}" | grep 'wvlet/libs/'
  if python -m zipfile -l "${wheel_file}" | grep 'wvlet/libs/' | grep -v "wvlet/libs/${libdir}/" ; then
    echo "::error::${tag} wheel has another platform's files" >&2
    exit 1
  fi
  mv "${wheel_file}" "${out}/"
done
clean
ls -l "${out}"
