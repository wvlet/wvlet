#!/usr/bin/env bash
# Prints the libwvlet package version: the tag without its v, or dev-<commit> off a tag.
case "${GITHUB_REF:-}" in
  refs/tags/v*) echo "${GITHUB_REF_NAME#v}" ;;
  *) echo "dev-${GITHUB_SHA:0:7}" ;;
esac
