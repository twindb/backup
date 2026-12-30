# The uv version also decides which CPython 3.15 build the package gets, by its checksum.
FROM ghcr.io/astral-sh/uv:0.13.15 AS uv

# The environment of packaging/s3-test.sh. `make package-s3-test` builds and runs it.
# It is a clean Ubuntu, and uv, which installs the stand-in for S3.
FROM ubuntu:noble AS s3-test
COPY --from=uv /uv /usr/local/bin/uv

# The build environment of packaging/build.sh. `make package` builds and runs it.
FROM ubuntu:noble

# Not pinned: the Ubuntu archive drops a version when the next one is out. None of this goes into the package.
# hadolint ignore=DL3008
RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates \
    && rm -rf /var/lib/apt/lists/*

COPY --from=uv /uv /usr/local/bin/uv
COPY --from=ghcr.io/goreleaser/nfpm:v2.49.2 /usr/bin/nfpm /usr/local/bin/nfpm

# `make package` mounts the source tree in /src, read-only, and dist/ in /dist.
CMD ["bash", "/src/packaging/build.sh"]
