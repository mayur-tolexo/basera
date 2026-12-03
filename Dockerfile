# Basera in a container: the way to run it on macOS and Windows, or on a Linux host you'd rather
# not install on. What is installed here is what agents can run, since sandboxes see this
# image's /usr read-only.
#
#   docker run -d --name basera --security-opt seccomp=unconfined --security-opt apparmor=unconfined \
#     --security-opt systempaths=unconfined -v basera:/home/basera/.basera ghcr.io/mayur-tolexo/basera
#   docker exec basera basera exec demo -- python3 -c 'print("hi")'

# Binaries come from a source build by default; the release workflow passes BIN_STAGE=prebuilt
# to package the static binaries it already built and tested.
ARG BIN_STAGE=build

FROM rust:1.100-trixie AS build
WORKDIR /src
COPY . .
RUN cargo build --release --locked -p basera-cli -p baserad -p basera-exec \
 && mkdir /out && cp target/release/basera target/release/baserad target/release/basera-exec /out/

FROM scratch AS prebuilt
ARG TARGETARCH
COPY dist/bin/${TARGETARCH}/ /out/

FROM ${BIN_STAGE} AS bins

# gVisor's runsc, checksum-verified, only for the gvisor variant (--build-arg GVISOR=true).
# Pinned: a checkpoint restores only under a compatible runsc, so a new one is a release note,
# not a side effect of rebuilding. Bump with scripts/install.sh and scripts/linux-test.sh, and
# set GVISOR_PREVIOUS to the release it replaces for one release: that runsc is kept under
# /usr/local/lib/basera/runsc/<release>/ and restores the checkpoints it wrote.
FROM debian:trixie-slim AS gvisor
ARG GVISOR=false
ARG GVISOR_RELEASE=20261123.2
ARG GVISOR_PREVIOUS=
RUN mkdir -p /out /previous && if [ "$GVISOR" = true ]; then \
      apt-get update && apt-get install -y --no-install-recommends ca-certificates curl zstd && \
      fetch() { \
        url=https://storage.googleapis.com/gvisor/releases/release/$1/$(uname -m) && \
        curl -fsSL -o /tmp/gvisor.tar.zstd "$url/gvisor.tar.zstd" && \
        curl -fsSL -o /tmp/gvisor.tar.zstd.sha512 "$url/gvisor.tar.zstd.sha512" && \
        (cd /tmp && sha512sum -c gvisor.tar.zstd.sha512) && mkdir -p "$2" && tar --zstd -xf /tmp/gvisor.tar.zstd -C "$2"; \
      } && \
      fetch "$GVISOR_RELEASE" /out && \
      if [ -n "$GVISOR_PREVIOUS" ]; then \
        fetch "$GVISOR_PREVIOUS" /tmp/previous && \
        mkdir -p "/previous/$GVISOR_PREVIOUS" && cp /tmp/previous/runsc "/previous/$GVISOR_PREVIOUS/runsc"; \
      fi; \
    fi

FROM debian:trixie-slim
RUN apt-get update && apt-get install -y --no-install-recommends \
      ca-certificates curl git jq less procps tini \
      e2fsprogs mount \
      python3 python3-pip python3-venv \
      nodejs npm \
      gcc g++ make libc6-dev \
 && rm -rf /var/lib/apt/lists/* \
 && useradd --create-home --uid 1000 basera
COPY --from=bins /out/ /usr/local/bin/
COPY --from=gvisor /out/ /usr/local/bin/
COPY --from=gvisor /previous/ /usr/local/lib/basera/runsc/
USER basera
WORKDIR /home/basera
# Must exist, owned by basera, before VOLUME, or a fresh volume is created owned by root.
RUN mkdir -p /home/basera/.basera
ENV BASERA_SOCKET=/home/basera/.basera/run/basera.sock
VOLUME /home/basera/.basera
ENTRYPOINT ["tini", "--"]
CMD ["basera", "up", "--allow-without-cgroup"]
