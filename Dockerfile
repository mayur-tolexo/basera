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
# What agents without an image run from is the final stage's /usr, and gVisor reads a restored
# process's code from those files again: a rebuild must not change them, so the base image and
# its packages are pinned, as runsc is. A new pin is a release note: checkpoints stamped with
# the old /usr/share/basera/root-id come back from their files.
ARG DEBIAN_DIGEST=sha256:8aa5a7bf5a1955bddbe7d74fcdd0b91ab30e74362a8b73af672b0481b35b44a0
ARG DEBIAN_SNAPSHOT=20261207T000000Z

FROM rust:1.100-trixie AS build
WORKDIR /src
COPY . .
# basera-display is static: it is started from the bundle inside images with no libc.
RUN cargo build --release --locked -p basera-cli -p baserad -p basera-exec \
 && t="$(uname -m)-unknown-linux-musl" && rustup target add "$t" \
 && cargo build --release --locked --target "$t" -p basera-display \
 && mkdir /out && cp target/release/basera target/release/baserad target/release/basera-exec \
      "target/$t/release/basera-display" /out/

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

# The display bundle, only for the gvisor variant: Xtigervnc, xkbcomp, the XKB data, dash,
# the accessibility bus and tesseract with their libraries, from the same pinned Debian as the
# final stage, and basera-display. Its id hashes its contents. Older bundles need no keeping
# here: the daemon copies each one it uses into its state, and every checkpoint carries its own.
FROM debian:trixie-slim@${DEBIAN_DIGEST} AS display
ARG GVISOR=false
ARG DEBIAN_SNAPSHOT
COPY scripts/display-bundle.sh /usr/local/bin/
COPY --from=bins /out/basera-display /tmp/basera-display
RUN mkdir -p /out && if [ "$GVISOR" = true ]; then \
      u=http://snapshot.debian.org/archive && rm -f /etc/apt/sources.list.d/debian.sources && \
      { echo "deb $u/debian/$DEBIAN_SNAPSHOT trixie main"; \
        echo "deb $u/debian/$DEBIAN_SNAPSHOT trixie-updates main"; \
        echo "deb $u/debian-security/$DEBIAN_SNAPSHOT trixie-security main"; } >/etc/apt/sources.list && \
      apt-get -o Acquire::Check-Valid-Until=false update && apt-get install -y --no-install-recommends \
        tigervnc-standalone-server x11-xkb-utils xkb-data dash \
        dbus-daemon at-spi2-core tesseract-ocr tesseract-ocr-eng && \
      display-bundle.sh / /tmp/basera-display /out; \
    fi

FROM debian:trixie-slim@${DEBIAN_DIGEST}
ARG DEBIAN_DIGEST
ARG DEBIAN_SNAPSHOT
# Plain HTTP: the slim image has no CA certificates yet, and apt checks the archive's signatures.
RUN u=http://snapshot.debian.org/archive && rm -f /etc/apt/sources.list.d/debian.sources \
 && { echo "deb $u/debian/$DEBIAN_SNAPSHOT trixie main"; \
      echo "deb $u/debian/$DEBIAN_SNAPSHOT trixie-updates main"; \
      echo "deb $u/debian-security/$DEBIAN_SNAPSHOT trixie-security main"; } >/etc/apt/sources.list \
 && apt-get -o Acquire::Check-Valid-Until=false update && apt-get install -y --no-install-recommends \
      ca-certificates curl git jq less procps tini \
      e2fsprogs mount iproute2 iptables \
      python3 python3-pip python3-venv \
      nodejs npm \
      gcc g++ make libc6-dev \
 && rm -rf /var/lib/apt/lists/* \
 && mkdir -p /usr/share/basera && echo "debian:trixie-slim@$DEBIAN_DIGEST $DEBIAN_SNAPSHOT" >/usr/share/basera/root-id \
 && useradd --create-home --uid 1000 basera
COPY --from=bins /out/ /usr/local/bin/
COPY --from=gvisor /out/ /usr/local/bin/
COPY --from=gvisor /previous/ /usr/local/lib/basera/runsc/
COPY --from=display /out/ /usr/share/basera/display/
USER basera
WORKDIR /home/basera
# Must exist, owned by basera, before VOLUME, or a fresh volume is created owned by root.
RUN mkdir -p /home/basera/.basera
ENV BASERA_SOCKET=/home/basera/.basera/run/basera.sock
VOLUME /home/basera/.basera
ENTRYPOINT ["tini", "--"]
CMD ["basera", "up", "--allow-without-cgroup"]
