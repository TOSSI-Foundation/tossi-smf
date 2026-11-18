# SPDX-FileCopyrightText: 2022-present Intel Corporation
# SPDX-FileCopyrightText: 2021 Open Networking Foundation <info@opennetworking.org>
#
# SPDX-License-Identifier: Apache-2.0
#

FROM golang:1.27.1-bookworm@sha256:648f440f42a0958804efb24df176f806f9d353b41f1c0627f666428e40310f6b AS builder

WORKDIR $GOPATH/src/smf
COPY . .
# Tossi-libs (go.mod: replace => ../tossi-libs) is a second input of the build:
#   docker build --build-context tossilibs=<path to Tossi-libs> ...
COPY --from=tossilibs . /go/src/tossi-libs
ARG MAKEFLAGS
# the version and build the NF's TossiCore start line names (set by the image build)
ARG TOSSI_LDFLAGS
RUN make all TOSSI_LDFLAGS="$TOSSI_LDFLAGS"

FROM alpine:3.24@sha256:28bd5fe8b56d1bd048e5babf5b10710ebe0bae67db86916198a6eec434943f8b AS smf

# Build arguments for dynamic labels
ARG VERSION=dev
ARG VCS_URL=unknown
ARG VCS_REF=unknown
ARG BUILD_DATE=unknown

LABEL org.opencontainers.image.source="${VCS_URL}" \
    org.opencontainers.image.version="${VERSION}" \
    org.opencontainers.image.created="${BUILD_DATE}" \
    org.opencontainers.image.revision="${VCS_REF}" \
    org.opencontainers.image.url="${VCS_URL}" \
    org.opencontainers.image.title="smf" \
    org.opencontainers.image.description="TOSSI Core SMF Network Function" \
    org.opencontainers.image.vendor="TOSSI" \
    org.opencontainers.image.licenses="Apache-2.0" \
    org.opencontainers.image.documentation="${VCS_URL}"

ARG DEBUG_TOOLS

RUN apk add --no-cache bash && \
    if [ "$DEBUG_TOOLS" = "true" ]; then \
        apk add --no-cache vim nano strace net-tools curl netcat-openbsd bind-tools; \
    fi

# Copy executable
COPY --from=builder /go/src/smf/bin/* /usr/local/bin/.
