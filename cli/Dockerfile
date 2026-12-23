# The image of the command-line tool. It holds the released binary, so build that first,
# from the root of the repository:
#
#   scripts/build-release.sh
#   docker build --tag gaebolg-cli --file cli/Dockerfile dist
FROM gcr.io/distroless/static-debian13:nonroot

ARG TARGETOS
ARG TARGETARCH
ARG VERSION=devel

COPY gaebolg-cli-${VERSION}-${TARGETOS}-${TARGETARCH}/gaebolg-cli /usr/local/bin/
COPY gaebolg-cli-${VERSION}-${TARGETOS}-${TARGETARCH}/LICENSE \
     gaebolg-cli-${VERSION}-${TARGETOS}-${TARGETARCH}/NOTICE \
     gaebolg-cli-${VERSION}-${TARGETOS}-${TARGETARCH}/THIRD_PARTY_LICENSES \
     /usr/share/doc/gaebolg-cli/

ENTRYPOINT ["/usr/local/bin/gaebolg-cli"]
