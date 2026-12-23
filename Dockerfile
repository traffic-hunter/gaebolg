# The image of the server. It holds the released binary, so build that first:
#
#   scripts/build-release.sh
#   docker build --tag gaebolg --file Dockerfile dist
FROM gcr.io/distroless/static-debian13:nonroot

ARG TARGETOS
ARG TARGETARCH
ARG VERSION=devel

COPY gaebolg-${VERSION}-${TARGETOS}-${TARGETARCH}/gaebolg /usr/local/bin/
COPY gaebolg-${VERSION}-${TARGETOS}-${TARGETARCH}/LICENSE \
     gaebolg-${VERSION}-${TARGETOS}-${TARGETARCH}/NOTICE \
     gaebolg-${VERSION}-${TARGETOS}-${TARGETARCH}/THIRD_PARTY_LICENSES \
     /usr/share/doc/gaebolg/

EXPOSE 61613

ENTRYPOINT ["/usr/local/bin/gaebolg"]
