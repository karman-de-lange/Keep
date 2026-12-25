FROM alpine:3.22
RUN apk add --no-cache ca-certificates
COPY keep /usr/local/bin/keep
WORKDIR /opt/keep
ENTRYPOINT ["keep", "serve"]
