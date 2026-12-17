# The image to take the adapter from. The release build passes the one it has
# just built, so this image holds the adapter of its own version. By default,
# the latest release.
ARG ADAPTER_IMAGE=refractionpoint/lc-adapter:latest
FROM ${ADAPTER_IMAGE} AS adapter

FROM zeek/zeek

RUN apt-get update && apt-get install -y ca-certificates
COPY --from=adapter /general ./lc_adapter

ENV IFACE=eth0

ADD run.sh .
RUN chmod +x run.sh

# User needs to define the following environment variables:
# OID = The LimaCharlie Organization ID
# IKEY = The LimaCharlie Installation Key
# NAME = A unique name for the sensor
# =====================================
# Optional environment variables:
# IFACE = The interface to listen on (default: eth0)
# ZEEK_ARGS = Additional arguments to pass to Zeek

CMD './run.sh'
