# The image to take the adapter from. The release build passes the one it has
# just built, so this image holds the adapter of its own version. By default,
# the latest release.
ARG ADAPTER_IMAGE=refractionpoint/lc-adapter:latest
FROM ${ADAPTER_IMAGE} AS adapter

FROM ubuntu

RUN apt-get update && apt-get install -y ca-certificates
COPY --from=adapter /general ./lc_adapter

ADD run.sh .
RUN chmod +x run.sh

# User needs to define the following environment variables:
# OID = The LimaCharlie Organization ID
# IKEY = The LimaCharlie Installation Key
# NAME = A unique name for the sensor
# K8S_POD_LOGS = The path to the pod logs directory (usually `/var/log/pods` within the container)

CMD './run.sh'
