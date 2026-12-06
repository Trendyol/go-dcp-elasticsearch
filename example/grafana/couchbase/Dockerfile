ARG COUCHBASE_IMAGE=couchbase/server:7.6.5
FROM ${COUCHBASE_IMAGE}

COPY configure.sh /opt/couchbase/configure.sh
RUN chmod +x /opt/couchbase/configure.sh

CMD ["/opt/couchbase/configure.sh"]
