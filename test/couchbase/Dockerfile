ARG COUCHBASE_IMAGE=couchbase/server:7.6.5
FROM ${COUCHBASE_IMAGE}

COPY --chmod=0755 configure.sh /configure.sh

EXPOSE 8091 11210

CMD ["/configure.sh"]
