FROM couchbase/server:7.6.5@sha256:34f2960a1bf33ce28b1620c4e3f4dea9f80c27595b8a21f1e06e03a0dd46e036

COPY --chown=1000:1000 --chmod=0755 configure.sh /opt/couchbase/configure.sh

USER couchbase

CMD ["/opt/couchbase/configure.sh"]
