FROM couchbase/server:8.0.4@sha256:a84e05d6ec555227201d299bd2ba997b0250bbf6a92ca75dc4fc07de50932aaa

COPY --chown=1000:1000 --chmod=0755 configure.sh /configure.sh

USER couchbase

EXPOSE 8091 11210

CMD ["/configure.sh"]
