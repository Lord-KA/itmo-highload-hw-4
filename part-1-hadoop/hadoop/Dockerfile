FROM apache/hadoop:3.4.3

USER root
# The upstream image already includes Python 3 and dumb-init.
RUN python3 --version \
    && mkdir -p /data/namenode /data/datanode /data/dataset \
                /data/yarn/local /data/yarn/logs \
    && chown -R hadoop:users /data

COPY conf/ /opt/hadoop/etc/hadoop/
COPY scripts/ /opt/part1/scripts/
COPY jobs/ /opt/part1/jobs/
RUN chmod +x /opt/part1/scripts/*.sh

USER hadoop
WORKDIR /opt/part1
ENTRYPOINT ["/usr/local/bin/dumb-init", "--", "/opt/part1/scripts/start.sh"]
