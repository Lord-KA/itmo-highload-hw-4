#!/usr/bin/env bash
set -euo pipefail

case "${1:-}" in
  namenode)
    if [[ ! -f /data/namenode/current/VERSION ]]; then
      if [[ -n "$(ls -A /data/namenode)" ]]; then
        echo 'NameNode metadata is nonempty but VERSION is missing; refusing to reformat.' >&2
        exit 1
      fi
      hdfs namenode -format -nonInteractive
    fi
    exec hdfs namenode
    ;;
  datanode) exec hdfs datanode ;;
  resourcemanager) exec yarn resourcemanager ;;
  nodemanager) exec yarn nodemanager ;;
  init) exec bash /opt/part1/scripts/hdfs-init.sh ;;
  *) exec "$@" ;;
esac
