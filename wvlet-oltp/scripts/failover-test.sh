#!/usr/bin/env bash
# Three servers keep one OLTP store on two hosts, under transactions, while their machines fail:
# server a runs on HOST1, b and c run on HOST2, each in a container, so that a cut of its network
# is real. The clients of the servers record what they did, and FailoverNode checks it at the end.
#
#   HOST1=<ssh host> ADDR1=<its address> HOST2=... ADDR2=... wvlet-oltp/scripts/failover-test.sh <step>...
#
# Steps, in this order: prepare (copy the build and a JDK), up, steady, kill, node, cut, check, and
# down (which keeps the copies for another run) or clean.
# Run `./sbt oltpJVM/Test/compile` before. Containers, the network, and the folder on both hosts are
# named oltp-failover*, and `clean` removes them.
set -euo pipefail
cd "$(dirname "$0")/../.."
: "${HOST1:?}" "${ADDR1:?}" "${HOST2:?}" "${ADDR2:?}"
CLIENTS=${CLIENTS:-16}
TAKEOVER=${TAKEOVER:-10s}
IMAGE=${IMAGE:-apache/hive:4.2.1}      # Any image with glibc: the JDK is mounted
S3_IMAGE=${S3_IMAGE:-motoserver/moto:5.1.18}
JDK=${JDK:?the folder of a JDK 25 on HOST1}
N=oltp-failover
OUT=${OUT:-target/$N}
S3_PORT=17090
NODES="http://$ADDR1:17071,http://$ADDR2:17072,http://$ADDR2:17073"

host_of() { [ "$1" = a ] && echo "$HOST1" || echo "$HOST2"; }
addr_of() { [ "$1" = a ] && echo "$ADDR1" || echo "$ADDR2"; }
port_of() { case $1 in a) echo 17071 ;; b) echo 17072 ;; c) echo 17073 ;; esac; }
now() { ssh "$(host_of "$1")" 'date +%s%3N'; }
say() { echo "$(date +%T) $*"; }

control() { for s in a b c; do ssh "$(host_of $s)" "echo $1 > ~/$N/$s/control"; done; }

start() {
  local s=$1
  ssh "$(host_of "$s")" "mkdir -p ~/$N/$s && docker run -d --name $N-$s --network $N \
    --user \$(id -u):\$(id -g) -e HOME=/data -e AWS_ACCESS_KEY_ID=test -e AWS_SECRET_ACCESS_KEY=test \
    -p $(addr_of "$s"):$(port_of "$s"):$(port_of "$s") -v ~/$N/jdk:/jdk:ro -v ~/$N/cp:/cp:ro \
    -v ~/$N/$s:/data --entrypoint /jdk/bin/java $IMAGE -Xmx2g -cp '/cp/*' \
    wvlet.lang.oltp.connector.FailoverNode run /data $s $CLIENTS logNodes=$NODES \
    logNode=http://$(addr_of "$s"):$(port_of "$s") sharedStorage=s3://$N/app logToken=$N \
    takeover=$TAKEOVER buffer=256MB s3Endpoint=http://$ADDR1:$S3_PORT s3PathStyle=true \
    s3Region=us-east-1 > /dev/null"
}

# The server that commits, by whose history grows
writer() {
  local s before after
  for _ in $(seq 60); do
    for s in a b c; do
      before=$(ssh "$(host_of $s)" "cat ~/$N/$s/history-* 2> /dev/null | grep -c ^C || true")
      sleep 0.5
      after=$(ssh "$(host_of $s)" "cat ~/$N/$s/history-* 2> /dev/null | grep -c ^C || true")
      if [ "$after" -gt "$before" ]; then echo $s; return; fi
    done
  done
  echo "No server commits" >&2
  return 1
}

for step in "$@"; do
  case $step in
    prepare)
      mkdir -p "$OUT"
      # sbt prints List(${OUT}/a.jar>hash, ${CSR_CACHE}/b.jar>hash, ...)
      ./sbt "export oltpJVM/Test/fullClasspath" | tail -1 | sed 's/^.*List(//; s/)[^)]*$//' | tr ',' '\n' |
        sed "s/^ *//; s/>.*//; s#\\\${OUT}#$PWD/target/out#; s#\\\${CSR_CACHE}#${COURSIER_CACHE:-$HOME/Library/Caches/Coursier/v1}#; s#\\\${SBT_BOOT}#$HOME/.sbt/boot#" \
          > "$OUT/classpath"
      rm -rf "$OUT/cp" && mkdir -p "$OUT/cp"
      i=0
      while read -r p; do
        i=$((i + 1))
        cp "$p" "$OUT/cp/$(printf %03d $i)-$(basename "$p")"
      done < "$OUT/classpath"
      for h in "$HOST1" "$HOST2"; do
        ssh "$h" "mkdir -p ~/$N"
        rsync -a --delete "$OUT/cp" "$h:$N/"
      done
      if ! ssh "$HOST2" "test -x ~/$N/jdk/bin/java"; then
        ssh "$HOST1" "tar -C '$JDK' -cf - ." | ssh "$HOST2" "mkdir -p ~/$N/jdk && tar -C ~/$N/jdk -xf -"
      fi
      ssh "$HOST1" "test -x ~/$N/jdk/bin/java || cp -r '$JDK' ~/$N/jdk"
      ;;
    up)
      for h in "$HOST1" "$HOST2"; do ssh "$h" "docker network create $N > /dev/null"; done
      ssh "$HOST1" "docker run -d --name $N-s3 -p $ADDR1:$S3_PORT:5000 $S3_IMAGE > /dev/null
        for i in \$(seq 30); do curl -sf -X PUT http://$ADDR1:$S3_PORT/$N > /dev/null && break; sleep 1; done"
      for s in a b c; do start $s; done
      control run
      say "writer: $(writer)"
      ;;
    steady)
      say "steady for ${SECONDS_STEADY:-60} s"
      sleep "${SECONDS_STEADY:-60}"
      ;;
    kill)
      w=$(writer)
      say "kill writer $w at $(now "$w")"
      ssh "$(host_of "$w")" "docker kill $N-$w > /dev/null"
      say "writer: $(writer)"
      sleep 10
      ssh "$(host_of "$w")" "docker rm $N-$w > /dev/null"
      start "$w"
      say "started $w again"
      sleep 20
      ;;
    node)
      w=$(writer)
      for s in a b c; do [ $s = "$w" ] || other=$s; done
      say "writer $w, kill server $other at $(now $other), which only has a log node"
      ssh "$(host_of $other)" "docker kill $N-$other > /dev/null"
      sleep 20
      say "writer: $(writer)"
      ssh "$(host_of $other)" "docker rm $N-$other > /dev/null"
      start $other
      sleep 20
      ;;
    cut)
      w=$(writer)
      say "cut writer $w off at $(now "$w")"
      ssh "$(host_of "$w")" "docker network disconnect $N $N-$w"
      sleep 40
      say "writer: $(writer)"
      ssh "$(host_of "$w")" "docker network connect $N $N-$w"
      say "$w is back at $(now "$w")"
      sleep 30
      say "writer: $(writer)"
      ;;
    check)
      control pause
      sleep 5
      control dump
      sleep 10
      rm -rf "$OUT/result" && mkdir -p "$OUT/result"
      for s in a b c; do
        rsync -a --include='history-*' --include=dump --exclude='*' "$(host_of $s):$N/$s/" "$OUT/result/$s/"
        ssh "$(host_of $s)" "docker logs $N-$s 2>&1" > "$OUT/result/$s/log"
      done
      ls "$OUT"/result/*/dump
      java -cp "$(paste -sd: "$OUT/classpath")" wvlet.lang.oltp.connector.FailoverNode check \
        "${CLOCK_MILLIS:-100}" "$(ls "$OUT"/result/*/dump | head -1)" "$OUT"/result/*/history-*
      ;;
    down | clean)
      for h in "$HOST1" "$HOST2"; do
        ssh "$h" "for c in a b c s3; do docker rm -f $N-\$c > /dev/null 2>&1; done
          docker network rm $N > /dev/null 2>&1
          if [ $step = clean ]; then rm -rf ~/$N; else rm -rf ~/$N/a ~/$N/b ~/$N/c; fi"
      done
      ;;
    *) echo "Unknown step $step" >&2; exit 2 ;;
  esac
done
