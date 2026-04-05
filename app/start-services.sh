#!/bin/bash
set -euo pipefail

# This will run only by the master node

discover_worker_hosts() {
    local hadoop_conf_dir="${HADOOP_CONF_DIR:-${HADOOP_HOME}/etc/hadoop}"
    local workers_file="${hadoop_conf_dir}/workers"
    local host
    local reachable_hosts=()

    while IFS= read -r host; do
        [[ -z "${host}" ]] && continue
        [[ "${host}" =~ ^# ]] && continue

        if getent hosts "${host}" >/dev/null 2>&1; then
            reachable_hosts+=("${host}")
        else
            echo "Skipping unreachable worker host: ${host}" >&2
        fi
    done <"${workers_file}"

    printf '%s\n' "${reachable_hosts[@]}"
}

wait_for_hdfs() {
    local attempts="${1:-120}"
    local sleep_seconds="${2:-5}"
    local output_file="/tmp/hdfs-ready.log"

    echo "Waiting for HDFS NameNode RPC to become ready..."
    for ((attempt = 1; attempt <= attempts; attempt++)); do
        if hdfs dfsadmin -report >"$output_file" 2>&1; then
            cat "$output_file"
            return 0
        fi

        echo "HDFS is not ready yet (${attempt}/${attempts})"
        tail -n 1 "$output_file" 2>/dev/null || true
        sleep "$sleep_seconds"
    done

    echo "HDFS did not become ready in time." >&2
    cat "$output_file" >&2 || true
    return 1
}

leave_safemode() {
    local attempts="${1:-30}"
    local sleep_seconds="${2:-2}"

    for ((attempt = 1; attempt <= attempts; attempt++)); do
        if hdfs dfsadmin -safemode leave; then
            return 0
        fi

        echo "Unable to leave safemode yet (${attempt}/${attempts})"
        sleep "$sleep_seconds"
    done

    echo "Failed to leave HDFS safemode." >&2
    return 1
}

start_hdfs_services() {
    local workers=("$@")

    echo "Starting namenode on [$(hostname)]"
    hdfs --daemon start namenode

    if ((${#workers[@]} > 0)); then
        echo "Starting datanodes on [${workers[*]}]"
        hdfs --workers --hostnames "${workers[*]}" --daemon start datanode
    else
        echo "No reachable datanode workers were found." >&2
    fi

    echo "Starting secondary namenodes [$(hostname)]"
    hdfs --daemon start secondarynamenode
}

start_yarn_services() {
    local workers=("$@")

    echo "Starting resourcemanager"
    yarn --daemon start resourcemanager

    if ((${#workers[@]} > 0)); then
        echo "Starting nodemanagers on [${workers[*]}]"
        yarn --workers --hostnames "${workers[*]}" --daemon start nodemanager
    else
        echo "No reachable nodemanager workers were found." >&2
    fi
}

mapfile -t worker_hosts < <(discover_worker_hosts)

# starting HDFS daemons
start_hdfs_services "${worker_hosts[@]}"

# starting Yarn daemons
start_yarn_services "${worker_hosts[@]}"

# Start mapreduce history server
mapred --daemon start historyserver


# track process IDs of services
jps -lm

# subtool to perform administrator functions on HDFS
wait_for_hdfs

# If namenode in safemode then leave it
leave_safemode

# create a directory for spark apps in HDFS
hdfs dfs -mkdir -p /apps/spark/jars
hdfs dfs -chmod 744 /apps/spark/jars


# Copy all jars to HDFS
hdfs dfs -put -f /usr/local/spark/jars/* /apps/spark/jars/
hdfs dfs -chmod +rx /apps/spark/jars/


# print version of Scala of Spark
scala -version

# track process IDs of services
jps -lm

# Create a directory for root user on HDFS
hdfs dfs -mkdir -p /user/root
