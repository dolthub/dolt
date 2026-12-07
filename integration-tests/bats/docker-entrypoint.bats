#!/usr/bin/env bats

load $BATS_TEST_DIRNAME/helper/common.bash
load $BATS_TEST_DIRNAME/helper/query-server-common.bash

bats_require_minimum_version 1.5.0

# These tests validate docker/docker-entrypoint.sh using a Docker image built from
# docker/serverDockerfile in the repo root. They follow existing integration test conventions.

setup_file() {
  skip_if_remote
  skiponwindows "GitHub's Windows runners cannot run the Linux containers these tests build"

  # Docker isn't available on GitHub's macOS runners
  if [ "$IS_MAC" = true ]; then
    command -v docker >/dev/null 2>&1 || skip "docker not found on PATH (expected on macOS runners)"
  fi

  WORKSPACE_ROOT=$(cd "$BATS_TEST_DIRNAME/../../.." && pwd)
  export WORKSPACE_ROOT

  DOLT_DOCKER_TEST_VERSION=${DOLT_DOCKER_TEST_VERSION:-source}
  export DOLT_DOCKER_TEST_VERSION

  TEST_IMAGE="dolt-entrypoint-it:${DOLT_DOCKER_TEST_VERSION}"
  export TEST_IMAGE

  if ! docker image inspect "$TEST_IMAGE" >/dev/null 2>&1; then
    echo "Building Dolt image (${DOLT_DOCKER_TEST_VERSION}) for docker-entrypoint tests..." >&2
    docker build -f "$WORKSPACE_ROOT/dolt/docker/serverDockerfile" --build-arg DOLT_VERSION="$DOLT_DOCKER_TEST_VERSION" -t "$TEST_IMAGE" "$WORKSPACE_ROOT" >&2
  else
    echo "Using existing source-built image: $TEST_IMAGE" >&2
  fi

  setup_docker_tmpdir
}

teardown_file() {
  teardown_docker_tmpdir
}

setup_docker_tmpdir() {
  DOCKER_TMPDIR="dolt-entrypoint-tmpdir-$$"
  docker volume create "$DOCKER_TMPDIR" >/dev/null
  export DOCKER_TMPDIR
}

teardown_docker_tmpdir() {
  if [ -n "$DOCKER_TMPDIR" ]; then
    docker volume rm -f "$DOCKER_TMPDIR" >/dev/null 2>&1 || true
  fi
}

setup_docker_initdb() {
  local filename="$1"
  local subpath="${TEST_PREFIX}docker-entrypoint-initdb.d"
  docker run --rm -i -v "$DOCKER_TMPDIR:/tmpdir" --entrypoint sh "$TEST_IMAGE" -c "mkdir -p /tmpdir/$subpath && cat > /tmpdir/$subpath/$filename && case '$filename' in *.sh) chmod +x /tmpdir/$subpath/$filename ;; esac"
}

setup_docker_node() {
  local name="$1"; shift
  local role="$1"; shift
  local remote_hosts="$1"; shift
  local config="$BATS_TEST_TMPDIR/$name.yaml"
  cat > "$config" <<EOF
listener:
  host: 0.0.0.0
  port: 3306
cluster:
  standby_remotes:
EOF
  IFS=',' read -ra hosts <<< "$remote_hosts"
  local idx=1
  for host in "${hosts[@]}"; do
    cat >> "$config" <<EOF
    - name: standby_${idx}
      remote_url_template: http://${host}:50051/{database}
EOF
    idx=$((idx + 1))
  done
  cat >> "$config" <<EOF
  bootstrap_role: $role
  remotesapi:
    port: 50051
EOF
  docker create --name "$name" "$@" "$TEST_IMAGE" --config=/tmp/server.yaml >/dev/null
  docker cp "$config" "$name:/tmp/server.yaml"
  docker start "$name" >/dev/null
  wait_for_log "$name" "Dolt init process done. Ready for connections." 60
}

setup() {
  setup_no_dolt_init

  PORT=$(definePORT)
  TEST_PREFIX="dolt-entrypoint-it-$$-"
  # Uses a Docker volume subpath so containerized test runners can share init scripts with the daemon.
  INITDB_MOUNT="type=volume,source=$DOCKER_TMPDIR,volume-subpath=${TEST_PREFIX}docker-entrypoint-initdb.d,target=/docker-entrypoint-initdb.d"
}

teardown_docker() {
  local artifacts_dir="${DOLT_TEST_ARTIFACTS_DIR:-$BATS_TMPDIR}"
  mkdir -p "$artifacts_dir"
  for name in $(docker ps -a --filter "name=$TEST_PREFIX" --format '{{.Names}}'); do
    docker logs "$name" > "$artifacts_dir/${name}.log" 2>&1 || true
    docker inspect "$name" > "$artifacts_dir/${name}-inspect.json" 2>&1 || true
    docker rm -f -v "$name" >/dev/null 2>&1 || true
  done
  docker network ls --filter "name=$TEST_PREFIX" --format '{{.Name}}' | xargs -r docker network rm >/dev/null 2>&1 || true
  docker volume ls --filter "name=$TEST_PREFIX" --format '{{.Name}}' | xargs -r docker volume rm >/dev/null 2>&1 || true
}

teardown() {
  teardown_docker
  teardown_common
}

# Helper to run a container and wait for server to be ready
run_container() {
  name="$1"; shift
  docker run -d --name "$name" "$@" "$TEST_IMAGE" >/dev/null
  wait_for_log "$name" "Server ready. Accepting connections."
  wait_for_log "$name" "Dolt init process done. Ready for connections." 300

  # Verify container is running
  run docker ps --filter "name=$name" --format "{{.Names}}"
  [ $status -eq 0 ]
  [[ "$output" =~ ^"$name"$ ]] || false

  wait_for_server_ready "$name"
}

# Helper to run a container with port mapping and wait for server to be ready
run_container_with_port() {
  local name="$1"; shift
  local port="$1"; shift
  run_container "$name" -p "$port:3306" "$@"
}

# Helper to wait for server to be ready for queries (following Dolt patterns)
wait_for_server_ready() {
  local name="$1"
  local query="${2:-SELECT 1;}"
  local pattern="${3:-}"
  local timeout_ms="${4:-8500}"
  local end_time=$((SECONDS+($timeout_ms/1000)))

  while [ $SECONDS -lt $end_time ]; do
    local res
    if res=$(docker exec "$name" dolt sql -q "$query" 2>/dev/null) && [[ "$res" =~ $pattern ]]; then
      return 0
    fi
    sleep 0.2
  done
  return 1
}

# Helper to wait for a log line to appear
wait_for_log() {
  local name="$1"; shift
  local pattern="$1"; shift
  local timeout="${1:-15}"
  [ $# -gt 0 ] && shift # timeout is optional
  local end_time=$((SECONDS + timeout))
  while [ $SECONDS -lt $end_time ]; do
    if docker logs "$@" "$name" 2>&1 | grep -q "$pattern"; then
      return 0
    fi
    sleep 0.1
  done
  return 1
}

# bats test_tags=no_lambda
@test "docker-entrypoint: env USER=root is rejected with clear error" {
  cname="${TEST_PREFIX}root-env"
  docker run -d --name "$cname" -e DOLT_ROOT_PASSWORD=rootpass -e DOLT_USER=root -e DOLT_PASSWORD=anything "$TEST_IMAGE"
  wait_for_log "$cname" "cannot be used for the root user"
  docker logs "$cname" >$BATS_TMPDIR/${cname}.log 2>&1
  run grep -F "cannot be used for the root user" $BATS_TMPDIR/"${cname}".log
  [ $status -eq 0 ]
}

# bats test_tags=no_lambda
@test "docker-entrypoint: password without user warns and is ignored" {
  cname="${TEST_PREFIX}pass-no-user"
  run_container "$cname" -e DOLT_ROOT_PASSWORD=rootpass -e DOLT_PASSWORD=orphan
  docker logs "$cname" >$BATS_TMPDIR/${cname}.log 2>&1
  run grep -i "password will be ignored" $BATS_TMPDIR/"${cname}".log
  [ $status -eq 0 ]
}

# bats test_tags=no_lambda
@test "docker-entrypoint: DOLT_ROOT_HOST creates root@% with grants" {
  cname="${TEST_PREFIX}root-host"
  run_container "$cname" -e DOLT_ROOT_PASSWORD=rootpass -e DOLT_ROOT_HOST=%

  run docker exec "$cname" dolt sql -q "SHOW GRANTS FOR 'root'@'%';"
  [ $status -eq 0 ]
  [[ "$output" =~ "WITH GRANT OPTION" ]] || false
}

# bats test_tags=no_lambda
@test "docker-entrypoint: reserved keywords in params are escaped correctly" {
  cname="${TEST_PREFIX}kw-params"
  kw_db="select"
  kw_user="from"
  run_container "$cname" -e DOLT_ROOT_PASSWORD=rootpass -e DOLT_ROOT_HOST=% -e DOLT_DATABASE="$kw_db" -e DOLT_USER="$kw_user" -e DOLT_PASSWORD=pass

  run docker exec "$cname" dolt sql --result-format csv -q "SHOW DATABASES;"
  [ $status -eq 0 ]
  echo "$output" | grep -Fx "$kw_db" >/dev/null

  run docker exec "$cname" dolt sql --result-format csv -q "SELECT User FROM mysql.user;"
  [ $status -eq 0 ]
  echo "$output" | grep -Fx "$kw_user" >/dev/null

  run docker exec "$cname" dolt sql --result-format csv -q "SHOW GRANTS FOR '$kw_user'@'%';"
  [ $status -eq 0 ]
  printf -v p1 '`%s`\\.\\* TO' "$kw_db"
  [[ "$output" =~ $p1 ]] || false
  p2="\`$kw_user\`@\`%\`"
  [[ "$output" =~ $p2 ]] || false
}

# bats test_tags=no_lambda
@test "docker-entrypoint: reserved keyword 'versioning' database name support" {
  cname="${TEST_PREFIX}versioning"
  kw_db="versioning"
  usr="testuser"
  pwd="testpass"
  run_container "$cname" -e DOLT_ROOT_PASSWORD=rootpass -e DOLT_DATABASE="$kw_db" -e DOLT_USER="$usr" -e DOLT_PASSWORD="$pwd"

  run docker exec "$cname" dolt sql --result-format csv -q "SHOW DATABASES;"
  [ $status -eq 0 ]
  echo "$output" | grep -Fx "$kw_db" >/dev/null

  # DBeaver checks tables without `` escaping
  run docker exec "$cname" dolt sql --result-format csv -q "SHOW FULL TABLES FROM versioning;"
  [ $status -eq 0 ]
  [[ "$output" =~ "Tables_in_versioning,Table_type" ]] || false

  run docker exec "$cname" dolt sql -q "USE \`$kw_db\`; CREATE TABLE test_table (id INT);"
  [ $status -eq 0 ]
}

# bats test_tags=no_lambda
@test "docker-entrypoint: user and database creation works" {
  cname="${TEST_PREFIX}user-db"
  db="testdb"
  usr="testuser"
  pwd="testpass"
  run_container "$cname" -e DOLT_ROOT_PASSWORD=rootpass -e DOLT_ROOT_HOST=% -e DOLT_DATABASE="$db" -e DOLT_USER="$usr" -e DOLT_PASSWORD="$pwd"

  run docker exec "$cname" dolt sql --result-format csv -q "SHOW DATABASES;"
  [ $status -eq 0 ]
  echo "$output" | grep -Fx "$db" >/dev/null

  run docker exec "$cname" dolt sql --result-format csv -q "SELECT User FROM mysql.user WHERE User='$usr';"
  [ $status -eq 0 ]
  echo "$output" | grep -Fx "$usr" >/dev/null

  run docker exec "$cname" dolt sql --result-format csv -q "SHOW GRANTS FOR '$usr'@'%';"
  [ $status -eq 0 ]
  printf -v p1 '`%s`\\.\\* TO' "$db"
  [[ "$output" =~ $p1 ]] || false
  p2="\`$usr\`@\`%\`"
  [[ "$output" =~ $p2 ]] || false
}

# bats test_tags=no_lambda
@test "docker-entrypoint: setup with no configuration" {
  cname="${TEST_PREFIX}setup"
  run_container "$cname"

  # Root user can execute queries immediately
  run docker exec "$cname" dolt sql -q "SHOW DATABASES;"
  [ $status -eq 0 ]

  # Root user can create databases and tables immediately
  run docker exec "$cname" dolt sql -q "CREATE DATABASE quick_test; USE quick_test; CREATE TABLE test (id INT);"
  [ $status -eq 0 ]
}

# bats test_tags=no_lambda
@test "docker-entrypoint: root functionality and privileges" {
  cname="${TEST_PREFIX}root-fallback"
  run_container "$cname" -e DOLT_ROOT_PASSWORD=rootpass -e DOLT_ROOT_HOST=%

  # Root user has full privileges
  run docker exec "$cname" dolt sql -q "SHOW GRANTS FOR 'root'@'localhost';"
  [ $status -eq 0 ]
  [[ "$output" =~ "WITH GRANT OPTION" ]] || false

  # Root user can create databases and perform operations
  run docker exec "$cname" dolt sql -q "CREATE DATABASE root_test; USE root_test; CREATE TABLE test (id INT); INSERT INTO test VALUES (1);"
  [ $status -eq 0 ]
}

# bats test_tags=no_lambda
@test "docker-entrypoint: SQL error reporting without suppression" {
  cname="${TEST_PREFIX}sql-error-reporting"
  run_container "$cname" -e DOLT_ROOT_PASSWORD=rootpass -e DOLT_USER=testuser -e DOLT_PASSWORD=testpass

  # Create the user first time (should succeed)
  run docker exec "$cname" dolt sql -q "CREATE USER IF NOT EXISTS 'testuser'@'%' IDENTIFIED BY 'testpass';"
  [ $status -eq 0 ]

  # Try to create the same user again (should fail with detailed error)
  run docker exec "$cname" dolt sql -q "CREATE USER 'testuser'@'%' IDENTIFIED BY 'testpass';"
  [ $status -ne 0 ]
  # The error should contain detailed information (not suppressed)
  [[ "$output" =~ [Oo]peration.*failed|[Uu]ser.*already.*exists|[Dd]uplicate ]] || false
}


# bats test_tags=no_lambda
@test "docker-entrypoint: empty DOLT_ROOT_PASSWORD is allowed" {
  cname="${TEST_PREFIX}empty-password-allowed"
  run_container "$cname" -e DOLT_ROOT_PASSWORD="" -e DOLT_ROOT_HOST=%

  run docker exec "$cname" dolt sql -q "SHOW DATABASES;"
  [ $status -eq 0 ]
  [[ "$output" =~ "information_schema" ]] || false

  run docker exec "$cname" dolt -u root -p "" sql -q "SHOW DATABASES;"
  [ $status -eq 0 ]
  [[ "$output" =~ "information_schema" ]] || false
}

# bats test_tags=no_lambda
@test "docker-entrypoint: valid server config file handling" {
  cname="${TEST_PREFIX}valid-server-config"
  temp_dir="$BATS_TMPDIR/test-config-$$"
  mkdir -p $temp_dir
  cat > $temp_dir/test.yaml << 'EOF'
log_level: info
behavior:
  read_only: false
  autocommit: true
listener:
  host: localhost
  port: 3306
  max_connections: 100
data_dir: .
cfg_dir: .doltcfg
EOF

  run_container "$cname" -v $temp_dir:/etc/dolt/servercfg.d:ro

  rm -rf $temp_dir
}

# bats test_tags=no_lambda
@test "docker-entrypoint: doltcfg.json and servercfg.yaml both honored" {
  cname="${TEST_PREFIX}server-config-json-yaml"
  temp_dir="$BATS_TMPDIR/server-config-json-yaml-$$"
  mkdir -p "$temp_dir/doltcfg" "$temp_dir/servercfg"
  cat > "$temp_dir/doltcfg/config.json" <<'EOF'
{}
EOF
  cat > "$temp_dir/servercfg/config.yaml" <<'EOF'
log_level: debug
EOF

  run_container "$cname" \
    -v "$temp_dir/doltcfg":/etc/dolt/doltcfg.d:ro \
    -v "$temp_dir/servercfg":/etc/dolt/servercfg.d:ro

  docker logs "$cname" >"$BATS_TMPDIR/${cname}.log" 2>&1
  run grep -F "Starting server with Config" "$BATS_TMPDIR/${cname}.log"
  [ "$status" -eq 0 ]
  [[ "$output" =~ 'L="debug"' ]] || false

  rm -rf "$temp_dir"
}

# bats test_tags=no_lambda
@test "docker-entrypoint: wrong password authentication" {
  cname="${TEST_PREFIX}wrong-pass"
  usr="testuser"
  pwd="testpass"

  # Run container with custom user
  run_container_with_port "$cname" "$PORT" \
    -e DOLT_ROOT_PASSWORD=rootpass \
    -e DOLT_ROOT_HOST=% \
    -e DOLT_USER="$usr" \
    -e DOLT_PASSWORD="$pwd"

  run docker exec "$cname" dolt -u "$usr" -p "wrongpass" sql -q "SHOW DATABASES;"
  [ $status -ne 0 ]
  [[ "$output" =~ "Error 1045 (28000): Access denied for user 'testuser'" ]] || false

  run docker run --rm --network host mysql:8.0 mysql -h 127.0.0.1 -P "$PORT" -u "$usr" --password="wrongpass" -e "SHOW DATABASES;"
  [ $status -ne 0 ]
  [[ "$output" =~ "ERROR 1045 (28000): Access denied for user 'testuser'" ]] || false

  run docker exec "$cname" dolt -u root -p wrongpass sql -q "SHOW DATABASES;"
  [ $status -ne 0 ]
  [[ "$output" =~ "Error 1045 (28000): Access denied for user 'root'" ]] || false

  run docker run --rm --network host mysql:8.0 mysql -h 127.0.0.1 -P "$PORT" -u root --password=wrongpass -e "SHOW DATABASES;"
  [ $status -ne 0 ]
  [[ "$output" =~ "ERROR 1045 (28000): Access denied for user 'root'" ]] || false
}

# bats test_tags=no_lambda
@test "docker-entrypoint: DOLT_USER_HOST and MYSQL_USER_HOST creates user with specific host" {
  cname="${TEST_PREFIX}user-host"
  run_container_with_port "$cname" "$PORT" -e DOLT_ROOT_PASSWORD=rootpass -e DOLT_ROOT_HOST=localhost -e DOLT_USER=testuser -e DOLT_PASSWORD=testpass -e DOLT_USER_HOST=%

  run docker exec "$cname" dolt sql -q "GRANT ALL PRIVILEGES ON mysql.* TO 'testuser'@'%';"
  [ $status -eq 0 ]

  run docker exec "$cname" dolt -u testuser -p testpass sql --result-format csv -q "SELECT User, Host FROM mysql.user"
  [ $status -eq 0 ]
  [[ "$output" =~ "testuser,%" ]] || false

  run docker exec "$cname" bash -c "dolt sql --result-format csv -q \"SELECT User, Host FROM mysql.user WHERE User='root';\""
  [ $status -eq 0 ]
  [[ "$output" =~ "root,localhost" ]] || false

  run docker exec "$cname" bash -c "dolt sql -q \"SHOW GRANTS FOR 'testuser'@'%';\""
  [ $status -eq 0 ]
  [[ "$output" =~ "GRANT USAGE" ]] || false

  run docker stop "$cname"
  [ $status -eq 0 ]
  [[ $output = "$cname" ]] || false

  # Test MYSQL_USER_HOST variant
  cname2="${TEST_PREFIX}user-host-2"
  run_container_with_port "$cname2" "$PORT" -e DOLT_ROOT_PASSWORD=rootpass -e DOLT_ROOT_HOST=% -e DOLT_USER=testuser2 -e DOLT_PASSWORD=testpass2 -e MYSQL_USER_HOST=%

  run docker exec "$cname2" dolt -u root -p rootpass sql --result-format csv -q "SELECT User, Host FROM mysql.user WHERE User='testuser2';"
  [ $status -eq 0 ]
  [[ "$output" =~ "testuser2,%" ]] || false

  run docker exec "$cname2" dolt -u root -p rootpass sql --result-format csv -q "SELECT User, Host FROM mysql.user WHERE User='root';"
  [ $status -eq 0 ]
  [[ "$output" =~ "root,%" ]] || false

  run docker exec "$cname2" dolt -u root -p rootpass sql -q "SHOW GRANTS FOR 'testuser2'@'%';"
  [ $status -eq 0 ]
  [[ "$output" =~ "GRANT USAGE" ]] || false
}

# bats test_tags=no_lambda
@test "docker-entrypoint: custom database with root and user access" {
  cname="${TEST_PREFIX}dolt-auth"
  db="testdb"
  usr="testuser"
  pwd="testpass"

  run_container_with_port "$cname" "$PORT" \
    -e DOLT_ROOT_PASSWORD=rootpass \
    -e DOLT_ROOT_HOST=% \
    -e DOLT_DATABASE="$db" \
    -e DOLT_USER="$usr" \
    -e DOLT_PASSWORD="$pwd"

  run docker exec "$cname" dolt -u root -p rootpass sql -q "SHOW DATABASES;"
  [ $status -eq 0 ]
  [[ "$output" =~ "$db" ]] || false

  run docker exec "$cname" dolt -u root -p rootpass sql -q "USE \`$db\`; CREATE TABLE root_table (id INT PRIMARY KEY, data VARCHAR(100));"
  [ $status -eq 0 ]

  run docker exec "$cname" dolt -u root -p rootpass sql -q "USE \`$db\`; INSERT INTO root_table VALUES (1, 'root data');"
  [ $status -eq 0 ]

  run docker exec "$cname" dolt -u "$usr" -p "$pwd" sql -q "SHOW DATABASES;"
  [ $status -eq 0 ]
  [[ "$output" =~ "$db" ]] || false

  run docker exec "$cname" dolt -u "$usr" -p "$pwd" sql -q "USE \`$db\`; CREATE TABLE user_table (id INT PRIMARY KEY, data VARCHAR(100));"
  [ $status -eq 0 ]

  run docker exec "$cname" dolt -u "$usr" -p "$pwd" sql -q "USE \`$db\`; INSERT INTO user_table VALUES (1, 'user data');"
  [ $status -eq 0 ]

  run docker exec "$cname" dolt -u "$usr" -p "$pwd" sql -q "USE \`$db\`; SELECT * FROM user_table;"
  [ $status -eq 0 ]
  [[ "$output" =~ "user data" ]] || false

  # Test that custom user can see root's table (both have access to the same database)
  run docker exec "$cname" dolt -u "$usr" -p "$pwd" sql -q "USE \`$db\`; SELECT * FROM root_table;"
  [ $status -eq 0 ]
  [[ "$output" =~ "root data" ]] || false

  # Test that root can see user's table
  run docker exec "$cname" dolt -u root -p rootpass sql -q "USE \`$db\`; SELECT * FROM user_table;"
  [ $status -eq 0 ]
  [[ "$output" =~ "user data" ]] || false

  # Test that custom user cannot access other databases (if any exist)
  run docker exec "$cname" dolt -u "$usr" -p "$pwd" sql -q "SHOW DATABASES;"
  [ $status -eq 0 ]
  # Should only see the custom database and information_schema
  db_count=$(echo "$output" | grep -c "testdb\|information_schema" || true)
  [ "$db_count" -eq 2 ] || false
}

# bats test_tags=no_lambda
@test "docker-entrypoint: MySQL client connectivity via TCP" {
  cname="${TEST_PREFIX}mysql-client"
  db="testdb"
  usr="testuser"
  pwd="testpass"

  run_container_with_port "$cname" "$PORT" -e DOLT_ROOT_PASSWORD=rootpass -e DOLT_ROOT_HOST=% -e DOLT_DATABASE="$db" -e DOLT_USER="$usr" -e DOLT_PASSWORD="$pwd"

  run docker run --rm --network host mysql:8.0 mysql -h 127.0.0.1 -P "$PORT" -u root --password=rootpass -e "SHOW DATABASES;"
  [ $status -eq 0 ]
  echo "$output" | grep -Fx "$db" >/dev/null

  run docker run --rm --network host mysql:8.0 mysql -h 127.0.0.1 -P "$PORT" -u "$usr" --password="$pwd" -e "SHOW DATABASES;"
  [ $status -eq 0 ]
  echo "$output" | grep -Fx "$db" >/dev/null

  run docker run --rm --network host mysql:8.0 mysql -h 127.0.0.1 -P "$PORT" -u "$usr" --password="$pwd" -e "USE \`$db\`; CREATE TABLE mysql_test (id INT PRIMARY KEY, name VARCHAR(50));"
  [ $status -eq 0 ]

  run docker run --rm --network host mysql:8.0 mysql -h 127.0.0.1 -P "$PORT" -u "$usr" --password="$pwd" -e "USE \`$db\`; INSERT INTO mysql_test VALUES (1, 'mysql_test_data');"
  [ $status -eq 0 ]

  run docker run --rm --network host mysql:8.0 mysql -h 127.0.0.1 -P "$PORT" -u "$usr" --password="$pwd" -e "USE \`$db\`; SELECT * FROM mysql_test;"
  [ $status -eq 0 ]
  [[ "$output" =~ "mysql_test_data" ]] || false
}

# bats test_tags=no_lambda
@test "docker-entrypoint: MySQL client with reserved keywords" {
  cname="${TEST_PREFIX}mysql-kw"
  kw_db="select"
  kw_user="from"
  pwd="testpass"

  run_container_with_port "$cname" "$PORT" -e DOLT_ROOT_PASSWORD=rootpass -e DOLT_ROOT_HOST=% -e DOLT_DATABASE="$kw_db" -e DOLT_USER="$kw_user" -e DOLT_PASSWORD="$pwd"

  run docker run --rm --network host mysql:8.0 mysql -h 127.0.0.1 -P "$PORT" -u root --password=rootpass -e "SHOW DATABASES;"
  [ $status -eq 0 ]
  echo "$output" | grep -Fx "$kw_db" >/dev/null

  run docker run --rm --network host mysql:8.0 mysql -h 127.0.0.1 -P "$PORT" -u "$kw_user" --password="$pwd" -e "SHOW DATABASES;"
  [ $status -eq 0 ]
  echo "$output" | grep -Fx "$kw_db" >/dev/null

  run docker run --rm --network host mysql:8.0 mysql -h 127.0.0.1 -P "$PORT" -u "$kw_user" --password="$pwd" -e "USE \`$kw_db\`; CREATE TABLE test_table (id INT);"
  [ $status -eq 0 ]

  run docker run --rm --network host mysql:8.0 mysql -h 127.0.0.1 -P "$PORT" -u "$kw_user" --password="$pwd" -e "USE \`$kw_db\`; INSERT INTO test_table VALUES (1);"
  [ $status -eq 0 ]

  run docker run --rm --network host mysql:8.0 mysql -h 127.0.0.1 -P "$PORT" -u "$kw_user" --password="$pwd" -e "USE \`$kw_db\`; SELECT * FROM test_table;"
  [ $status -eq 0 ]
  [[ "$output" =~ "1" ]] || false
}

# bats test_tags=no_lambda
@test "docker-entrypoint: MySQL client custom database with root and user access" {
  cname="${TEST_PREFIX}custom-db"
  db="testdb"
  usr="testuser"
  pwd="testpass"

  run_container_with_port "$cname" "$PORT" \
    -e DOLT_ROOT_PASSWORD=rootpass \
    -e DOLT_ROOT_HOST=% \
    -e DOLT_DATABASE="$db" \
    -e DOLT_USER="$usr" \
    -e DOLT_PASSWORD="$pwd"

  run docker run --rm --network host mysql:8.0 mysql -h 127.0.0.1 -P "$PORT" -u root --password=rootpass -e "SHOW DATABASES;"
  [ $status -eq 0 ]
  [[ "$output" =~ "$db" ]] || false

  run docker run --rm --network host mysql:8.0 mysql -h 127.0.0.1 -P "$PORT" -u root --password=rootpass -e "USE \`$db\`; CREATE TABLE root_table (id INT PRIMARY KEY, data VARCHAR(100));"
  [ $status -eq 0 ]

  run docker run --rm --network host mysql:8.0 mysql -h 127.0.0.1 -P "$PORT" -u root --password=rootpass -e "USE \`$db\`; INSERT INTO root_table VALUES (1, 'root data');"
  [ $status -eq 0 ]

  run docker run --rm --network host mysql:8.0 mysql -h 127.0.0.1 -P "$PORT" -u "$usr" --password="$pwd" -e "SHOW DATABASES;"
  [ $status -eq 0 ]
  [[ "$output" =~ "$db" ]] || false

  run docker run --rm --network host mysql:8.0 mysql -h 127.0.0.1 -P "$PORT" -u "$usr" --password="$pwd" -e "USE \`$db\`; CREATE TABLE user_table (id INT PRIMARY KEY, data VARCHAR(100));"
  [ $status -eq 0 ]

  run docker run --rm --network host mysql:8.0 mysql -h 127.0.0.1 -P "$PORT" -u "$usr" --password="$pwd" -e "USE \`$db\`; INSERT INTO user_table VALUES (1, 'user data');"
  [ $status -eq 0 ]

  run docker run --rm --network host mysql:8.0 mysql -h 127.0.0.1 -P "$PORT" -u "$usr" --password="$pwd" -e "USE \`$db\`; SELECT * FROM user_table;"
  [ $status -eq 0 ]
  [[ "$output" =~ "user data" ]] || false

  # Test that custom user can see root's table (both have access to the same database)
  run docker run --rm --network host mysql:8.0 mysql -h 127.0.0.1 -P "$PORT" -u "$usr" --password="$pwd" -e "USE \`$db\`; SELECT * FROM root_table;"
  [ $status -eq 0 ]
  [[ "$output" =~ "root data" ]] || false

  # Test that root can see user's table
  run docker run --rm --network host mysql:8.0 mysql -h 127.0.0.1 -P "$PORT" -u root --password=rootpass -e "USE \`$db\`; SELECT * FROM user_table;"
  [ $status -eq 0 ]
  [[ "$output" =~ "user data" ]] || false

  # Test that custom user cannot access other databases (if any exist)
  run docker run --rm --network host mysql:8.0 mysql -h 127.0.0.1 -P "$PORT" -u "$usr" --password="$pwd" -e "SHOW DATABASES;"
  [ $status -eq 0 ]
  # Should only see the custom database and information_schema
  db_count=$(echo "$output" | grep -c "testdb\|information_schema" || true)
  [ "$db_count" -eq 2 ] || false
}

# bats test_tags=no_lambda
@test "docker-entrypoint: docker-entrypoint-initdb.d script execution" {
  cname="${TEST_PREFIX}initdb-scripts"

  local temp_dir="$BATS_TMPDIR/initdb-test-$$"
  mkdir -p "$temp_dir"

  cat > "$temp_dir/01-create-table.sql" << 'EOF'
CREATE DATABASE IF NOT EXISTS testinit;
USE testinit;
CREATE TABLE init_test (id INT, message VARCHAR(100));
INSERT INTO init_test VALUES (1, 'SQL script executed');
EOF

  cat > "$temp_dir/02-bash-script.sh" << 'EOF'
#!/bin/bash
echo "Bash script executed"
dolt sql -q "USE testinit; INSERT INTO init_test VALUES (2, 'Bash script executed');"
EOF

  cat > "$temp_dir/03-data.sql" << 'EOF'
USE testinit;
INSERT INTO init_test VALUES (3, 'Compressed SQL executed');
EOF
  gzip "$temp_dir/03-data.sql"

  run_container_with_port "$cname" "$PORT" -e DOLT_ROOT_PASSWORD=rootpass -e DOLT_ROOT_HOST=% -v "$temp_dir:/docker-entrypoint-initdb.d"

  run docker run --rm --network host mysql:8.0 mysql -h 127.0.0.1 -P "$PORT" -u root --password=rootpass -e "SHOW DATABASES;"
  [ $status -eq 0 ]
  [[ "$output" =~ "testinit" ]] || false

  run docker run --rm --network host mysql:8.0 mysql -h 127.0.0.1 -P "$PORT" -u root --password=rootpass -e "USE testinit; SELECT * FROM init_test ORDER BY id;"
  [ $status -eq 0 ]
  [[ "$output" =~ "SQL script executed" ]] || false
  [[ "$output" =~ "Bash script executed" ]] || false
  [[ "$output" =~ "Compressed SQL executed" ]] || false

  rm -rf "$temp_dir"
}

# bats test_tags=no_lambda
@test "docker-entrypoint: .sh shell script execution" {
  cname="${TEST_PREFIX}sh-script"

  # the normal tmpdir permissions can't unset chmod -x
  local temp_dir="$BATS_TEST_TMPDIR/sh-script-test-$$"
  mkdir -p "$temp_dir"

  cat > "$temp_dir/01-executable.sh" << 'EOF'
#!/bin/bash
set -e
echo "Executing shell script initialization"
dolt sql -q "CREATE DATABASE IF NOT EXISTS shell_test_db;"
dolt sql -q "USE shell_test_db; CREATE TABLE script_test (id INT PRIMARY KEY, message VARCHAR(100));"
dolt sql -q "USE shell_test_db; INSERT INTO script_test VALUES (1, 'Executable script ran');"
EOF

  cat > "$temp_dir/02-sourced.sh" << 'EOF'
# Non-executable script - will be sourced
echo "Sourcing shell script"
dolt sql -q "USE shell_test_db; INSERT INTO script_test VALUES (2, 'Sourced script ran');"
EOF
  chmod +x "$temp_dir/01-executable.sh"

  run_container_with_port "$cname" "$PORT" -e DOLT_ROOT_HOST=% -v "$temp_dir:/docker-entrypoint-initdb.d"

  run docker exec "$cname" dolt sql -q "SHOW DATABASES;"
  [ $status -eq 0 ]
  [[ "$output" =~ "shell_test_db" ]] || false

  run docker exec "$cname" dolt sql -q "USE shell_test_db; SELECT message FROM script_test WHERE id=1;"
  [ $status -eq 0 ]
  [[ "$output" =~ "Executable script ran" ]] || false

  run docker exec "$cname" dolt sql -q "USE shell_test_db; SELECT message FROM script_test WHERE id=2;"
  [ $status -eq 0 ]
  [[ "$output" =~ "Sourced script ran" ]] || false

  run docker run --rm --network host mysql:8.0 mysql -h 127.0.0.1 -P "$PORT" -u root -e "USE shell_test_db; SELECT COUNT(*) as count FROM script_test;"
  [ $status -eq 0 ]
  [[ "$output" =~ "2" ]] || false

  docker logs "$cname" > $temp_dir/"$cname".log 2>&1
  run grep -F "sourcing /docker-entrypoint-initdb.d/02-sourced.sh" $temp_dir/"$cname".log
  [ $status -eq 0 ]

  rm -rf "$temp_dir"
}

# bats test_tags=no_lambda
@test "docker-entrypoint: .sql.gz gzip compressed file processing" {
  cname="${TEST_PREFIX}gzip-sql"

  local temp_dir="$BATS_TMPDIR/gzip-sql-test-$$"
  mkdir -p "$temp_dir"

  cat > "$temp_dir/01-init.sql" << 'EOF'
CREATE DATABASE IF NOT EXISTS gzip_sql_db;
USE gzip_sql_db;
CREATE TABLE products (id INT PRIMARY KEY, name VARCHAR(100), price DECIMAL(10,2));
INSERT INTO products VALUES (1, 'Widget', 19.99);
INSERT INTO products VALUES (2, 'Gadget', 29.99);
INSERT INTO products VALUES (3, 'Doohickey', 39.99);
CREATE USER IF NOT EXISTS 'gzipuser'@'%' IDENTIFIED BY 'gzippass';
GRANT ALL ON `gzip_sql_db`.* TO 'gzipuser'@'%';
GRANT USAGE ON *.* TO 'gzipuser'@'%';
EOF
  gzip "$temp_dir/01-init.sql"

  run_container_with_port "$cname" "$PORT" -e DOLT_ROOT_HOST=% -v "$temp_dir:/docker-entrypoint-initdb.d"

  run docker exec "$cname" dolt sql -q "SHOW DATABASES;"
  [ $status -eq 0 ]
  [[ "$output" =~ "gzip_sql_db" ]] || false

  run docker exec "$cname" dolt sql -q "USE gzip_sql_db; SELECT COUNT(*) as count FROM products;"
  [ $status -eq 0 ]
  [[ "$output" =~ "3" ]] || false

  run docker run --rm --network host mysql:8.0 mysql -h 127.0.0.1 -P "$PORT" -u gzipuser --password=gzippass -e "USE gzip_sql_db; SELECT name FROM products WHERE price > 25.00;"
  [ $status -eq 0 ]
  [[ "$output" =~ "Gadget" ]] || false
  [[ "$output" =~ "Doohickey" ]] || false

  rm -rf "$temp_dir"
}

# bats test_tags=no_lambda
@test "docker-entrypoint: .sql.bz2 bzip2 compressed file processing" {
  cname="${TEST_PREFIX}bzip2-sql"

  local temp_dir="$BATS_TMPDIR/bzip2-sql-test-$$"
  mkdir -p "$temp_dir"

  cat > "$temp_dir/01-init.sql" << 'EOF'
CREATE DATABASE IF NOT EXISTS bzip2_sql_db;
USE bzip2_sql_db;
CREATE TABLE orders (order_id INT PRIMARY KEY, customer VARCHAR(100), total DECIMAL(10,2), status VARCHAR(20));
INSERT INTO orders VALUES (1, 'John Doe', 150.00, 'completed');
INSERT INTO orders VALUES (2, 'Jane Smith', 250.50, 'pending');
INSERT INTO orders VALUES (3, 'Bob Johnson', 75.25, 'completed');
CREATE USER IF NOT EXISTS 'bzip2user'@'%' IDENTIFIED BY 'bzip2pass';
GRANT ALL ON `bzip2_sql_db`.* TO 'bzip2user'@'%';
GRANT USAGE ON *.* TO 'bzip2user'@'%';
EOF
  bzip2 "$temp_dir/01-init.sql"

  run_container_with_port "$cname" "$PORT" -e DOLT_ROOT_HOST=% -v "$temp_dir:/docker-entrypoint-initdb.d"

  run docker exec "$cname" dolt sql -q "SHOW DATABASES;"
  [ $status -eq 0 ]
  [[ "$output" =~ "bzip2_sql_db" ]] || false

  run docker exec "$cname" dolt sql -q "USE bzip2_sql_db; SELECT SUM(total) as total FROM orders;"
  [ $status -eq 0 ]
  [[ "$output" =~ "475.75" ]] || false

  run docker run --rm --network host mysql:8.0 mysql -h 127.0.0.1 -P "$PORT" -u bzip2user --password=bzip2pass -e "USE bzip2_sql_db; INSERT INTO orders VALUES (4, 'Alice Brown', 99.99, 'shipped');"
  [ $status -eq 0 ]

  run docker run --rm --network host mysql:8.0 mysql -h 127.0.0.1 -P "$PORT" -u bzip2user --password=bzip2pass -e "USE bzip2_sql_db; SELECT customer FROM orders WHERE status='completed';"
  [ $status -eq 0 ]
  [[ "$output" =~ "John Doe" ]] || false
  [[ "$output" =~ "Bob Johnson" ]] || false

  rm -rf "$temp_dir"
}

# bats test_tags=no_lambda
@test "docker-entrypoint: .sql.xz xz compressed file processing" {
  cname="${TEST_PREFIX}xz-sql"

  local temp_dir="$BATS_TMPDIR/xz-sql-test-$$"
  mkdir -p "$temp_dir"

  cat > "$temp_dir/01-init.sql" << 'EOF'
CREATE DATABASE IF NOT EXISTS xz_sql_db;
USE xz_sql_db;
CREATE TABLE inventory (item_id INT PRIMARY KEY, item_name VARCHAR(100), quantity INT, location VARCHAR(50));
INSERT INTO inventory VALUES (1, 'Laptop', 50, 'Warehouse A');
INSERT INTO inventory VALUES (2, 'Mouse', 200, 'Warehouse B');
INSERT INTO inventory VALUES (3, 'Keyboard', 150, 'Warehouse A');
INSERT INTO inventory VALUES (4, 'Monitor', 75, 'Warehouse C');
CREATE USER IF NOT EXISTS 'xzuser'@'%' IDENTIFIED BY 'xzpass';
GRANT ALL ON `xz_sql_db`.* TO 'xzuser'@'%';
GRANT USAGE ON *.* TO 'xzuser'@'%';
EOF
  xz "$temp_dir/01-init.sql"

  run_container_with_port "$cname" "$PORT" -e DOLT_ROOT_HOST=% -v "$temp_dir:/docker-entrypoint-initdb.d"

  run docker exec "$cname" dolt sql -q "SHOW DATABASES;"
  [ $status -eq 0 ]
  [[ "$output" =~ "xz_sql_db" ]] || false

  run docker exec "$cname" dolt sql -q "USE xz_sql_db; SELECT COUNT(*) as count FROM inventory;"
  [ $status -eq 0 ]
  [[ "$output" =~ "4" ]] || false

  run docker run --rm --network host mysql:8.0 mysql -h 127.0.0.1 -P "$PORT" -u xzuser --password=xzpass -e "USE xz_sql_db; UPDATE inventory SET quantity = 60 WHERE item_name='Laptop';"
  [ $status -eq 0 ]

  run docker run --rm --network host mysql:8.0 mysql -h 127.0.0.1 -P "$PORT" -u xzuser --password=xzpass -e "USE xz_sql_db; SELECT item_name, location FROM inventory WHERE location='Warehouse A';"
  [ $status -eq 0 ]
  [[ "$output" =~ "Laptop" ]] || false
  [[ "$output" =~ "Keyboard" ]] || false

  rm -rf "$temp_dir"
}

# bats test_tags=no_lambda
@test "docker-entrypoint: .sql.zst zstd compressed file processing" {
  cname="${TEST_PREFIX}zstd-sql"

  local temp_dir="$BATS_TMPDIR/zstd-sql-test-$$"
  mkdir -p "$temp_dir"

  cat > "$temp_dir/01-init.sql" << 'EOF'
CREATE DATABASE IF NOT EXISTS zstd_sql_db;
USE zstd_sql_db;
CREATE TABLE employees (emp_id INT PRIMARY KEY, name VARCHAR(100), department VARCHAR(50), salary DECIMAL(10,2));
INSERT INTO employees VALUES (1, 'Alice Johnson', 'Engineering', 95000.00);
INSERT INTO employees VALUES (2, 'Bob Smith', 'Marketing', 75000.00);
INSERT INTO employees VALUES (3, 'Carol Williams', 'Engineering', 88000.00);
INSERT INTO employees VALUES (4, 'David Brown', 'Sales', 82000.00);
INSERT INTO employees VALUES (5, 'Eve Davis', 'HR', 70000.00);
CREATE USER IF NOT EXISTS 'zstduser'@'%' IDENTIFIED BY 'zstdpass';
GRANT ALL ON `zstd_sql_db`.* TO 'zstduser'@'%';
GRANT USAGE ON *.* TO 'zstduser'@'%';
EOF
  zstd -q "$temp_dir/01-init.sql"
  rm -f "$temp_dir/01-init.sql"  # zstd keeps original by default

  run_container_with_port "$cname" "$PORT" -e DOLT_ROOT_HOST=% -v "$temp_dir:/docker-entrypoint-initdb.d"

  run docker exec "$cname" dolt sql -q "SHOW DATABASES;"
  [ $status -eq 0 ]
  [[ "$output" =~ "zstd_sql_db" ]] || false

  run docker exec "$cname" dolt sql -q "USE zstd_sql_db; SELECT COUNT(*) as count FROM employees;"
  [ $status -eq 0 ]
  [[ "$output" =~ "5" ]] || false

  run docker run --rm --network host mysql:8.0 mysql -h 127.0.0.1 -P "$PORT" -u zstduser --password=zstdpass -e "USE zstd_sql_db; SELECT name FROM employees WHERE department='Engineering' AND salary > 90000;"
  [ $status -eq 0 ]
  [[ "$output" =~ "Alice Johnson" ]] || false

  run docker run --rm --network host mysql:8.0 mysql -h 127.0.0.1 -P "$PORT" -u zstduser --password=zstdpass -e "USE zstd_sql_db; SELECT department, COUNT(*) as count FROM employees GROUP BY department ORDER BY count DESC;"
  [ $status -eq 0 ]
  [[ "$output" =~ "Engineering" ]] || false

  rm -rf "$temp_dir"
}

# bats test_tags=no_lambda
@test "docker-entrypoint: load employees database dump (.sql)" {
  cname="${TEST_PREFIX}dump"
  local temp_dir="$BATS_TMPDIR/employees-dump-test-$$"
  mkdir -p "$temp_dir"

  curl -sL "https://raw.githubusercontent.com/datacharmer/test_db/master/load_employees.dump" -o "$temp_dir/load_employees.sql"
  sed -i '1iCREATE TABLE employees (id int, dob text, fn text, ln text, g text, dod text);' "$temp_dir/load_employees.sql"

  run_container_with_port "$cname" "$PORT" \
    -e DOLT_DATABASE=test \
    -v "$temp_dir:/docker-entrypoint-initdb.d"

  run docker exec "$cname" dolt sql -q "SHOW TABLES;"
  [ $status -eq 0 ]
  [[ "$output" =~ test.*employees ]] || false

  run docker exec "$cname" dolt sql -q "SELECT COUNT(*) > 0 AS has_rows FROM employees;"
  [ $status -eq 0 ]
  [[ "$output" =~ "1" ]] || false

  rm -rf "$temp_dir"
}

# bats test_tags=no_lambda
@test "docker-entrypoint: error on invalid database dump (.sql)" {
  cname="${TEST_PREFIX}bad-dump"
  local temp_dir="$BATS_TMPDIR/employees-dump-$$"
  mkdir -p "$temp_dir"

  curl -sL "https://raw.githubusercontent.com/datacharmer/test_db/master/load_employees.dump" -o "$temp_dir/load_employees.sql"

  run docker run -d --name "$cname" -v "$temp_dir:/docker-entrypoint-initdb.d" "$TEST_IMAGE"
  [ $status -eq 0 ]

  docker wait "$cname"
  docker logs "$cname" >$BATS_TMPDIR/${cname}.log 2>&1
  run grep -F "Error" $BATS_TMPDIR/${cname}.log
  [ $status -eq 0 ]

  rm -rf "$temp_dir"
}

# bats test_tags=no_lambda
@test "docker-entrypoint: error on invalid init sql fails promptly with removal hint" {
  # https://github.com/dolthub/dolt/issues/12115
  cname="${TEST_PREFIX}bad-init-sql"

  setup_docker_initdb 01-bad.sql << 'EOF'
THIS IS INVALID SQL;
EOF

  run docker run -d --name "$cname" --mount "$INITDB_MOUNT" "$TEST_IMAGE"
  [ $status -eq 0 ]

  run docker wait "$cname"
  [ $status -eq 0 ]
  [ "$output" -eq 1 ]

  docker logs "$cname" > "$BATS_TMPDIR/${cname}.log" 2>&1
  run grep -F "syntax error" "$BATS_TMPDIR/${cname}.log"
  [ $status -eq 0 ]
  run grep -F "Remove this container with 'docker rm -f <container_name>' before retrying" "$BATS_TMPDIR/${cname}.log"
  [ $status -eq 0 ]
}

# bats test_tags=no_lambda
@test "docker-entrypoint: GRANT privileges in init script does not require CREATE USER" {
  # Customer error: "error on line 5 for query GRANT ALL PRIVILEGES ON *.* TO 'nautobot'@'%':
  #                  You are not allowed to create a user with GRANT"

  cname="${TEST_PREFIX}grant-init"

  local temp_dir="$BATS_TMPDIR/grant-init-$$"
  mkdir -p "$temp_dir"

  cat > "$temp_dir/01-correct-grants.sql" << 'EOF'
CREATE DATABASE IF NOT EXISTS nautobot_db;
GRANT ALL PRIVILEGES ON *.* TO 'nautobot'@'%';
FLUSH PRIVILEGES;
EOF

  run_container_with_port "$cname" "$PORT" -e DOLT_USER_HOST=% -e DOLT_USER=nautobot -e DOLT_PASSWORD=nautobotpass -v "$temp_dir:/docker-entrypoint-initdb.d"

  run docker run --rm --network host mysql:8.0 mysql -h 127.0.0.1 -P "$PORT" -u nautobot --password=nautobotpass -e "SHOW DATABASES;"
  [ $status -eq 0 ]
  [[ "$output" =~ "nautobot_db" ]] || false

  run docker run --rm --network host mysql:8.0 mysql -h 127.0.0.1 -P "$PORT" -u nautobot --password=nautobotpass -e "CREATE DATABASE nautobot_test; USE nautobot_test; CREATE TABLE test (id INT);"
  [ $status -eq 0 ]

  rm -rf "$temp_dir"
}

# bats test_tags=no_lambda
@test "docker-entrypoint: init sql file prints table contents to stdout" {
  cname="${TEST_PREFIX}plain-sql"
  temp_dir="$BATS_TMPDIR/plain-sql-$$"
  mkdir -p "$temp_dir"

  cat > "$temp_dir/01-init.sql" << 'EOF'
CREATE DATABASE IF NOT EXISTS plain_sql_db;
USE plain_sql_db;
CREATE TABLE users_table (id INT PRIMARY KEY, username VARCHAR(50), email VARCHAR(100));
INSERT INTO users_table VALUES (1, 'alice', 'alice@example.com');
INSERT INTO users_table VALUES (2, 'bob', 'bob@example.com');
SELECT * FROM users_table;
EOF

  run_container_with_port "$cname" "$PORT" -e DOLT_ROOT_HOST=% -v "$temp_dir:/docker-entrypoint-initdb.d"
  docker logs "$cname" >$BATS_TMPDIR/${cname}.log 2>&1

  run grep -F "| id | username | email             |" $BATS_TMPDIR/"${cname}".log
  [ "$status" -eq 0 ]

  run grep -F "| 1  | alice    | alice@example.com |" $BATS_TMPDIR/"${cname}".log
  [ "$status" -eq 0 ]

  run grep -F "| 2  | bob      | bob@example.com   |" $BATS_TMPDIR/"${cname}".log
  [ "$status" -eq 0 ]

  rm -rf "$temp_dir"
}

# bats test_tags=no_lambda
@test "docker-entrypoint: CREATE SCHEMA without database name" {
  # DBeaver creates schemas (databases) without specifying a database name
  cname="${TEST_PREFIX}create-schema"
  usr="testuser"
  pwd="testpass"

  run_container_with_port "$cname" "$PORT" \
    -e DOLT_ROOT_PASSWORD=rootpass \
    -e DOLT_ROOT_HOST=% \
    -e DOLT_USER="$usr" \
    -e DOLT_PASSWORD="$pwd"

  run docker exec "$cname" dolt -u "root" -p "rootpass" sql -q "CREATE SCHEMA dbeaver_test;"
  [ $status -eq 0 ]

  run docker exec "$cname" dolt -u "root" -p "rootpass" sql -q "SHOW DATABASES;"
  [ $status -eq 0 ]
  [[ "$output" =~ "dbeaver_test" ]] || false

  run docker exec "$cname" dolt -u "root" -p "rootpass" sql -q "USE dbeaver_test; CREATE TABLE test_table (id INT PRIMARY KEY, name VARCHAR(50));"
  [ $status -eq 0 ]

  run docker exec "$cname" dolt -u "root" -p "rootpass" sql -q "USE dbeaver_test; INSERT INTO test_table VALUES (1, 'test data');"
  [ $status -eq 0 ]

  run docker exec "$cname" dolt -u "root" -p "rootpass" sql -q "USE dbeaver_test; SELECT * FROM test_table;"
  [ $status -eq 0 ]
  [[ "$output" =~ "test data" ]] || false
}

# bats test_tags=no_lambda
@test "docker-entrypoint: latest binary build from dolt directory" {
  skip "this is way too flaky in CI and needs investigation into why/ how to stabilize"

  BATS_TEST_RETRIES=5 # GitHub ver. retrieval can sometimes return Not Found on CI, could be some form of rate limiting
  cname="${TEST_PREFIX}latest-docker"

  LATEST_IMAGE="dolt-entrypoint-latest:test"
  EXPECTED_VERSION=$(curl -s https://api.github.com/repos/dolthub/dolt/releases/latest | grep '"tag_name"' | cut -d'"' -f4 | sed 's/^v//')
  cd "$WORKSPACE_ROOT/dolt"
  docker build --no-cache -f docker/serverDockerfile --build-arg DOLT_VERSION=latest -t "$LATEST_IMAGE" .

  docker run -d --name "$cname" -e DOLT_ROOT_PASSWORD=rootpass -e DOLT_ROOT_HOST=% "$LATEST_IMAGE"
  wait_for_log "$cname" "Server ready. Accepting connections." 300
  wait_for_log "$cname" "Dolt init process done. Ready for connections." 300

  run docker exec "$cname" dolt version
  [ $status -eq 0 ]

  INSTALLED_VERSION=$(docker exec "$cname" dolt version | grep -o '[0-9]\+\.[0-9]\+\.[0-9]\+' | head -1)
  [ "$INSTALLED_VERSION" = "$EXPECTED_VERSION" ]

  run docker exec "$cname" dolt -u "root" -p "rootpass" sql -q "SHOW DATABASES;"
  [ $status -eq 0 ]

  docker rmi "$LATEST_IMAGE" >/dev/null 2>&1 || true
}

# bats test_tags=no_lambda
@test "docker-entrypoint: specific version binary build from dolt directory" {
  BATS_TEST_RETRIES=5
  cname="${TEST_PREFIX}specific-version"

  SPECIFIC_IMAGE="dolt-entrypoint-specific:test"
  SPECIFIC_VERSION="1.34.0"
  echo "Building Dolt from docker directory with specific version: $SPECIFIC_VERSION"
  cd "$WORKSPACE_ROOT/dolt"
  docker build --no-cache -f docker/serverDockerfile --build-arg DOLT_VERSION="$SPECIFIC_VERSION" -t "$SPECIFIC_IMAGE" .

  docker run -d --name "$cname" -e DOLT_ROOT_PASSWORD=rootpass -e DOLT_ROOT_HOST=% "$SPECIFIC_IMAGE"
  wait_for_log "$cname" "Server ready. Accepting connections." 300
  wait_for_log "$cname" "Dolt init process done. Ready for connections." 300

  run docker exec "$cname" dolt version
  [ $status -eq 0 ]

  INSTALLED_VERSION=$(docker exec "$cname" dolt version | grep -o '[0-9]\+\.[0-9]\+\.[0-9]\+' | head -1)
  [ "$INSTALLED_VERSION" = "$SPECIFIC_VERSION" ]

  run docker exec "$cname" dolt sql -q "SHOW DATABASES;"
  [ $status -eq 0 ]

  docker rmi "$SPECIFIC_IMAGE" >/dev/null 2>&1 || true
}

# bats test_tags=no_lambda
@test "docker-entrypoint: multiple server startups at the same time to confirm no race conditions" {
  cname="${TEST_PREFIX}multi"
  db="testdb"
  usr="testuser"
  pwd="testpass"

  # Start all containers at sequentially, this stresses the system and causes timing issues if
  # hardware resources are in use. The containers should still start correctly with the wait
  # logic in place.
  local pids=()
  for cycle in {1..40}; do
    db_name="${db}_${cycle}_$$"

    (
      docker run -d --name "$cname-$cycle" \
        -e DOLT_ROOT_PASSWORD=rootpass \
        -e DOLT_ROOT_HOST=% \
        -e DOLT_DATABASE="$db_name" \
        -e DOLT_USER="$usr" \
        -e DOLT_PASSWORD="$pwd" \
        "$TEST_IMAGE" >/dev/null 2>&1
    ) &
    pids+=($!)
  done

  for pid in "${pids[@]}"; do
    wait $pid
  done

  # Wait for all servers to be ready
  for cycle in {1..40}; do
    if ! wait_for_log "$cname-$cycle" "Server ready. Accepting connections." 30; then
      docker logs "$cname-$cycle"
      false
    fi

    if ! wait_for_log "$cname-$cycle" "Dolt init process done. Ready for connections." 30; then
      docker logs "$cname-$cycle"
      false
    fi
  done

  for cycle in {1..40}; do
    run docker logs "$cname-$cycle" 2>&1
    [ $status -eq 0 ]
    if echo "$output" | grep -i "ERROR" >/dev/null; then
      echo "$output"
      false
    fi
  done

  local stop_pids=()
  for cycle in {1..40}; do
    docker stop "$cname-$cycle" >/dev/null &
    stop_pids+=($!)
  done

  for pid in "${stop_pids[@]}"; do
    wait $pid
  done
}

# bats test_tags=no_lambda
@test "docker-entrypoint: demoted cluster standby restart with original DOLT environment" {
  # https://github.com/dolthub/dolt/issues/12115
  cname_a="${TEST_PREFIX}node-a"
  cname_b="${TEST_PREFIX}node-b"
  net="${TEST_PREFIX}cluster-net"

  docker network create "$net"

  setup_docker_node "$cname_a" primary node-b --network "$net" --network-alias node-a \
    -e DOLT_ROOT_PASSWORD=rootpw -e DOLT_DATABASE=mydb -e DOLT_USER=app -e DOLT_PASSWORD=apppw -e DOLT_USER_HOST=%
  setup_docker_node "$cname_b" standby node-a --network "$net" --network-alias node-b

  wait_for_server_ready "$cname_b" "SHOW DATABASES;" "mydb" 30000
  wait_for_server_ready "$cname_b" "SELECT User FROM mysql.user WHERE User='app';" "app" 30000

  docker exec "$cname_a" dolt sql -q "CALL dolt_assume_cluster_role('standby', 1);"
  docker exec "$cname_b" dolt sql -q "CALL dolt_assume_cluster_role('primary', 1);"

  local restart_ts_a
  restart_ts_a=$(date -u +"%Y-%m-%dT%H:%M:%S.%NZ")
  docker restart "$cname_a"

  wait_for_log "$cname_a" "Dolt init process done. Ready for connections." 30 --since "$restart_ts_a"

  run -0 docker inspect -f '{{.State.Running}} {{.State.ExitCode}}' "$cname_a"
  log_output_has "^true 0$"

  # TODO(#12127): Dolt CLI warns on persisted sqlserver.cluster.* config keys until whitelisted.
  run -0 docker exec "$cname_a" dolt sql -q "SELECT @@GLOBAL.dolt_cluster_role;" -r csv
  log_output_has "standby"

  run -0 docker exec "$cname_a" dolt sql -q "SELECT COUNT(*) FROM information_schema.schemata WHERE schema_name='mydb';" -r csv
  log_output_has "1"

  run -0 docker exec "$cname_a" dolt sql -q "SELECT User, Host FROM mysql.user WHERE User='app';" -r csv
  log_output_has "app"
}

# bats test_tags=no_lambda
@test "docker-entrypoint: bring up new replica after cluster is running" {
  # https://github.com/dolthub/dolt/issues/12115
  cname_a="${TEST_PREFIX}node-a"
  cname_b="${TEST_PREFIX}node-b"
  cname_c="${TEST_PREFIX}node-c"
  net="${TEST_PREFIX}cluster-net"

  docker network create "$net"

  # Primary configured to replicate to node-b and future replica node-c
  setup_docker_node "$cname_a" primary "${cname_b},${cname_c}" --network "$net" --network-alias "$cname_a" \
    -e DOLT_ROOT_PASSWORD=rootpw -e DOLT_DATABASE=mydb -e DOLT_USER=app -e DOLT_PASSWORD=apppw -e DOLT_USER_HOST=%

  # Standby node-b started with same cluster environment variables
  setup_docker_node "$cname_b" standby "$cname_a" --network "$net" --network-alias "$cname_b" \
    -e DOLT_ROOT_PASSWORD=rootpw -e DOLT_DATABASE=mydb -e DOLT_USER=app -e DOLT_PASSWORD=apppw -e DOLT_USER_HOST=%

  # Write initial data to primary
  docker exec "$cname_a" dolt sql -q "USE mydb; CREATE TABLE t (id INT PRIMARY KEY, val VARCHAR(50)); INSERT INTO t VALUES (1, 'initial');"

  # Confirm replication to node-b
  wait_for_server_ready "$cname_b" "SELECT val FROM mydb.t WHERE id=1;" "initial" 30000

  # Bring up brand new replica node-c while cluster is running, with same cluster environment variables
  setup_docker_node "$cname_c" standby "$cname_a" --network "$net" --network-alias "$cname_c" \
    -e DOLT_ROOT_PASSWORD=rootpw -e DOLT_DATABASE=mydb -e DOLT_USER=app -e DOLT_PASSWORD=apppw -e DOLT_USER_HOST=%

  # Write more data on primary
  docker exec "$cname_a" dolt sql -q "USE mydb; INSERT INTO t VALUES (2, 'replicated-to-c');"

  # Verify new replica node-c is running and has all replicated data
  run -0 docker inspect -f '{{.State.Running}} {{.State.ExitCode}}' "$cname_c"
  log_output_has "^true 0$"

  wait_for_server_ready "$cname_c" "SELECT val FROM mydb.t WHERE id=2;" "replicated-to-c" 30000

  run -0 docker exec "$cname_c" dolt sql -q "SELECT COUNT(*) FROM mydb.t;" -r csv
  log_output_has "2"

  run -0 docker exec "$cname_c" dolt sql -q "SELECT @@GLOBAL.dolt_cluster_role;" -r csv
  log_output_has "standby"

  wait_for_server_ready "$cname_c" "SELECT User FROM mysql.user WHERE User='app';" "app" 30000
}

# bats test_tags=no_lambda
@test "docker-entrypoint: completed initialization skips setup on restart" {
  # https://github.com/dolthub/dolt/issues/12115
  cname="${TEST_PREFIX}init-skip"
  cname_repl="${TEST_PREFIX}init-skip-repl"

  setup_docker_initdb 01-init.sql << 'EOF'
USE origdb;
CREATE TABLE runs (id INT PRIMARY KEY, message VARCHAR(50));
INSERT INTO runs VALUES (1, 'initial run');
EOF

  run_container "$cname" \
    -e DOLT_ROOT_PASSWORD=rootpass \
    -e DOLT_DATABASE=origdb \
    -e DOLT_USER=origuser \
    -e DOLT_PASSWORD=origpass \
    -e DOLT_USER_HOST=% \
    --mount "$INITDB_MOUNT"

  docker exec "$cname" test -f /var/lib/dolt/.init_completed

  docker stop "$cname" >/dev/null

  # Replacement container uses volumes from original with conflicting/new env vars.
  # If initialization ran, DOLT_USER=root would trigger immediate validation failure.
  run_container "$cname_repl" \
    --volumes-from "$cname" \
    -e DOLT_ROOT_PASSWORD=newrootpass \
    -e DOLT_ROOT_HOST=newhost \
    -e DOLT_DATABASE=newdb \
    -e DOLT_USER=root \
    -e DOLT_PASSWORD=newpass \
    --mount "$INITDB_MOUNT"

  run -0 docker inspect -f '{{.State.Running}} {{.State.ExitCode}}' "$cname_repl"
  log_output_has "^true 0$"

  # Original database and user preserved
  run -0 docker exec "$cname_repl" dolt sql -q "SELECT COUNT(*) FROM information_schema.schemata WHERE schema_name='origdb';" -r csv
  [ "$output" = $'COUNT(*)\n1' ]

  run -0 docker exec "$cname_repl" dolt sql -q "SELECT COUNT(*) FROM information_schema.schemata WHERE schema_name='newdb';" -r csv
  [ "$output" = $'COUNT(*)\n0' ]

  run -0 docker exec "$cname_repl" dolt sql -q "SELECT User, Host FROM mysql.user WHERE User='origuser';" -r csv
  [ "$output" = $'User,Host\noriguser,%' ]

  run -0 docker exec "$cname_repl" dolt sql -q "SELECT COUNT(*) FROM mysql.user WHERE User='root' AND Host='newhost';" -r csv
  [ "$output" = $'COUNT(*)\n0' ]

  # Init script did not re-run (runs table still has exactly 1 row)
  run -0 docker exec "$cname_repl" dolt sql -q "SELECT COUNT(*) FROM origdb.runs;" -r csv
  [ "$output" = $'COUNT(*)\n1' ]
}

# bats test_tags=no_lambda
@test "docker-entrypoint: failed initialization leaves marker absent and retries on restart" {
  # https://github.com/dolthub/dolt/issues/12115
  cname="${TEST_PREFIX}init-retry"

  setup_docker_initdb 01-fail.sh << 'EOF'
#!/bin/bash
echo "intentional init failure" >&2
exit 1
EOF

  docker run -d --name "$cname" --mount "$INITDB_MOUNT" "$TEST_IMAGE" >/dev/null

  run -0 timeout 30 docker wait "$cname"
  log_output_has "^1$"

  # Marker was not written because initialization failed.
  run -1 docker run --rm --volumes-from "$cname:ro" --entrypoint test "$TEST_IMAGE" -f /var/lib/dolt/.init_completed

  setup_docker_initdb 01-fail.sh << 'EOF'
#!/bin/bash
echo "successful init retry"
EOF

  local restart_ts
  restart_ts=$(date -u +"%Y-%m-%dT%H:%M:%S.%NZ")
  docker start "$cname" >/dev/null
  wait_for_log "$cname" "Dolt init process done. Ready for connections." 30 --since "$restart_ts"

  docker exec "$cname" test -f /var/lib/dolt/.init_completed
}


# bats test_tags=no_lambda
@test "docker-entrypoint: exec_mysql logs error to stderr on query failure" {
  # https://github.com/dolthub/dolt/issues/12115
  cname="${TEST_PREFIX}exec-mysql-err"

  docker run -d --name "$cname" \
    -e DOLT_ROOT_PASSWORD=rootpass \
    -e DOLT_USER=testuser \
    -e DOLT_PASSWORD=testpass \
    -e DOLT_USER_HOST="bad'host" \
    -e DOLT_SERVER_TIMEOUT=5 \
    "$TEST_IMAGE" >/dev/null

  run -0 timeout 30 docker wait "$cname"
  log_output_has "^1$"

  run -0 --separate-stderr docker logs "$cname"
  output="$stderr" log_output_has "\[Error\] \[Entrypoint\] Failed to create user 'testuser':"
  log_output_has "Remove this container with 'docker rm -f"
}

# bats test_tags=no_lambda
@test "docker-entrypoint: --help and --version exit without starting the server" {
  run timeout 60 docker run --rm -e DOLT_SERVER_TIMEOUT=10 "$TEST_IMAGE" --help
  [ $status -eq 0 ]
  [[ "$output" =~ "dolt sql-server - Start a MySQL-compatible server." ]] || false
  [[ ! "$output" =~ "Starting Dolt server" ]] || false

  run timeout 60 docker run --rm -e DOLT_SERVER_TIMEOUT=10 "$TEST_IMAGE" -h
  [ $status -eq 0 ]
  [[ "$output" =~ "dolt sql-server - Start a MySQL-compatible server." ]] || false

  run timeout 60 docker run --rm -e DOLT_SERVER_TIMEOUT=10 "$TEST_IMAGE" -help
  [ $status -eq 0 ]
  [[ "$output" =~ "dolt sql-server - Start a MySQL-compatible server." ]] || false

  run timeout 60 docker run --rm -e DOLT_SERVER_TIMEOUT=10 "$TEST_IMAGE" --version
  [ $status -eq 0 ]
  [[ "$output" =~ "dolt version" ]] || false
  [[ ! "$output" =~ "Starting Dolt server" ]] || false
}

# bats test_tags=no_lambda
@test "docker-entrypoint: non-flag arguments run as a command instead of the server" {
  run timeout 60 docker run --rm -e DOLT_SERVER_TIMEOUT=10 "$TEST_IMAGE" dolt version
  [ $status -eq 0 ]
  [[ "$output" =~ "dolt version" ]] || false
  [[ ! "$output" =~ "Starting Dolt server" ]] || false

  run timeout 60 docker run --rm "$TEST_IMAGE" sh -c 'echo entrypoint-passthrough'
  [ $status -eq 0 ]
  [[ "$output" =~ "entrypoint-passthrough" ]] || false
}
