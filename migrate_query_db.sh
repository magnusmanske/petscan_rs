#!/bin/sh
# Runs the PSID-store copy as a Toolforge job (Procfile process type
# `migrate-psid`). The job needs --mount=all so $TOOL_DATA_DIR and the cnfs
# exist.
#
#   toolforge jobs run migrate-psid \
#     --image tool-petscan/tool-petscan:latest \
#     --command "migrate-psid --create" \
#     --mount=all --filelog
#
# The first run uses --create; later runs (including the final delta) omit it.
# Extra arguments are passed to migrate_query_db.
#
# Credentials:
#   old account: $TOOL_DATA_DIR/s51156.my.cnf (copy it there, without local or
#                [tunnels]; ToolsDB resolves directly on Toolforge)
#   new account: $TOOL_DATA_DIR/replica.my.cnf (the tool's own credentials)
# Override with OLD_CNF / NEW_CNF / OLD_SCHEMA / NEW_SCHEMA.

set -eu

script_dir=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
data_dir=${TOOL_DATA_DIR:-/data/project/petscan}
old_cnf=${OLD_CNF:-$data_dir/s51156.my.cnf}
new_cnf=${NEW_CNF:-$data_dir/replica.my.cnf}
old_schema=${OLD_SCHEMA:-s51156__petscan}
new_schema=${NEW_SCHEMA:-s58303__petscan}

for cnf in "$old_cnf" "$new_cnf"; do
	if [ ! -r "$cnf" ]; then
		echo "error: cannot read $cnf (copy it to the tool home; is --mount=all set?)" >&2
		exit 1
	fi
	# A cnf copied from a local checkout has local=true and [tunnels]; on
	# Toolforge that would send the connection to 127.0.0.1 instead of ToolsDB.
	if grep -Eqi "^[[:space:]]*local[[:space:]]*=[[:space:]]*['\"]?(true|1|yes|on)['\"]?[[:space:]]*$" "$cnf"; then
		echo "error: $cnf sets local=true; remove local= and [tunnels] for Toolforge" >&2
		exit 1
	fi
done

bin="$script_dir/target/release/migrate_query_db"
if [ ! -x "$bin" ]; then
	echo "error: $bin is missing; the build must run cargo build --release for all bins" >&2
	exit 1
fi

exec "$bin" \
	--old-cnf "$old_cnf" --old-schema "$old_schema" \
	--new-cnf "$new_cnf" --new-schema "$new_schema" \
	"$@"
