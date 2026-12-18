#!/usr/bin/env bash
# Lance le traitement GraphX (Scala) dans spark-shell, sur le cluster, sans compilation.
#   depuis l'hote :      docker compose exec jupyter bash /opt/pedali/graphx/run_graphx.sh
#   (Git Bash Windows :  MSYS_NO_PATHCONV=1 docker compose exec jupyter bash /opt/pedali/graphx/run_graphx.sh)
set -euo pipefail
SRC=/opt/pedali/graphx/src/main/scala/PedaliGraphX.scala
RUN=/tmp/pedali_graphx_run.scala
{ cat "$SRC"; echo; echo 'PedaliGraphX.run(spark)'; echo 'System.exit(0)'; } > "$RUN"
exec spark-shell --name pedali-part6-graphx -i "$RUN" < /dev/null
