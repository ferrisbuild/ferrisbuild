# Sandboxes de agentes y ejecuciones de CI

Un harness de agente (`tools/coder`) o un adaptador de CI (`ferris-ci`,
`ferris-runner`) pide a FerrisBuild un sandbox: un pod efímero en un nodo de CI
que carga la imagen caliente de un job (`ferris-runner job-warm`) y arranca con
el servidor de Bazel ya restaurado por CRIU. En un nodo de CI con la imagen
precargada, el pod arranca en ~1 s y `job-warm` tarda 3–4 s, de modo que el
primer `bazel build` responde unos 5 s después de la petición.

Desactivado salvo que `FERRIS_SANDBOX_POD_TEMPLATE` apunte a una plantilla de
pod (`crates/sandbox/src/sandbox.rs`).

## API HTTP

| Llamada | Respuesta |
| ------- | --------- |
| `POST /api/sandboxes` con `{"job", "repo", "ref", "run_id", "ttl_secs"?, "command"?, "git_url"?, "pool"?, "resources"?, "env"?, "secrets"?}` | `201 Created` y el sandbox (incluye `pool` cuando aplica; nunca devuelve `env` ni `secrets`); `400` si la petición no es válida o viola restricciones de seguridad; `403` si el rol o `allowed_owners` del pool rechaza al llamante; `429` con `Retry-After` y JSON `{"error", "scope", "limit"}` al alcanzar `FERRIS_SANDBOX_MAX` o `FERRIS_SANDBOX_QUOTAS` |
| `GET /api/sandboxes[?run_id=...][&pool=...]` | Los sandboxes del llamante (todos para un operador), filtrables por `run_id` y/o `pool`; `400` si `run_id` o `pool` no son valores de label válidos |
| `GET /api/sandboxes/{id}` | El sandbox: `state` (`pending`, `warming`, `ready`, `stopping`, `succeeded` solo en runs, o `failed`), `endpoint` (`http://<pod IP>:<FERRIS_SANDBOX_PORT>` cuando está `ready`), `node`, `pool`, `reason`, `run`, `started_at`, `exit_code`, `finished_at` y `cause` |
| `GET /api/sandboxes/{id}/log[?offset=<u64>][&follow=true][&since_time=<RFC3339>][&timestamps=true\|false]` | Salida del contenedor principal en modo snapshot/incremental (`follow=false`, primeros 10 MiB con `X-Log-Offset`, `X-Log-Truncated` y `X-Sandbox-State`) o streaming en vivo (`follow=true`, sin `limitBytes`, fuera del `TimeoutLayer` de 300 s; `409 Conflict` con `Retry-After: 2` mientras el contenedor sigue en `Pending`) |
| `DELETE /api/sandboxes/{id}` | `204 No Content` (elimina el pod y, de forma determinista, su `Secret` efímero `<pod-name>-env`) |

Un sandbox de agente queda `ready` cuando pasa la `readinessProbe` de la
plantilla. Cualquier pod sin el label de sandbox devuelve `404`.

## Origen del código

`repo` identifica el repositorio tal como lo nombra CI (`CI_PROJECT_URL`,
`https://`): selecciona el perfil caliente y la generación con la que arranca
el pod. Si se pasa `git_url` (`git://` o `https://`), `sandbox.sh` obtiene `ref`
y `main` desde ahí sin credenciales y lo configura como `origin` (por ejemplo,
el git-daemon de Radicle en
`git://radicle-ci.radicle.svc.cluster.local/<rid>`). Sin `git_url`, el pod
clona `repo` usando el token de solo lectura de los productores.

## Ejecuciones (`command`) y diagnósticos (`cause`)

Una petición con `command` (1–64 argumentos) es un **run** (un job de CI): el
primer contenedor recibe `command` como `args` y pierde la `readinessProbe` de
la plantilla, por lo que `sandbox.sh` restaura la imagen caliente y ejecuta
`exec "$@"`, quedando el run en `ready` mientras corre. Al terminar el comando,
el pod acaba en `succeeded` (exit 0) o `failed` (con `exit_code`). Un pod de
agente que termina queda siempre en `failed`.

`cause` indica por qué acabó o está parando un run:

| `cause`       | Motivo |
| ------------- | ------ |
| `command`     | El contenedor terminó por sí mismo con su `exit_code` |
| `evicted`     | El clúster desalojó o expulsó el pod (eviction, preemption, presión de memoria/disco o apagado de kubelet) |
| `node_lost`   | El nodo desapareció o dejó de reportar |
| `oom`         | Terminado por superar su límite de memoria |
| `deadline`    | Excedió su `activeDeadlineSeconds` (`ttl_secs`) |
| `start_error` | El contenedor no pudo arrancar |
| `cancelled`   | Se invocó `DELETE /api/sandboxes/{id}` |

Prevalece lo ocurrido primero según `finishedAt`, la condición `DisruptionTarget`
y la anotación `ferrisrbe.dev/cancelled`. El líder conserva un run terminado
durante `FERRIS_SANDBOX_RUN_RETENTION_SECS` (600 s por defecto) para que el
cliente lea `exit_code` y `/log`.

## Logs en vivo e incrementales

- **Modo snapshot / incremental (`follow=false`, por defecto):** lee hasta
  `LOG_LIMIT_BYTES` (10 MiB desde el inicio del archivo de log del contenedor) y
  devuelve `&body[offset..]` con `X-Log-Offset: <len>`,
  `X-Log-Truncated: true|false` (`true` si `len >= 10 MiB` o si `offset > len`,
  devolviendo cuerpo vacío en este último caso) y `X-Sandbox-State`. Si el
  contenedor sigue en `Pending`, responde `200 OK` vacío con `X-Log-Offset: 0`,
  `X-Log-Truncated: false` y `X-Sandbox-State: pending`.
- **Modo streaming (`follow=true`):** servido por `Kube::stream_text` sin
  timeout total de cuerpo y montado fuera del `TimeoutLayer` de 300 s (con
  `auth_middleware` y `CatchPanicLayer`), sin `limitBytes`. Mientras el
  contenedor está en `Pending`, devuelve `409 Conflict` con
  `{"error": "container has not started yet", "state": "pending"}` y
  `Retry-After: 2`. Acepta `since_time` (RFC 3339) y `timestamps=true|false`
  para reanudar sin pérdida tras reconexiones o failovers.

## Afinidad blanda por imagen caliente

El `prefetch` publica en los nodos etiquetas `ferrisrbe.dev/warm-<16-hex>=1`
(16 dígitos hex del SHA-256 del nombre de la imagen, vía
`rbe_core::warm_protocol::warm_image_label`): tras `Stage::First` añade las
etiquetas sin podar y tras `Stage::All` publica todas las vigentes y poda las
obsoletas con `null`.

En `POST /api/sandboxes`, el servidor resuelve en best-effort la imagen caliente
correspondiente a `(job, repo)` respetando el aislamiento de tenants del
llamante (`caller.sees(tenant)`) e inyecta una regla
`preferredDuringSchedulingIgnoredDuringExecution` (peso `100`) sobre
`ferrisrbe.dev/warm-<16-hex>=1` preservando cualquier `spec.affinity` de la
plantilla. Si ningún nodo tiene la etiqueta o no hay imagen publicada, el pod se
programa igualmente sin bloquearse.

## Pools nombrados y recursos CPU/RAM

Los runs pueden seleccionar un pool nombrado con `pool` (por defecto
`"default"`) y ajustar `resources: {"cpu": "...", "memory": "..."}` dentro de
los límites configurados en el pool. En modo agente (`command: None`), `pool` y
`resources` se rechazan con `400 Bad Request`.

Los pools se configuran mediante `FERRIS_SANDBOX_POOLS` (JSON inline o ruta a
archivo JSON, o `sandboxes.pools` en el chart Helm) con `#[serde(deny_unknown_fields)]`:

- `node_selector`: mapa de etiquetas de nodo que sustituye al de la plantilla si no está vacío.
- `tolerations`: lista de claves de taint toleradas con efecto `NoSchedule`.
- `labels`: etiquetas adicionales (nunca sobreescriben `app.kubernetes.io/component`, `ferrisrbe.dev/run` ni `ferrisrbe.dev/pool`).
- `cpu_request`, `cpu_limit`, `memory_request`, `memory_limit`: cantidades de Kubernetes que fijan los valores por defecto y techos máximos que puede pedir el run.
- `allowed_owners`: lista de `Principal.name` o `"*"` autorizados en ese pool (vacío permite cualquier llamante con rol de sandbox; los operadores siempre pueden; un llamante no autorizado recibe `403 Forbidden`).

Por compatibilidad hacia atrás, las variables `FERRIS_SANDBOX_RUN_NODE_SELECTOR`,
`FERRIS_SANDBOX_RUN_TOLERATIONS`, `FERRIS_SANDBOX_RUN_LABELS`,
`FERRIS_SANDBOX_RUN_MEMORY` y `FERRIS_SANDBOX_RUN_CPU` siembran el pool
`"default"` cuando no se define en `FERRIS_SANDBOX_POOLS`.

## Variables `env` y `secrets` efímeros

Las peticiones pueden pasar `env` (variables no secretas) y `secrets` (valores
sensibles) con hasta 64 entradas cada uno, 32 KiB por valor y 256 KiB totales
combinados. El servidor rechaza con `400 Bad Request`:

- nombres no POSIX (`[A-Za-z_][A-Za-z0-9_]*`), valores con byte nulo (`\0`) o colisiones entre `env` y `secrets`;
- variables declaradas en `ferrisrbe.dev/agent-only` de la plantilla (por defecto `OPENCODE_*`, `VIOLET_API_KEY`);
- variables reservadas o peligrosas en contenedores privilegiados: `JOB_NAME`,
  `REPO_URL`, `CI_JOB_NAME`, `CI_PROJECT_URL`, `FERRIS_*`, `RBE_*`, `PATH`,
  `HOME`, `USER`, `SHELL`, `LD_*`, `POD_*`, `KUBERNETES_*`, `HTTP_PROXY`,
  `HTTPS_PROXY`, `ALL_PROXY`, `NO_PROXY` (y variantes en minúsculas),
  `SSL_CERT_*`, `REQUESTS_CA_BUNDLE`, `CURL_CA_BUNDLE`, `GIT_CONFIG_*`,
  `GIT_SSH_COMMAND`, `GIT_EXEC_PATH`, `GIT_ASKPASS`, `BASH_ENV`, `ENV`,
  `PROMPT_COMMAND`.

Cuando `secrets` no está vacío, el servidor genera un nombre determinista
`ferris-sandbox-<16-hex>` y ejecuta en secuencia atómica con rollback:

1. `POST /api/v1/namespaces/{ns}/secrets` crea `<pod-name>-env` (`type: Opaque`).
2. `POST /api/v1/namespaces/{ns}/pods` crea `<pod-name>` inyectando cada clave vía `valueFrom.secretKeyRef` (si falla, borra el `Secret`).
3. `PATCH /api/v1/namespaces/{ns}/secrets/<pod-name>-env` añade `metadata.ownerReferences` hacia el pod (`controller: true`, `blockOwnerDeletion: false`; si falla, borra pod y `Secret`).

Al eliminar o reapear el pod, se emite además `DELETE /secrets/<pod-name>-env`
(ignorando `404`). El `Role` del líder solo solicita
`secrets: [create, patch, delete]` — nunca `get` ni `list` — evitando exponer
otros secretos del namespace.

## Cuotas, autorización y métricas

Solo un token OIDC cuyo rol incluya `FERRIS_SANDBOX_ROLE` puede llamar a
`/api/sandboxes` (`403` en caso contrario), y solo ve sus propios sandboxes
(`404` para los de otros propietarios; los operadores con
`FERRIS_TENANT_OPERATOR_ROLE` ven todos). Con `FERRIS_AUTH_ENABLED` desactivado
(stack local), los endpoints quedan abiertos.

Bajo el techo global `FERRIS_SANDBOX_MAX`, `FERRIS_SANDBOX_QUOTAS` (o
`sandboxes.quotas` en Helm) fija techos adicionales evaluados bajo el mismo
mutex de creación (sin inanición entre agentes y runs de CI):

- `owner:<principal>=N` (prevalece sobre el comodín `owner:*=N`),
- `mode:agent=N` y `mode:run=N`,
- `pool:<nombre>=N`.

Todo rechazo de cuota responde `429 Too Many Requests`, cabecera `Retry-After: 5`
y JSON `{"error": "...", "scope": "global"|"owner"|"mode"|"pool", "limit": N}`.

Métricas Prometheus expuestas por el servidor (cardinalidad acotada, sin
etiqueta `owner`):

- `rbe_sandboxes_active{mode,pool,state}` (gauge),
- `rbe_sandbox_creations_total{mode,pool}` (counter),
- `rbe_sandbox_rejections_total{reason}` (counter: `quota_global`, `quota_owner`, `quota_mode`, `quota_pool`).

## Tiempo de vida y plantilla

Cada pod lleva su TTL (`ttl_secs`, acotado entre 60 s y
`FERRIS_SANDBOX_MAX_TTL_SECS`, por defecto `FERRIS_SANDBOX_DEFAULT_TTL_SECS`)
como `activeDeadlineSeconds`. El líder limpia cada minuto los sandboxes
terminados una vez superada la retención.

La plantilla es un `v1` Pod en JSON leído en cada petición. El servidor añade
nombre determinista (`ferris-sandbox-<16-hex>`), etiquetas
`app.kubernetes.io/component=agent-sandbox`, `ferrisrbe.dev/run` y (en runs)
`ferrisrbe.dev/pool`, anotaciones `ferrisrbe.dev/job`, `ref`, `owner` y
`expires-at`, `restartPolicy: Never`, `activeDeadlineSeconds`, afinidad blanda
por imagen caliente y las variables base (`JOB_NAME`, `REPO_URL`,
`FERRIS_SANDBOX_REF`, `FERRIS_SANDBOX_RUN` y opcionalmente
`FERRIS_SANDBOX_GIT_URL`). Los runs retiran volúmenes y variables declarados en
`ferrisrbe.dev/agent-only`.

## Bazel dentro de un sandbox

El servidor restaurado responde en caliente solo cuando las opciones coinciden
con las usadas al generar la imagen:

- Ejecutar siempre `bazel --output_base=$HOME/.cache/bazel/_bazel_podman/build <verbo> --config=rbe` (~2–4 s en `main`; sin `--config=rbe` descarta el análisis y tarda ~108 s).
- `run --config=rbe` (`//:format`, `//:gazelle`) reutiliza el mismo servidor; un `output_base` distinto arranca en frío (~95 s).

Para el contrato exacto que consumen los clientes nativos de CI del Bloque 3,
consultar [runner-contract.md](runner-contract.md).
