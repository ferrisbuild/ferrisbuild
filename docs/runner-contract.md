# Contrato del motor de runner (`crates/runner` y `ferris-runner`)

Este documento fija el contrato estable entregado por el Bloque 2 sobre el que
se construyen los clientes nativos de CI del Bloque 3 (`ferris-runner radicle`,
`ferris-runner gitlab` y `ferris-runner github`) sin duplicar lógica de HTTP,
reintentos, logs ni enmascarado de secretos.

## 1. Contrato HTTP de `/api/sandboxes`

### Creación (`POST /api/sandboxes`)

Campos aceptados en el cuerpo JSON:

| Campo | Tipo | Obligatorio | Semántica |
| ----- | ---- | ----------- | --------- |
| `job` | `string` | Sí | Nombre del job caliente (`JOB_NAME`, p. ej. `quality:build`) |
| `repo` | `string` | Sí | URL canónica del repositorio (`CI_PROJECT_URL`, selecciona el perfil caliente) |
| `ref` | `string` | Sí | Commit o referencia Git a hacer checkout |
| `run_id` | `string` | Sí | Valor de etiqueta K8s válido (≤ 63 chars), usado para adopción idempotente tras reinicio |
| `ttl_secs` | `u64` | No | TTL del pod (`activeDeadlineSeconds`), por defecto `run_timeout + 600 s` |
| `command` | `string[]` | No | 1–64 argumentos; su presencia activa modo **run** (sin `readinessProbe`, fin con `exit_code`) |
| `git_url` | `string` | No | Origen alterno para `git fetch` (`git://` o `https://`) sin credenciales |
| `pool` | `string` | No | Pool nombrado de `FERRIS_SANDBOX_POOLS` (solo runs; por defecto `"default"`; `400` en agente o desconocido; `403` si el llamante no está en `allowed_owners`) |
| `resources` | `{"cpu"?, "memory"?}` | No | Peticiones de CPU/RAM acotadas por los límites del pool (solo runs; `400` en agente o fuera de rango) |
| `env` | `Record<string, string>` | No | Hasta 64 variables no secretas (≤ 32 KiB/valor, ≤ 256 KiB combinados con `secrets`; nombres POSIX; bloquea reservadas y `AgentOnly`) |
| `secrets` | `Record<string, string>` | No | Hasta 64 secretos efímeros materializados en `Secret` `<pod-name>-env` con `secretKeyRef` + `ownerReferences`; nunca devueltos ni logueados |

Respuestas:

- `201 Created`: objeto `Sandbox` (`id`, `state`, `endpoint`, `node`, `job`, `ref`, `run_id`, `owner`, `expires_at`, `reason`, `cause`, `run`, `exit_code`, `started_at`, `finished_at`, `pool`).
- `400 Bad Request`: validación de entrada, `pool`/`resources` en modo agente o variables prohibidas.
- `403 Forbidden`: falta de rol `FERRIS_SANDBOX_ROLE` o llamante fuera de `allowed_owners` del pool.
- `429 Too Many Requests`: cabecera `Retry-After: 5` y JSON `{"error": "...", "scope": "global"|"owner"|"mode"|"pool", "limit": N}`.

### Consulta, listado y cancelación

- `GET /api/sandboxes?run_id=<id>[&pool=<name>]`: devuelve los sandboxes visibles para el llamante.
- `GET /api/sandboxes/{id}`: devuelve `200 OK` o `404 Not Found` (también para sandboxes de otro propietario).
- `DELETE /api/sandboxes/{id}`: devuelve `204 No Content`, marca `ferrisrbe.dev/cancelled`, borra el pod y emite `DELETE /secrets/<id>-env`.

### Logs (`GET /api/sandboxes/{id}/log`)

- **Snapshot / incremental (`follow=false`):** acepta `?offset=<u64>`.
  - En `Pending`: `200 OK` con cuerpo vacío y cabeceras `X-Log-Offset: 0`, `X-Log-Truncated: false`, `X-Sandbox-State: pending`.
  - Iniciado o terminado: `&body[offset..]` sobre los primeros 10 MiB (`LOG_LIMIT_BYTES`), con `X-Log-Offset: <len>`, `X-Log-Truncated: true|false` y `X-Sandbox-State`.
- **Streaming en vivo (`follow=true`):** acepta `&since_time=<RFC3339>` y `&timestamps=true|false`.
  - Montado fuera del `TimeoutLayer` de 300 s, sin `limitBytes`, servido por `Kube::stream_text` sin timeout total de cuerpo.
  - En `Pending`: `409 Conflict`, `Retry-After: 2` y JSON `{"error": "container has not started yet", "state": "pending"}`.

## 2. Contrato del crate compartido `rbe_runner` (`//crates/runner`)

Ubicado en `bazel/rbe/crates/runner` (`crate_name = "rbe_runner"`). Mantiene
cero dependencias privilegiadas o de servidor (`criu`, `bubblewrap`, `nix`,
`dm-thin`, `nbd`, `//crates/{kube,storage,sandbox,server,worker}`, ni
`@rbe_crates//:libc` directo), verificado en cada build por el test de regresión
`dependency_tests::runner_has_no_privileged_or_criu_dependencies` sobre
`genquery(//crates/runner:runner_deps_graph)`.

### Autenticación (`Auth`)

- `Auth::None`: sin cabecera `Authorization` (stack local).
- `Auth::Bearer(String)`: token estático Bearer (redactado en `Debug`).
- `Auth::ClientCredentials { token_url, client_id, client_secret }`: OAuth 2.0
  `client_credentials` con caché de token y refresco único automático ante `401`
  (`client_secret` redactado en `Debug`).

### Cliente (`SandboxClient` y `ClientConfig`)

- `ClientConfig::new(api, auth)` provee tiempos de producción (`max_runs = 4`,
  `request_timeout = 60 s`, `poll = 5 s`, `full_backoff = (10 s, 120 s)`,
  `outage_backoff = (1 s, 15 s)`, `outage = 120 s`, `stopping = 60 s`,
  `attempt_waits = [15 s, 60 s]`), todos sobreescribibles en tests.
- Métodos principales:
  - `create(&self, request: &RunRequest, deadline: Instant) -> Result<String>`: reintenta `429` respetando `Retry-After` hasta `deadline` y consulta `existing` tras caídas transitorias para no duplicar pods.
  - `get(&self, id: &str) -> Result<Option<SandboxInfo>>`
  - `list(&self, run_id: Option<&str>) -> Result<Vec<SandboxInfo>>`
  - `existing(&self, run_id: &str) -> Result<Option<String>>`: prioriza sandboxes activos sobre terminados y desempata por `expires_at` más tardío.
  - `delete(&self, id: &str) -> Result<()>` (idempotente ante `404`).
  - `log_tail(&self, id: &str, lines: usize) -> Result<String>`
  - `log_chunk(&self, id: &str, offset: u64) -> Result<LogChunk>`
  - `follow_log(&self, id: &str, since_time: Option<&str>, timestamps: bool) -> Result<LogStream>` y `follow_log_cancellable(...)`: usa un `reqwest::Client` dedicado sin timeout total de cuerpo, reintenta `409 Conflict` respetando `Retry-After` y propaga `CancelToken`.

### Orquestador (`RunSpec`, `RunExecutor`, `CancelToken`, `RunObserver`)

- `RunSpec` describe una ejecución agnóstica de forja (`name`, `suffix`, `job`,
  `repo`, `git_ref`, `git_url`, `command`, `ttl_secs`, `pool`, `resources`,
  `env`, `secrets`, `retry: Retry`), redacta `secrets` en `Debug` y genera
  `id(attempt)` determinista (FNV-1a, ≤ 63 chars válido como label K8s).
- `RunExecutor::run(&self, spec: &RunSpec, timeouts: Timeouts, cancel: CancelToken, observer: &dyn RunObserver) -> Ended`:
  - Adquiere permiso del `Semaphore` (`max_runs`) y lo libera durante las esperas entre reintentos.
  - Adopta el último intento activo/existente (`latest`, propagando `cancel`) tras un reinicio del proceso.
  - Reintenta interrupciones de infraestructura (`evicted`, `node_lost`, `lost`) hasta `ATTEMPTS` (3) según `Retry::{Infra, BeforeStart, Never}`. Distingue `"started_at"` ausente (asume conservadoramente iniciado) de `"started_at": null` (no iniciado).
  - Propaga `CancelToken` a la espera de permiso, búsqueda inicial, creación, polling y stream de logs, enviando `DELETE /api/sandboxes/{id}` y terminando en `Outcome::Cancelled` sin reintentar.
  - Si `observer.wants_logs()` devuelve `true`, abre `follow_log_cancellable(..., timestamps = true)` en paralelo al polling: elimina el prefijo RFC 3339, compara instantes reales (`chrono::DateTime<Utc>`) para reconectar con `since_time` sin duplicados ni pérdida sub-segundo, limpia el búfer parcial en cortes a mitad de línea y sale con prontitud si el pod falla en `Pending`.
  - Enmascara automáticamente todos los chunks en vivo y `Outcome::Failed::log_tail` con `SecretMasker::with_variants(request.secrets.values())`.

### Enmascarado streaming (`SecretMasker`)

- `SecretMasker::new` / `SecretMasker::with_variants` (raw + URL percent-encoded
  + base64 estándar), `add_secret`, `add_secret_with_variants`, `push(&mut self,
  chunk: &[u8]) -> Vec<u8>` y `finish(&mut self) -> Vec<u8>`.
- Retiene sufijos que sean prefijo propio de algún secreto hasta completar el
  patrón más largo o divergir, reemplazando coincidencias por `MASK`
  (`b"[MASKED]"`). Su `Debug` solo muestra `pattern_count` y `pending_len`.

## 3. Frontera de privilegios e imagen OCI de cliente

- En `bazel/rbe/src/snapshot/main.rs` (`//:ferris-runner`), el módulo
  `client_adapters` reserva los subcomandos no privilegiados
  `radicle`, `gitlab` y `github` sobre `rbe_runner`, completamente separados de
  los subcomandos privilegiados de nodo/pod (`checkpoint`, `resume`, `unpack`,
  `produce`, `job-warm`, `prefetch`, `nbd-daemon`, `nbd-ctl`, `volume`).
- Imagen OCI publicada: `ghcr.io/ferrisbuild/ferris-runner-client` (multi-plataforma `linux/amd64` y `linux/arm64`).
- Targets OCI no privilegiados en `bazel/rbe/oci/BUILD.bazel`:
  - `//oci:runner-client.arm64.image` (`@rbe_debian_bookworm_slim_linux_arm64_v8`)
  - `//oci:runner-client.amd64.image` (`@rbe_debian_bookworm_slim_linux_amd64`)
  - `//oci:runner-client.image.multiplatform` y `//oci:runner-client.image.multiplatform.release`
  - `//oci:runner-client.image.push` (`ghcr.io/ferrisbuild/ferris-runner-client`)
  - Configuración: `user = "65534:65534"` (`nobody`), `entrypoint = ["/app/ferris-runner"]`, capa mínima con `/app/ferris-runner` y raíces TLS Mozilla embebidas vía `//:tls_roots`, sin `criu`, `bwrap` ni `dm-thin`.
  - Despliegue esperado en los pods de cliente del Bloque 3:
    `runAsNonRoot: true`, `runAsUser: 65534`, `allowPrivilegeEscalation: false`,
    `readOnlyRootFilesystem: true`, `capabilities.drop: ["ALL"]`.

## 4. Cómo añadir un adaptador de forja en el Bloque 3

1. Implementar el cliente HTTP de la forja en un crate puro bajo `bazel/rbe/crates/<forja>` (sin dependencias privilegiadas).
2. Mapear cada job de la forja a un `rbe_runner::RunSpec` (pasando `pool`, `resources`, `env`, `secrets` y `retry`) y ejecutarlo mediante `RunExecutor::run` con un `CancelToken` ligado a la cancelación de la forja.
3. Implementar `RunObserver` con `wants_logs() -> true` para enviar los chunks ya enmascarados a la forja (`PATCH trace` en GitLab, logs de check/run en GitHub) y registrar secretos adicionales específicos de la forja en `SecretMasker` si aparecen fuera de `RunSpec::secrets`.
4. Conectar el subcomando correspondiente en `bazel/rbe/src/snapshot/client_adapters.rs` y desplegarlo con `ghcr.io/ferrisbuild/ferris-runner-client` (`//oci:runner-client.{arm64,amd64}.image`) y su propia cuota en `sandboxes.quotas`.
