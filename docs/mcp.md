# FerrisBuild MCP

FerrisBuild expone un servidor MCP en `/mcp`, en su puerto HTTP: 20 herramientas
read-only sobre los datos de builds (`rbe_builds`, `rbe_build`,
`rbe_build_events`, `rbe_build_log`, `rbe_build_profile`, `rbe_build_misses`,
`rbe_build_targets`, `rbe_build_inputs`, `rbe_targets`, `rbe_target_history`,
`rbe_tests`, `rbe_test_history`, `rbe_workers`, `rbe_externals`, `rbe_stats`,
`rbe_metrics`, `rbe_blob`, `rbe_prometheus`, `rbe_warm_profiles`,
`rbe_report`). El transporte es streamable HTTP, sin estado, con respuestas
JSON.

`rbe_metrics` muestra los contadores del proceso actual, que se reinician con
él. `rbe_prometheus` ejecuta PromQL contra el Prometheus del clúster
(`FERRIS_PROMETHEUS_URL`), que conserva su historia: espera p90 de cola durante
una semana u operaciones canceladas por día.

`rbe_report` calcula el reporte de factura antes/después con la unidad
`bazel_invocation`, las mismas fórmulas de la CLI y la visibilidad por tenant.
Si `node_groups` está vacío y el llamante tiene visibilidad de plataforma, lee
uso y tipos de nodos de Prometheus (y aplica `FERRIS_NODE_HOURLY_RATES` si está
configurada); un llamante acotado a tenants no consulta la flota. La guía
[roi.md](roi.md) documenta ventanas, tarifas, alcance y reconciliación.

`rbe_warm_profiles` (también `GET /api/warm-profiles`) agrupa los builds de CI
de una ventana en servidores Bazel que conviene mantener calientes:
invocaciones que un mismo servidor restaurado atiende porque comparten binario,
workspace, opciones de arranque y todas las opciones que moldean el análisis.
Cada perfil incluye lo que un productor repite para calentarlo y su estimación
de builds por job, distinguidos por `JOB_NAME`
(`--build_metadata=JOB_NAME=<job>`); los builds sin esa metadata no son jobs.

Con `FERRIS_AUTH_ENABLED=true`, toda petición necesita `Authorization: Bearer
<token>`: un JWT del emisor OIDC (de un cliente de
`FERRIS_AUTH_ALLOWED_CLIENTS`, si está configurado) o uno de
`FERRIS_AUTH_STATIC_TOKENS`. El servidor también rechaza cualquier `Host` que
no sea `localhost`, `127.0.0.1`, `::1` o `FERRIS_MCP_ALLOWED_HOSTS` (el host
público, como `ferris.example.com`), y toda petición con header `Origin`, así
una página web no puede llamarlo. Un usuario autenticado también necesita el
grupo de `FERRIS_AUTH_REQUIRED_GROUP` (el de operadores, por ejemplo). Con
tenancy activado ([tenancy.md](tenancy.md)), `rbe_workers`, `rbe_externals`,
`rbe_metrics` y `rbe_prometheus` solo responden a operadores; las demás
herramientas solo muestran los tenants del llamante.

La API REST bajo `/api` no tiene herramienta MCP para los endpoints de imágenes
calientes (`POST /api/cas/urls`, `POST /api/warm-leases`,
`GET /api/warm-images`, ver [snapshot.md](snapshot.md)), para
`GET /api/builds/<id>/timeline`, para el stream en vivo `GET /api/ws` de la UI
ni para `GET /api/health`.

## Formas de acceso

| Desde                           | Cómo                                                          | Credencial                                                        |
| ------------------------------- | ------------------------------------------------------------- | ----------------------------------------------------------------- |
| Laptop (recomendado)            | `~/.ferris/bin/ferris-cli mcp`, servidor stdio local          | tu login OIDC, renovado por `ferris-cli`; exige el grupo requerido |
| Laptop con acceso al clúster    | `http://localhost:18080/mcp` con `ferris-cli connect` activo | la misma, inyectada por el proxy                                   |
| Cualquier otro entorno headless | `https://ferris.example.com/mcp`                              | `Authorization: Bearer` con un token estático                      |

`ferris-cli mcp` no necesita credenciales del clúster ni un proceso permanente:
el cliente lo arranca y reenvía cada mensaje a `https://<host público>/mcp`
con tu token. Esa URL es la `FERRIS_MCP_URL` que vio `ferris-cli install`,
guardada en `~/.ferris/config.json`; la variable de entorno del cliente tiene
prioridad y, si falta ambas, `ferris-cli mcp` falla nombrándola. El token es
el offline de `ferris-cli login`: está ligado a ti, nunca queda en la config
del cliente y sobrevive días de inactividad.

## Claude Code

```bash
claude mcp add --scope user rbe -- ~/.ferris/bin/ferris-cli mcp
```

`claude mcp list` muestra `rbe: ... - ✔ Connected` cuando funciona. Las
herramientas se cargan al iniciar la sesión. Con `ferris-cli connect` activo,
también funciona el transporte HTTP:
`claude mcp add --transport http --scope user rbe http://localhost:18080/mcp`.

## opencode

Archivo `~/.config/opencode/opencode.jsonc`:

```jsonc
{
  "mcp": {
    "rbe": {
      "type": "local",
      "command": ["/Users/<you>/.ferris/bin/ferris-cli", "mcp"],
      "enabled": true,
    },
  },
}
```

El cliente `remote` de opencode ha fallado el handshake con este servidor (la
causa aún no está investigada); el servidor local lo evita.

## Cualquier otro cliente

Un cliente stdio ejecuta `~/.ferris/bin/ferris-cli mcp` como comando. Un
cliente streamable HTTP usa `https://<host público>/mcp` y un header
`Authorization` con un token estático.

## Comprobar el endpoint

```bash
curl -s -X POST http://localhost:18080/mcp \
  -H 'Content-Type: application/json' \
  -H 'Accept: application/json, text/event-stream' \
  -d '{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-06-18","capabilities":{},"clientInfo":{"name":"curl","version":"0"}}}'
```

| Respuesta                             | Causa                                                              |
| ------------------------------------- | ------------------------------------------------------------------ |
| `200` con `serverInfo`                | funciona                                                           |
| `401`                                 | falta token o expiró: `ferris-cli login`, o revisa el token estático |
| `403 Host header is not allowed`      | un host fuera de `FERRIS_MCP_ALLOWED_HOSTS`                        |
| `403 Origin header is not allowed`    | el cliente envía `Origin` (un navegador); los clientes MCP no deben |
| conexión rechazada en `localhost:18080` | `ferris-cli connect` no está corriendo                            |
