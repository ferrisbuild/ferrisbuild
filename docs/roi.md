# Verificación de ROI durante un piloto

Esta guía explica cómo comprobar contra la factura los tres indicadores del
MVP: **coste por minuto con éxito**, **horas de nodo por hora de trabajo** y
**arranques en frío al mes**, además de las duraciones p50/p90. El objetivo es
que cada cifra sea reproducible y tenga una fuente y una fórmula visibles, no
estimar ahorros opacos.

## 1. Preparar la retención

Antes de instalar el piloto, fija el BES a un mínimo de 90 días. Si tu
Prometheus retiene menos (por ejemplo 30–70 días), sirve para ventanas
recientes, pero no como única fuente de un piloto trimestral. El BES guarda las
invocaciones y sus tiempos; Prometheus y las exportaciones de factura aportan
los agregados de nodos.

El archivo [roi-values.example.yaml](roi-values.example.yaml) contiene un bloque
válido de `values.yaml` para el chart Helm:

```yaml
server:
  env:
    FERRIS_BES_MAX_RETENTION_DAYS: "90"
    FERRIS_BES_MAX_SIZE_GB: "120"
    FERRIS_NODE_HOURLY_RATES: "ci-runners=0.2575,rbe-workers=0.312"
```

`FERRIS_NODE_HOURLY_RATES` es opcional cuando el servidor puede consultar
precios en AWS y cada grupo usa un solo tipo de instancia, pero recomendable en
clústeres sin permisos de AWS Pricing, con descuentos/Savings Plans o con
grupos spot de varios tipos de instancia. Ajusta el tamaño máximo a la carga
real y vigila que la retención por espacio no elimine builds antes de cumplir
los 90 días. Guarda el baseline de la forja antes de instalar FerrisBuild; no se
puede reconstruir después.

## 2. Elegir siempre la misma unidad

- `bazel_invocation`: una llamada de Bazel registrada por el BES. Es la unidad
  de las métricas en vivo, de la API, del MCP y de la tarjeta de la UI.
- `forge_job`: un job de GitLab o GitHub, incluidos checkout y tiempo del
  runner. Es la unidad que se cruza con la factura de la forja.

Compara **BES con BES** o **forja con forja**. El reporte rechaza mezclar un
baseline de jobs con un actual de invocaciones: un job puede lanzar varias
llamadas de Bazel y no hay una conversión fiable entre ambas.

## 3. Obtener el reporte

Con la sesión y el endpoint configurados (`FERRIS_API_URL`, o
`FERRIS_MCP_URL` del que se deriva), este ejemplo usa enero de 2027:

```bash
ferris-cli report \
  --start 2027-01-01T00:00:00Z \
  --end 2027-02-01T00:00:00Z \
  --format markdown
```

Si `node_groups` está vacío y el llamante tiene visibilidad de plataforma
(operador o sin tenancy), el servidor consulta en Prometheus los contadores
`rbe_node_group_*` y `gitlab_runner_scaler_node_group_*` sobre la ventana. Con
tenancy activo, un llamante acotado a uno o varios tenants no consulta los
grupos de la flota en Prometheus (`node_scope =
"fleet_prometheus_requires_operator"`): conserva sus invocaciones y p50/p90 sin
mezclar costes de toda la flota con un solo tenant. Las invocaciones siempre
salen del historial BES, no de Prometheus.

Para una respuesta estable en JSON:

```bash
ferris-cli report \
  --start 2027-01-01T00:00:00Z \
  --end 2027-02-01T00:00:00Z \
  --format json > actual.json
```

La API equivalente es `POST /api/report`, read-only y sin persistir nada:

```json
{
  "start": "2027-01-01T00:00:00Z",
  "end": "2027-02-01T00:00:00Z",
  "node_groups": []
}
```

En MCP, `rbe_report` acepta los mismos campos y aplica la visibilidad por
tenant. `work_scope` distingue las invocaciones visibles para el llamante;
`node_scope` dice si los grupos vienen del caller o de Prometheus. Los grupos
no se prorratean implícitamente por tenant: si representan toda la flota, no
los atribuyas solo a un equipo.

### Tarifas y coste de factura

No hace falta permiso de AWS Pricing. Puedes fijar tarifas por grupo o usar el
coste exacto de la factura:

```bash
ferris-cli report \
  --start 2027-01-01T00:00:00Z \
  --end 2027-02-01T00:00:00Z \
  --node ci-runners=2592000:95 \
  --node-hourly-rate ci-runners=0.2575 \
  --node rbe-workers=1188000:12 \
  --node-cost rbe-workers=325.00
```

Cada `--node` declara `GRUPO=SEGUNDOS_DE_NODO:ARRANQUES`. Las alternativas de
precio son:

1. `hourly_rate` en JSON, `--node-hourly-rate` o la tabla del servidor
   `FERRIS_NODE_HOURLY_RATES=grupo=tarifa,...`, fuente `configured`;
2. `cost_dollars` en JSON o `--node-cost`, fuente `invoice`;
3. el tipo y zona del grupo seleccionan los gauges spot, con media aritmética
   si hay varias zonas, y on-demand como último fallback.

Cuando los grupos vienen de la auto-consulta a Prometheus y algún grupo no
tiene tarifa resoluble (por ejemplo, sin permisos de AWS Pricing o con varios
`instance_type` en un grupo spot sin `FERRIS_NODE_HOURLY_RATES`), el reporte no
falla: conserva las horas de nodo, arranques en frío y p50/p90 reales, y deja
el coste como `null`/`sin datos` (`rate_source = "unpriced"`, nunca `0`). Si el
llamante aporta los grupos explícitamente sin precio resoluble, el reporte sigue
fallando para evitar totales silenciosos.

`--node-hourly-rate` y `--node-cost` son mutuamente excluyentes para un grupo.
Con `--input`, puedes cambiarlos sobre un JSON existente; si el grupo no
existe, el comando falla. El baseline nunca toma precios actuales implícitos.
La asociación `nodegroup → instance_type` se publica en
`*_node_group_instance_info` desde cada escalador y se consulta con
`last_over_time` sobre toda la ventana.

### JSON neutral de la forja

Usa un documento con esta forma para un baseline o una comparación offline:

```json
{
  "unit": "forge_job",
  "source": "gitlab_export",
  "start": "2026-12-01T00:00:00Z",
  "end": "2027-01-01T00:00:00Z",
  "records": [
    {
      "id": "1001",
      "started_at": "2026-12-01T01:00:00Z",
      "duration_ms": 60000,
      "status": "success"
    }
  ],
  "node_groups": [
    {
      "nodegroup": "ci-runners",
      "node_seconds": 2592000,
      "cold_starts": 95,
      "cost_dollars": 185.0
    }
  ]
}
```

`records` y `node_groups` pueden omitirse cuando no haya datos, pero entonces
los indicadores correspondientes salen como `null`/`sin datos`, nunca como
cero. Los estados terminales se aceptan por inclusión; los desconocidos o no
terminales se cuentan en `skipped_records`. `in_progress_count` deja visible
el trabajo todavía abierto.

Compara el JSON actual con el baseline:

```bash
ferris-cli report --input actual.json --baseline baseline.json --format markdown
```

## 4. Reconciliar con AWS y la forja

Repite el procedimiento por cada mes del piloto y por cada grupo de nodos:

1. Exporta los jobs de GitLab/GitHub y conserva sus estados y duraciones.
2. En AWS Cost Explorer, filtra por etiqueta `eks:nodegroup-name` y por el
   periodo exacto. Separa nodos, discos, red y S3; solo incluye en el indicador
   la partida que hayas decidido medir, sin atribuciones ocultas.
3. Convierte el coste de cada grupo a `cost_dollars`, o sus segundos de nodo a
   `node_seconds`, y usa la tarifa real de tu cuenta si tienes Savings Plans o
   descuentos.
4. En la factura de la forja, comprueba los minutos totales y con éxito. No
   mezcles esos minutos con los del BES.
5. Revisa en el JSON y en el Markdown las fórmulas, fuentes, ventana, alcance,
   registros omitidos y grupos. La tarjeta de la UI repite esa lectura para 30
   días, sin construir el panel completo de ROI de la fase siguiente.

Las fórmulas son:

```text
coste por minuto con éxito = coste total / minutos con éxito
horas de nodo por hora     = node_seconds / segundos de trabajo
arranques al mes           = cold_starts × 2592000 / window_seconds
```

Los trabajos se atribuyen por hora de inicio, inicio incluido y fin excluido.
`node_seconds` y `cold_starts` son agregados recortados a esa misma ventana.
Los percentiles usan rango más cercano sobre las duraciones terminadas.

`image="warm"` significa restauración real; `image="cold"` solo la declara el
runner con `FERRIS_WARM_IMAGE=` vacío; `image="none"` deja el uso sin declarar
y no debe entrar en una comparación frío/caliente.

### Ahorros verificables (`savings`)

`POST /api/report` y la herramienta MCP `rbe_report` adjuntan además un bloque
opcional `actual.savings` con cuatro indicadores verificables, cada uno con su
unidad, fuente y motivo explícito (`unavailable_reason`) cuando faltan datos:

- **ActionCache (`action_cache`, unidad `action_execution_hours`):** suma de
  `rbe_action_cache_saved_execution_seconds_total / 3600` sobre la ventana,
  derivada de `execution_completed_timestamp - execution_start_timestamp` en
  cada hit verificado contra el CAS, junto a `measured_hits` y `total_hits`.
  Mide **horas de ejecución de acción en workers**, no wall-clock de build
  (las acciones corren en paralelo). Solo acumula desde el despliegue de esa
  serie; si los hits no tienen timestamps, devuelve `null`.
- **CRIU / warm builds (`warm_builds`, unidad `invocation_wall_hours`):**
  calculado directamente sobre el historial BES del llamante (filtrado por
  tenant), agrupando invocaciones exitosas de CI por `(tenant, JOB_NAME,
command)`. Exige al menos 3 corridas `cold` y 1 `warm` en el mismo grupo y
  suma `max(0, p50_cold - p50_warm) × warm_count`. Sin baseline `cold`
  comparable en la ventana devuelve `null`.
- **Externals (`externals`):** descargas servidas desde caché sin ir a upstream
  (`rbe_proxy_cache_hits_total + rbe_proxy_singleflight_coalesced_total`) y
  bytes evitados (`rbe_proxy_cache_hit_bytes_total`) frente a `misses` y
  `rbe_proxy_upstream_bytes_total`. Es alcance de plataforma (solo operadores).
- **Spot vs On-Demand (`spot_vs_ondemand`):** dólares ahorrados
  (`ondemand_cost - spot_cost`) exclusivamente sobre los nodegroups con tarifa
  efectiva **y** tarifa on-demand verificable en la ventana, junto a
  `covered_node_hours / total_node_hours`:
  - Para grupos de un solo `instance_type`, usa `avg_over_time` en Prometheus
    de `rbe_spot_price_dollars_per_hour` y `rbe_ondemand_price_dollars_per_hour`
    solo si las muestras cubren desde el inicio de la ventana (nunca extrapola
    precios posteriores hacia periodos previos sin gauges, como fechas
    anteriores al `2026-12-08`).
  - Para grupos mixtos (varios `instance_type`), acepta
    `ondemand_hourly_rate` en el request o la variable del servidor
    `FERRIS_NODE_ONDEMAND_HOURLY_RATES=grupo=tarifa,...` combinada con
    `FERRIS_NODE_HOURLY_RATES` o `cost_dollars`.

Con tenancy activo, un llamante de tenant recibe únicamente su `warm_builds`;
`action_cache`, `externals` y `spot_vs_ondemand` quedan restringidos a
operadores de plataforma (salvo que el llamante aporte `ondemand_hourly_rate`
explícito en sus propios `node_groups`).

## 5. Simular `MIN_NODES = 0`

Sobre el mismo historial BES o JSON neutral, ejecuta:

```bash
ferris-cli scale-to-zero \
  --input actual.json \
  --node-hourly-rate 0.2575 \
  --format markdown
```

Para leer directamente el BES, sustituye `--input` por `--start` y `--end`.
El servidor obtiene primero `/api/stats` y recorta la simulación a la cobertura
real retenida; no convierte huecos anteriores a la retención en días de nodo
apagado. Si no hay cobertura o no queda ningún trabajo utilizable, el comando
falla en lugar de mostrar un ahorro inventado. Una ventana futura se recorta al
momento actual.

La tabla prueba 15/30/45/60/120/180 minutos y compara con
`MIN_NODES = 1`:

- un nodo permanece encendido hasta `max(fin de trabajos solapados) + espera`;
- los solapamientos no añaden nodos ni arranques y los ids duplicados se
  fusionan conservando el último fin;
- los trabajos en curso y los de duración cero sí se simulan, no se descartan;
- cada arranque añade `--cold-start-seconds` de nodo y de espera al job
  (390 segundos por defecto, 6,5 minutos medidos el 2026-12-01);
- `espera min/mes` es esa espera de los jobs extrapolada a 30 días;
- «horas extra por arranque evitado» es el coste marginal respecto a la espera
  anterior (0 min para la primera fila), no horas ahorradas ni una media;
- el ahorro es `(horas siempre encendido - horas simuladas con arranques
incluidos) × tarifa` y puede ser negativo; no incluye licencia, discos, red
  ni el valor del tiempo de espera del job;
- el Markdown también muestra las horas sin extrapolar y el coste mensual de
  «siempre encendido» para auditar la resta.

Las ventanas menores de 7 días llevan un aviso explícito de extrapolación
inestable. `coverage`, `coverage_start`, `coverage_end` y `warnings` dejan la
cobertura y los recortes visibles en JSON y Markdown. Revisa especialmente los
jobs manuales, programados o aún abiertos antes de elegir una espera de
producción.
