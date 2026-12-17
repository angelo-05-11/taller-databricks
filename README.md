# Taller 1 · Productos de datos batch y real time

Dos productos de datos con arquitectura medallón (bronce → plata → oro), hechos en Databricks Free Edition con cómputo serverless.

| Producto | Tipo | Qué entrega | Cómo se ejecuta |
|---|---|---|---|
| [Comercial](ProductosDeDatos/Comercial/resources/notebook) | Batch | Ventas con el precio y la ciudad vigentes en su fecha, historial de clientes y productos, y métricas | `Job_Comercial`, cada 24 horas |
| [Telemetría](ProductosDeDatos/Telemetria/resources/notebook) | Real time | Lecturas limpias de 4 sensores, alertas y métricas | `Job_Telemetria`, cuando llega un archivo |

## Estructura

```
ProductosDeDatos/
├── Dashboard/Taller1.lvdash.json
├── Comercial/resources/
│   ├── job/Job_Comercial.yml
│   └── notebook/
│       ├── 0.Nb_Configuracion
│       ├── 1.Nb_Bronce_Comercial
│       ├── 2.1.Nb_Plata_Clientes_SCD2
│       ├── 2.2.Nb_Plata_Productos_SCD2
│       ├── 2.3.Nb_Plata_Ventas
│       ├── 3.Nb_Oro_Comercial
│       ├── 8.Nb_Validacion_Comercial
│       └── 9.Nb_Reiniciar_Comercial
└── Telemetria/resources/
    ├── job/Job_Telemetria.yml
    └── notebook/
        ├── 0.Nb_Configuracion
        ├── 1.Nb_Bronce_Telemetria
        ├── 2.Nb_Plata_Telemetria
        ├── 3.Nb_Oro_Telemetria
        ├── 8.Nb_Validacion_Telemetria
        └── 9.Nb_Reiniciar_Telemetria
```

El número indica el orden. Los notebooks `0`, `8` y `9` se ejecutan a mano; el resto, desde el job.

## Cómo ejecutarlo

1. Clonar el repositorio en una carpeta Git de Databricks.
2. Ejecutar el `0.Nb_Configuracion` de cada producto.
3. Crear los dos jobs. Los archivos `.yml` de la carpeta `job/` tienen la definición: tareas, dependencias, parámetros y trigger.
4. **Comercial:** subir los tres archivos de un día a `/Volumes/comercial/landing/archivos/` (`clientes/`, `productos/`, `ventas/`) y ejecutar el job. Repetir del `20261101` al `20261110`.
5. **Telemetría:** subir los archivos de uno en uno a `/Volumes/telemetria/landing/eventos/`. El job arranca solo.
6. Ejecutar el `8.Nb_Validacion_*` de cada producto y pausar los triggers.
7. Opcional: importar `Dashboard/Taller1.lvdash.json` como dashboard de AI/BI (**Dashboards → Create → Import dashboard from file**).

## Cómo se logra la idempotencia

| Capa | Comercial | Telemetría |
|---|---|---|
| Bronce | `COPY INTO` recuerda los archivos cargados | El checkpoint recuerda los archivos leídos |
| Plata | Marca de agua en `plata.control_cargas` y `MERGE` por la llave | Checkpoint propio y `MERGE` por `LecturaId` |
| Oro | Se recalcula completo desde plata | Se recalcula completo desde plata |

## Resultados

Con los 10 días y los 10 archivos cargados, los notebooks de validación dan **OK** en las 33 comprobaciones de las secciones 3.8 y 4.7. Por ejemplo, `plata.clientes` tiene 64 versiones y 37 vigentes, `plata.ventas` suma 3 530 000, y `plata.lecturas` tiene 160 lecturas, 65 de ellas en alerta.

## Decisiones

- **Orden del historial.** Plata procesa los archivos pendientes por fecha, uno por uno. Un archivo con fecha anterior a la última procesada no se toma en cuenta, porque rompería el historial; para incluirlo hay que reiniciar plata.
- **Filas atrasadas.** Si una fila trae una `fecha_actualizacion` anterior a la versión vigente, no crea versión.
- **If/else en `Job_Comercial`.** Si bronce no cargó archivos, el job termina sin ejecutar plata ni oro.
- **Clientes top.** Incluye solo clientes con al menos una compra.
