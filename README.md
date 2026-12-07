# buscoru-data

Horarios GTFS compactados para la app BusCoru: urbanos de Tranvías da Coruña e interurbanos de la Xunta de Galicia en el área de A Coruña.

Un workflow los regenera dos veces por semana y los publica en la release [`data`](../../releases/tag/data):

- `gtfs.json.gz`: paradas, líneas, viajes y calendario (formato propio, compacto).
- `meta.json`: fecha de generación y validez.

Fuente: Punto de Acceso Nacional (Ministerio de Transportes), vía el espejo de Mobility Database (`mdb-2767`, `mdb-2821`). Licencia de los datos: la del NAP.

Nota: GitHub desactiva los workflows programados de repos sin actividad en 60 días; si pasa, reactívalo en la pestaña Actions o lanza "Run workflow".
