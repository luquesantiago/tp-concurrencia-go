# TP Concurrencia en Go

![CI](https://github.com/luquesantiago/tp-concurrencia-go/actions/workflows/ci.yml/badge.svg)

Trabajo práctico de concurrencia: simulación de una red de procesamiento de transacciones bancarias usando goroutines y canales.

## El problema

Un productor genera 50 transacciones que deben ser validadas por 5 nodos (workers) en paralelo. Cada validación simula una consulta a la red bancaria con latencia variable (100–400 ms).

## Parte 3 — Productor/consumidor

- **Canal sin buffer** entre productor y workers: el productor envía las transacciones y cierra el canal al terminar, lo que corta ordenadamente el `for range` de cada worker.
- **`sync.WaitGroup`** para saber cuándo terminaron todos los workers y poder cerrar el canal de resultados sin perder mensajes.
- El `main` consume el canal de resultados hasta que se cierra.

```bash
go run ./parte3
```

## Parte 4 — Resiliencia con timeout

Refactor sobre la parte 3: las redes bancarias fallan. Si la validación tarda más de 250 ms, el worker aborta esa transacción y sigue con la próxima.

- **`select` + `time.After`**: el worker espera lo que llegue primero, el resultado de la validación o el timeout.
- La validación devuelve un **canal con buffer 1**: si el worker abandona por timeout, la goroutine interna igual puede enviar su resultado sin quedar bloqueada (evita goroutine leaks).

```bash
go run ./parte4
```

## Conceptos aplicados

Goroutines, canales (con y sin buffer), cierre de canales, `sync.WaitGroup`, `select`, `time.After`, patrón productor/consumidor, manejo de timeouts sin sincronización "mágica" con `time.Sleep`.

## Requisitos

Go 1.21 o superior.

## Salida de ejemplo (parte 4)

```text
[1/50] Transacción 2 aprobada por el Nodo 3
[2/50] Transacción 1 aprobada por el Nodo 1
[3/50] Transacción 5 rechazada por Timeout de Red
[4/50] Transacción 4 aprobada por el Nodo 4
...
[50/50] Transacción 50 aprobada por el Nodo 2

Proceso finalizado.
  Aprobadas:  41
  Rechazadas: 9 (timeout de red > 250ms)
  Total:      50 transacciones procesadas por 5 nodos.
```

El orden varía en cada ejecución: los 5 workers procesan en paralelo y
cada validación simula una demora aleatoria de red (100–400 ms), con
timeout de 250 ms.
