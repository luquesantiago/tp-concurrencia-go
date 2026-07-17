// Parte IV.3 - Refactorización de Resiliencia (Inyección de Select)
//
// Las redes bancarias fallan. Si la consulta simulada de validación
// tarda más de 250ms, el worker aborta la operación, envía el mensaje
// "Transacción X rechazada por Timeout de Red" al canal de resultados
// y continúa con la siguiente transacción.
//
// La consigna pide explícitamente usar select + time.After dentro del
// bloque del worker (sin time.Sleep "mágico" para sincronizar el cierre).
package main

import (
	"fmt"
	"math/rand"
	"strings"
	"sync"
	"time"
)

const (
	totalTransacciones = 50
	totalWorkers       = 5
	timeoutRed         = 250 * time.Millisecond
)

// productor genera el lote secuencial de exactamente 50 transacciones
// y las envía al canal sin buffer. Al terminar cierra el canal para
// que el `for ... range` de los workers termine ordenadamente.
func productor(transaccionesEntrantes chan<- int) {
	for i := 1; i <= totalTransacciones; i++ {
		transaccionesEntrantes <- i
	}
	close(transaccionesEntrantes)
}

// validarTransaccion simula la consulta a la red bancaria.
// Devuelve un canal que emite el resultado cuando la "consulta" termina.
// Devolver un canal nos permite hacer un select con time.After en el
// worker: si la red tarda más de 250ms, abortamos sin esperar.
func validarTransaccion(tx int, nodo int) <-chan string {
	out := make(chan string, 1) // buffer 1: si el worker aborta por timeout,
	// la goroutine interna no queda bloqueada al enviar.
	go func() {
		delay := time.Duration(100+rand.Intn(301)) * time.Millisecond
		time.Sleep(delay)
		out <- fmt.Sprintf("Transacción %d aprobada por el Nodo %d", tx, nodo)
	}()
	return out
}

// worker consume transacciones del canal de entrada y aplica el patrón
// select + time.After para imponer un timeout de red de 250ms.
func worker(id int, transaccionesEntrantes <-chan int, registroContable chan<- string, wg *sync.WaitGroup) {
	defer wg.Done()
	for tx := range transaccionesEntrantes {
		resultado := validarTransaccion(tx, id)

		select {
		case msg := <-resultado:
			// La validación terminó dentro del SLA de 250ms.
			registroContable <- msg
		case <-time.After(timeoutRed):
			// La red tardó demasiado: abortamos esta transacción y seguimos.
			registroContable <- fmt.Sprintf("Transacción %d rechazada por Timeout de Red", tx)
		}
	}
}

func main() {
	transaccionesEntrantes := make(chan int)    // unbuffered: rendezvous productor↔workers
	registroContable := make(chan string)       // unbuffered: rendezvous workers↔main

	var wg sync.WaitGroup

	go productor(transaccionesEntrantes)

	for i := 1; i <= totalWorkers; i++ {
		wg.Add(1)
		go worker(i, transaccionesEntrantes, registroContable, &wg)
	}

	// Goroutine "portera": espera a que TODOS los workers terminen
	// y recién ahí cierra el canal de resultados. Esto evita el
	// panic "send on closed channel".
	go func() {
		wg.Wait()
		close(registroContable)
	}()

	aprobadas := 0
	rechazadas := 0
	total := 0
	for resultado := range registroContable {
		total++
		if strings.Contains(resultado, "Timeout de Red") {
			rechazadas++
		} else {
			aprobadas++
		}
		fmt.Printf("[%d/%d] %s\n", total, totalTransacciones, resultado)
	}

	fmt.Printf("\nProceso finalizado.\n")
	fmt.Printf("  Aprobadas:  %d\n", aprobadas)
	fmt.Printf("  Rechazadas: %d (timeout de red > %v)\n", rechazadas, timeoutRed)
	fmt.Printf("  Total:      %d transacciones procesadas por %d nodos.\n", total, totalWorkers)
}
