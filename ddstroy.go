package main

import (
	"fmt"
	"math/rand"
	"os"
	"sync"
	"sync/atomic"
	"time"
)

// Configuración ajustable
const (
	devicePath = "./block.dev" // Cambia por /dev/sdX
	numWorkers = 4             // Número de goroutines (mínimo 2)
	bufSize    = (1 << 20) * 4 // 1 MB de buffer por operación (puedes subir a 64 MB)
)

// Mutex y generador de números aleatorios compartido
var (
	mu  sync.Mutex
	rng = rand.New(rand.NewSource(time.Now().UnixNano()))
)

// fillRandom llena buf con bytes aleatorios, segura para concurrencia.
func fillRandom(buf []byte) {
	mu.Lock()
	defer mu.Unlock()
	// Leer bytes aleatorios directamente (más rápido que iterar byte a byte)
	rng.Read(buf)
}

func main() {
	// Verificar el dispositivo
	fi, err := os.Stat(devicePath)
	if err != nil {
		panic(fmt.Sprintf("No se pudo acceder a %s: %v", devicePath, err))
	}
	totalSize := fi.Size()
	if totalSize == 0 {
		fmt.Println("El dispositivo tiene tamaño 0, saliendo.")
		return
	}

	fmt.Printf("Dispositivo: %s\nTamaño total: %.2f GB\n", devicePath, float64(totalSize)/(1<<30))
	fmt.Printf("Número de workers: %d\n", numWorkers)
	fmt.Printf("Tamaño de buffer: %d bytes (%.2f MB)\n\n", bufSize, float64(bufSize)/(1<<20))

	// Dividir el tamaño en segmentos (el último worker se lleva el sobrante)
	chunkSize := totalSize / int64(numWorkers)
	remainder := totalSize % int64(numWorkers)

	var wg sync.WaitGroup
	var bytesWritten int64 // contador atómico para progreso

	// Arrancar los workers
	for w := 0; w < numWorkers; w++ {
		wg.Add(1)
		startOffset := int64(w) * chunkSize
		endOffset := startOffset + chunkSize
		// El último worker escribe hasta el final real (incluye remainder)
		if w == numWorkers-1 {
			endOffset += remainder
		}
		workerSize := endOffset - startOffset

		go worker(w, startOffset, workerSize, &wg, &bytesWritten)
	}

	// Goroutine que muestra progreso en vivo
	done := make(chan struct{})
	go progressReporter(totalSize, &bytesWritten, done)

	// Esperar a que terminen todos los workers
	wg.Wait()
	close(done)

	// Progreso final
	fmt.Printf("\r100.00%% completado – %.2f GB escritos en total.\n", float64(totalSize)/(1<<30))
}

// worker escribe bytes aleatorios en su segmento del dispositivo.
func worker(id int, startOffset, size int64, wg *sync.WaitGroup, bytesWritten *int64) {
	defer wg.Done()

	// Abrir el dispositivo (cada worker tiene su propio descriptor, también podrías compartir uno)
	f, err := os.OpenFile(devicePath, os.O_WRONLY, 0)
	if err != nil {
		fmt.Printf("Worker %d: error al abrir el dispositivo: %v\n", id, err)
		return
	}
	defer f.Close()

	buf := make([]byte, bufSize)
	remaining := size

	for remaining > 0 {
		// Determinar cuánto escribir en esta iteración
		towrite := int64(bufSize)
		if remaining < towrite {
			towrite = remaining
		}
		// Llenar el buffer con aleatoriedad (usando el mutex centralizado)
		fillRandom(buf[:towrite])

		// Escribir en el offset correcto
		n, err := f.WriteAt(buf[:towrite], startOffset+(size-remaining))
		if err != nil {
			fmt.Printf("Worker %d: error escribiendo en offset %d: %v\n", id, startOffset+(size-remaining), err)
			return
		}
		remaining -= int64(n)
		atomic.AddInt64(bytesWritten, int64(n))
	}
}

// progressReporter imprime el progreso cada segundo.
func progressReporter(totalSize int64, bytesWritten *int64, done <-chan struct{}) {
	ticker := time.NewTicker(1 * time.Second)
	defer ticker.Stop()

	var lastBytes int64
	lastTime := time.Now()

	for {
		select {
		case <-ticker.C:
			written := atomic.LoadInt64(bytesWritten)
			elapsed := time.Since(lastTime).Seconds()
			// Calcular velocidad instantánea
			speed := float64(written-lastBytes) / elapsed / (1 << 20) // MB/s
			percent := float64(written) * 100.0 / float64(totalSize)

			fmt.Printf("\r%.2f%% completado – %d/%d bytes – %.2f MB/s   ",
				percent, written, totalSize, speed)

			lastBytes = written
			lastTime = time.Now()
		case <-done:
			// Imprimir última línea limpia
			written := atomic.LoadInt64(bytesWritten)
			percent := float64(written) * 100.0 / float64(totalSize)
			fmt.Printf("\r%.2f%% completado – %d/%d bytes   \n", percent, written, totalSize)
			return
		}
	}
}
